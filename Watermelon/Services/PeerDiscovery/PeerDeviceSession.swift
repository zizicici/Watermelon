import CryptoKit
import Foundation
import Security

struct PeerDeviceIdentity: Sendable {
    private let key: Curve25519.Signing.PrivateKey
    init() { key = Curve25519.Signing.PrivateKey() }
    init(privateKeyData: Data) throws { key = try Curve25519.Signing.PrivateKey(rawRepresentation: privateKeyData) }
    var privateKeyData: Data { key.rawRepresentation }
    var publicKeyData: Data { key.publicKey.rawRepresentation }
    var id: String { Self.identifier(publicKeyData) }
    static func identifier(_ publicKey: Data) -> String {
        SHA256.hash(data: publicKey).map { String(format: "%02x", $0) }.joined()
    }
    fileprivate func sign(_ data: Data) throws -> Data { try key.signature(for: data) }
}

struct PeerDeviceAuthenticatedPeer: Equatable, Sendable {
    let id: String
    var bonjourDisplayName: String? = nil
    let bonjourName: String
    var displayName: String { bonjourDisplayName ?? bonjourName }
    var reusedIncomingAuthorization = false
}

enum PeerDeviceSessionError: LocalizedError, Equatable {
    case invalidProtocol, incompatible, trust, timedOut, disconnected, authorizationDenied, incorrectPairingCode
    var errorDescription: String? {
        switch self {
        case .authorizationDenied: String(localized: "peer.authorization.denied")
        case .incorrectPairingCode: String(localized: "peer.error.pairingCode")
        case .invalidProtocol: String(localized: "peer.error.protocol")
        case .incompatible: String(localized: "peer.error.incompatible")
        case .trust: String(localized: "peer.error.trust")
        case .timedOut: String(localized: "peer.error.timeout")
        case .disconnected: String(localized: "peer.error.disconnected")
        }
    }
}

// Key possession is trusted only inside an already authenticated pairing channel.
@MainActor
final class PeerDeviceSession {
    typealias Authorization = @MainActor (PeerDeviceAuthenticatedPeer) async -> Bool
    typealias Wire = PeerDeviceProtocol
    static let approvalTimeout: TimeInterval = 60
    static let pairingTimeout: TimeInterval = 60
    var requiresRemoteApproval = false
    var requiresPairingCode = false
    var trustedReconnectPeerID: String?
    var isTrustedReconnect: ((PeerDeviceAuthenticatedPeer) -> Bool)?
    var authorizeIncoming: Authorization?
    var displayPairingCode: (@MainActor (PeerDeviceAuthenticatedPeer, String) async -> Void)?
    var enterPairingCode: (@MainActor (PeerDeviceAuthenticatedPeer) async -> String?)?
    private var approvalTask: Task<Void, Never>?
    private var codeDisplayTask: Task<Void, Never>?
    private var codeEntryTask: Task<Void, Never>?
    private var codeWriteTask: Task<Void, Never>?
    var onTransferFrame: (@MainActor @Sendable (Wire.Frame) async -> Void)?
    private let preferences: UserDefaults
    private let onEvent: (PeerConnectionEvent) -> Void
    private let onAuthenticated: (PeerDeviceAuthenticatedPeer) -> Void
    private var generation = UUID()
    private var receiveTask: Task<Void, Never>?
    private var heartbeatTask: Task<Void, Never>?
    private var pingTask: Task<Void, Never>?
    private var pongTask: Task<Void, Never>?
    private var writes: [UUID: Task<Void, Error>] = [:]
    private var latestWrite: UUID?
    private var cancelConnection: (() -> Void)?
    private var sender: (@MainActor (Data) async throws -> Void)?
    private var authenticated = false

    init(preferences: UserDefaults = PeerNodeReceivingMode.userDefaults,
         onEvent: @escaping (PeerConnectionEvent) -> Void,
         onAuthenticated: @escaping (PeerDeviceAuthenticatedPeer) -> Void) {
        self.preferences = preferences
        self.onEvent = onEvent
        self.onAuthenticated = onAuthenticated
    }

    func start(identity: PeerDeviceIdentity, expectedPeerID: String?, channelBinding: Data? = nil,
               send: @escaping @MainActor (Data) async throws -> Void,
               receive: @escaping @MainActor () async throws -> Data,
               cancel: @escaping () -> Void) {
        stop()
        cancelConnection = cancel
        sender = send
        let token = generation
        let state = State(identity: identity, expectedPeerID: expectedPeerID, channelBinding: channelBinding,
            trustedReconnectPeerID: trustedReconnectPeerID)
        receiveTask = Task { [weak self] in
            do {
                guard let self else { return }
                guard channelBinding.map({ $0.count == 32 }) ?? true else { throw PeerDeviceSessionError.trust }
                if let expectedPeerID {
                    guard IOSDeviceConnectionParams.validPeerID(expectedPeerID) else { throw PeerDeviceSessionError.trust }
                }
                guard state.trustedReconnectPeerID == nil ||
                        (self.requiresRemoteApproval && state.trustedReconnectPeerID == expectedPeerID) else {
                    throw PeerDeviceSessionError.trust
                }
                if self.requiresPairingCode {
                    guard channelBinding?.count == 32,
                          self.requiresRemoteApproval
                            ? self.authorizeIncoming == nil && self.enterPairingCode != nil && self.displayPairingCode == nil
                            : self.authorizeIncoming != nil && self.displayPairingCode != nil && self.enterPairingCode == nil else {
                        throw PeerDeviceSessionError.incompatible
                    }
                }
                let offer = Offer(publicKey: identity.publicKeyData, nonce: try Self.nonce(), version: Wire.version,
                                  bonjourDisplayName: PeerDeviceDirectory.customDisplayName(in: self.preferences),
                                  bonjourName: PeerDeviceDirectory.localBonjourName(),
                                  requiresApproval: self.authorizeIncoming == nil ? nil : true,
                                  pairingRole: self.requiresPairingCode ? (self.requiresRemoteApproval ? .client : .host) : nil,
                                  trustedReconnectPeerID: state.trustedReconnectPeerID)
                state.localOffer = try Self.encode(offer)
                try await self.write(.init(kind: .hello, requestID: 0, payload: state.localOffer), token: token, send: send)
                while self.generation == token, !Task.isCancelled {
                    let data = try await receive()
                    guard self.generation == token, !Task.isCancelled else { return }
                    guard !data.isEmpty else { throw PeerDeviceSessionError.disconnected }
                    guard data.count <= Wire.maximumInputChunk else { throw Wire.Failure.excessiveLength }
                    var offset = data.startIndex
                    var framesInBatch = 0
                    while offset < data.endIndex {
                        guard self.generation == token, !Task.isCancelled else { return }
                        guard let frame = try state.parser.nextFrame(in: data, offset: &offset) else { break }
                        try await self.accept(frame, state: state, token: token, send: send)
                        framesInBatch += 1
                        if framesInBatch == Wire.maximumFramesPerBatch, offset < data.endIndex {
                            framesInBatch = 0
                            await Task.yield()
                        }
                    }
                    await Task.yield()
                }
            } catch { self?.fail(error, token: token) }
        }
        heartbeatTask = Task { [weak self] in
            do {
                while !Task.isCancelled {
                    try await Task.sleep(for: .milliseconds(250))
                    guard let self, self.generation == token, !Task.isCancelled else { return }
                    let now = ProcessInfo.processInfo.systemUptime
                    if !state.authenticated {
                        guard now < state.handshakeDeadline else { throw PeerDeviceSessionError.timedOut }
                    } else {
                        guard now - state.lastActivityAt < 10 else { throw PeerDeviceSessionError.timedOut }
                        guard self.pingTask == nil, now >= state.nextPingAt else { continue }
                        guard state.outgoingSequence < UInt64.max else { throw PeerDeviceSessionError.invalidProtocol }
                        state.outgoingSequence += 1
                        let sequence = state.outgoingSequence
                        self.pingTask = Task { [weak self] in
                            guard let self else { return }
                            defer {
                                if self.generation == token {
                                    state.nextPingAt = ProcessInfo.processInfo.systemUptime + 2
                                    self.pingTask = nil
                                }
                            }
                            do { try await self.write(.init(kind: .ping, requestID: sequence, payload: Data()), token: token, send: send) }
                            catch { self.fail(error, token: token) }
                        }
                    }
                }
            } catch { self?.fail(error, token: token) }
        }
    }

    func stop() {
        generation = UUID()
        approvalTask?.cancel()
        approvalTask = nil
        codeDisplayTask?.cancel()
        codeDisplayTask = nil
        codeEntryTask?.cancel()
        codeEntryTask = nil
        codeWriteTask?.cancel()
        codeWriteTask = nil
        receiveTask?.cancel()
        heartbeatTask?.cancel()
        pingTask?.cancel()
        pongTask?.cancel()
        writes.values.forEach { $0.cancel() }
        receiveTask = nil
        heartbeatTask = nil
        pingTask = nil
        pongTask = nil
        writes.removeAll()
        latestWrite = nil
        sender = nil
        authenticated = false
        let cancel = cancelConnection
        cancelConnection = nil
        cancel?()
    }

    func sendTransfer(kind: Wire.Frame.Kind, requestID: UInt64, payload: Data) async throws {
        try await sendTransfers([.init(kind: kind, requestID: requestID, payload: payload)])
    }

    func sendTransfers(_ frames: [Wire.Frame]) async throws {
        guard !frames.isEmpty, frames.count <= PeerTransferProtocol.windowSize,
              let sender, authenticated else { throw PeerDeviceSessionError.incompatible }
        var bytes = Data()
        for frame in frames {
            try validateTransfer(frame)
            bytes.append(try frame.encode())
        }
        try await write(bytes, token: generation, send: sender)
    }

    private func validateTransfer(_ frame: Wire.Frame) throws {
        let kind = frame.kind, requestID = frame.requestID
        let library = [.libraryRequest, .libraryReply, .libraryChanged].contains(kind)
        let transfer = [.transferRequest, .transferReply, .transferChunk, .transferReset].contains(kind)
        guard library || transfer, (kind == .libraryChanged ? requestID == 0 : requestID > 0) else {
            throw PeerDeviceSessionError.incompatible
        }
    }

    private func accept(_ frame: Wire.Frame, state: State, token: UUID,
                        send: @escaping @MainActor (Data) async throws -> Void) async throws {
        if state.sendingApprovalProof, let approvalTask {
            await approvalTask.value
            guard generation == token, !Task.isCancelled else { return }
        }
        if state.sendingCodeProof, let codeWriteTask {
            await codeWriteTask.value
            guard generation == token, !Task.isCancelled else { return }
        }
        switch frame.kind {
        case .hello:
            guard !state.authenticated, state.remoteOffer == nil, frame.requestID == 0 else {
                throw PeerDeviceSessionError.invalidProtocol
            }
            let offer = try Self.decode(Offer.self, frame.payload)
            guard offer.version == Wire.version else { throw PeerDeviceSessionError.incompatible }
            let name = offer.bonjourName
            guard offer.publicKey.count == 32, offer.nonce.count == 32,
                  offer.bonjourDisplayName.map({ PeerDeviceDirectory.validDisplayName($0) == $0 }) ?? true,
                  !name.isEmpty, name.utf8.count <= 255, !name.contains("\0"), !name.contains("|"),
                  offer.trustedReconnectPeerID.map(PeerTransferProtocol.validHash) ?? true,
                  offer.publicKey != state.identity.publicKeyData else { throw PeerDeviceSessionError.trust }
            guard !requiresRemoteApproval || offer.requiresApproval == true else { throw PeerDeviceSessionError.incompatible }
            let expectedRole: PairingRole? = requiresPairingCode ? (requiresRemoteApproval ? .host : .client) : nil
            guard offer.pairingRole == expectedRole else { throw PeerDeviceSessionError.incompatible }
            let id = PeerDeviceIdentity.identifier(offer.publicKey)
            guard state.expectedPeerID == nil || state.expectedPeerID == id else { throw PeerDeviceSessionError.trust }
            state.remoteOffer = frame.payload
            state.remote = offer
            if authorizeIncoming == nil {
                if offer.requiresApproval == true {
                    state.handshakeDeadline = ProcessInfo.processInfo.systemUptime + Self.approvalTimeout + 2
                    onEvent(.awaitingApproval)
                }
                try await sendAuthentication(state: state, token: token, send: send)
            }
        case .authentication:
            guard !state.authenticated, !state.signatureVerified, approvalTask == nil, frame.requestID == 0,
                  let remote = state.remote else {
                throw PeerDeviceSessionError.invalidProtocol
            }
            let signature = frame.payload
            guard signature.count == 64 else { throw PeerDeviceSessionError.trust }
            let key = try Curve25519.Signing.PublicKey(rawRepresentation: remote.publicKey)
            guard key.isValidSignature(signature, for: try Self.transcript(state: state)) else {
                throw PeerDeviceSessionError.trust
            }
            state.signatureVerified = true
            let peer = PeerDeviceAuthenticatedPeer(id: PeerDeviceIdentity.identifier(remote.publicKey),
                bonjourDisplayName: remote.bonjourDisplayName, bonjourName: remote.bonjourName)
            if let authorizeIncoming {
                state.handshakeDeadline = ProcessInfo.processInfo.systemUptime + Self.approvalTimeout
                onEvent(.awaitingApproval)
                // Keep reading so a disconnected requester immediately withdraws its prompt.
                approvalTask = Task { [weak self] in
                    guard let self, self.generation == token, !Task.isCancelled else { return }
                    let trusted = state.remote?.trustedReconnectPeerID == state.identity.id && self.isTrustedReconnect?(peer) == true
                    let allowed: Bool
                    if trusted { allowed = true }
                    else { allowed = await authorizeIncoming(peer) }
                    guard self.generation == token, !Task.isCancelled else { return }
                    do {
                        guard allowed else {
                            try await self.write(.init(kind: .authorizationDenied, requestID: 0, payload: Data()), token: token, send: send)
                            throw PeerDeviceSessionError.authorizationDenied
                        }
                        if self.requiresPairingCode && !trusted {
                            try self.startDisplayingCode(peer, state: state, token: token, send: send)
                        }
                        state.sendingApprovalProof = true
                        try await self.sendAuthentication(state: state, token: token, send: send)
                        if self.requiresPairingCode && trusted {
                            try await self.write(.init(kind: .trustedReconnect, requestID: 0,
                                payload: Data()), token: token, send: send)
                        } else if let exchange = state.codePairing?.exchange {
                            try await self.write(.init(kind: .pairingMessage, requestID: 0,
                                payload: exchange.message), token: token, send: send)
                        }
                        guard self.generation == token, !Task.isCancelled else { return }
                        state.sendingApprovalProof = false
                        self.approvalTask = nil
                        if !self.requiresPairingCode || trusted {
                            var authenticated = peer
                            authenticated.reusedIncomingAuthorization = trusted
                            self.finishAuthentication(authenticated, state: state, token: token)
                        }
                    } catch { self.fail(error, token: token) }
                }
            } else {
                if requiresPairingCode {
                    state.codePairing = CodePairing(peer: peer, host: false)
                    state.handshakeDeadline = ProcessInfo.processInfo.systemUptime + 10
                }
                else { finishAuthentication(peer, state: state, token: token) }
            }
        case .authorizationDenied:
            guard !state.authenticated,
                  (authorizeIncoming == nil && state.remote?.requiresApproval == true) || state.codePairing != nil,
                  frame.payload.isEmpty, frame.requestID == 0 else { throw PeerDeviceSessionError.invalidProtocol }
            throw PeerDeviceSessionError.authorizationDenied
        case .pairingMessage:
            guard !state.authenticated, state.signatureVerified, frame.requestID == 0,
                  !frame.payload.isEmpty, frame.payload.count <= 128,
                  let pairing = state.codePairing, pairing.remoteMessage == nil else {
                throw PeerDeviceSessionError.invalidProtocol
            }
            pairing.remoteMessage = frame.payload
            if !pairing.host { startEnteringCode(pairing, state: state, token: token, send: send) }
            try sendCodeProofIfReady(state: state, token: token, send: send)
        case .trustedReconnect:
            guard requiresPairingCode, requiresRemoteApproval, !state.authenticated, state.signatureVerified,
                  frame.requestID == 0, frame.payload.isEmpty,
                  let pairing = state.codePairing, !pairing.host, pairing.remoteMessage == nil,
                  state.trustedReconnectPeerID == pairing.peer.id, state.expectedPeerID == pairing.peer.id else {
                throw PeerDeviceSessionError.trust
            }
            finishAuthentication(pairing.peer, state: state, token: token)
        case .pairingProof:
            guard !state.authenticated, frame.requestID == 0,
                  let pairing = state.codePairing, let proof = pairing.proof,
                  pairing.localProofSent,
                  frame.payload.count == proof.local.count else { throw PeerDeviceSessionError.invalidProtocol }
            guard proof.verifies(frame.payload) else { throw PeerDeviceSessionError.incorrectPairingCode }
            finishAuthentication(pairing.peer, state: state, token: token)
        case .ping:
            guard state.authenticated, frame.payload.isEmpty,
                  frame.requestID > state.incomingSequence else { throw PeerDeviceSessionError.invalidProtocol }
            state.incomingSequence = frame.requestID
            state.pendingPong = frame.requestID
            if pongTask == nil {
                pongTask = Task { [weak self] in
                    guard let self else { return }
                    defer { if self.generation == token { self.pongTask = nil } }
                    do {
                        while let sequence = state.pendingPong {
                            state.pendingPong = nil
                            try await self.write(.init(kind: .pong, requestID: sequence, payload: Data()), token: token, send: send)
                        }
                    } catch { self.fail(error, token: token) }
                }
            }
        case .pong:
            guard state.authenticated, frame.payload.isEmpty,
                  frame.requestID > state.lastPongSequence,
                  frame.requestID <= state.outgoingSequence else { throw PeerDeviceSessionError.invalidProtocol }
            state.lastPongSequence = frame.requestID
        case .transferRequest, .transferReply, .transferChunk, .transferReset:
            guard state.authenticated, frame.requestID > 0,
                  let onTransferFrame else { throw PeerDeviceSessionError.invalidProtocol }
            await onTransferFrame(frame)
        case .libraryRequest, .libraryReply, .libraryChanged:
            guard state.authenticated,
                  (frame.kind == .libraryChanged ? frame.requestID == 0 : frame.requestID > 0),
                  let onTransferFrame else { throw PeerDeviceSessionError.invalidProtocol }
            await onTransferFrame(frame)
        }
        guard generation == token, !Task.isCancelled else { return }
        if state.authenticated { state.lastActivityAt = ProcessInfo.processInfo.systemUptime }
    }

    private func sendAuthentication(state: State, token: UUID,
                                    send: @escaping @MainActor (Data) async throws -> Void) async throws {
        let transcript = try Self.transcript(state: state)
        try await write(.init(kind: .authentication, requestID: 0,
            payload: try state.identity.sign(transcript)), token: token, send: send)
    }

    private func startDisplayingCode(_ peer: PeerDeviceAuthenticatedPeer, state: State, token: UUID,
                                    send: @escaping @MainActor (Data) async throws -> Void) throws {
        guard let displayPairingCode, let binding = state.channelBinding else { throw PeerDeviceSessionError.incompatible }
        let digits = String(Int.random(in: 0..<1_000_000))
        let code = String(repeating: "0", count: 6 - digits.count) + digits
        let exchange = try PeerCodeExchange(host: true, code: code, hostID: state.identity.id,
            clientID: peer.id, channelBinding: binding)
        state.codePairing = CodePairing(peer: peer, host: true, exchange: exchange)
        state.handshakeDeadline = ProcessInfo.processInfo.systemUptime + Self.pairingTimeout
        onEvent(.awaitingPairingCode)
        guard generation == token, !Task.isCancelled else { throw CancellationError() }
        codeDisplayTask = Task { [weak self] in
            await displayPairingCode(peer, code)
            guard let self, self.generation == token, !Task.isCancelled, !state.authenticated else { return }
            state.codePairing = nil
            do {
                try await self.write(.init(kind: .authorizationDenied, requestID: 0, payload: Data()), token: token, send: send)
                self.fail(PeerDeviceSessionError.authorizationDenied, token: token)
            } catch { self.fail(error, token: token) }
        }
    }

    private func startEnteringCode(_ pairing: CodePairing, state: State, token: UUID,
                                  send: @escaping @MainActor (Data) async throws -> Void) {
        guard let enterPairingCode, let binding = state.channelBinding else {
            fail(PeerDeviceSessionError.incompatible, token: token)
            return
        }
        let peer = pairing.peer
        state.handshakeDeadline = ProcessInfo.processInfo.systemUptime + Self.pairingTimeout
        onEvent(.awaitingPairingCode)
        guard generation == token, !Task.isCancelled else { return }
        codeEntryTask = Task { [weak self] in
            let code = await enterPairingCode(peer)
            guard let self, self.generation == token, !Task.isCancelled, state.codePairing === pairing else { return }
            defer { if self.generation == token { self.codeEntryTask = nil } }
            do {
                guard let code else {
                    try await self.write(.init(kind: .authorizationDenied, requestID: 0, payload: Data()), token: token, send: send)
                    throw PeerDeviceSessionError.authorizationDenied
                }
                guard PeerCodeExchange.isValid(code) else {
                    throw PeerDeviceSessionError.incorrectPairingCode
                }
                pairing.exchange = try PeerCodeExchange(host: false, code: code, hostID: peer.id,
                    clientID: state.identity.id, channelBinding: binding)
                try self.sendCodeProofIfReady(state: state, token: token, send: send)
            } catch { self.fail(error, token: token) }
        }
    }

    private func sendCodeProofIfReady(state: State, token: UUID,
                                     send: @escaping @MainActor (Data) async throws -> Void) throws {
        guard let pairing = state.codePairing, let exchange = pairing.exchange,
              let remoteMessage = pairing.remoteMessage else { return }
        guard pairing.proof == nil, codeWriteTask == nil else { throw PeerDeviceSessionError.invalidProtocol }
        let proof: PeerCodeProof
        do { proof = try exchange.finish(remoteMessage: remoteMessage) }
        catch { throw PeerDeviceSessionError.invalidProtocol }
        pairing.proof = proof
        state.sendingCodeProof = true
        codeWriteTask = Task { [weak self] in
            guard let self else { return }
            defer {
                if self.generation == token { state.sendingCodeProof = false; self.codeWriteTask = nil }
            }
            do {
                if !pairing.host {
                    try await self.write(.init(kind: .pairingMessage, requestID: 0,
                        payload: exchange.message), token: token, send: send)
                }
                try await self.write(.init(kind: .pairingProof, requestID: 0,
                    payload: proof.local), token: token, send: send)
                guard self.generation == token, !Task.isCancelled else { return }
                pairing.localProofSent = true
            } catch { self.fail(error, token: token) }
        }
    }

    private func finishAuthentication(_ peer: PeerDeviceAuthenticatedPeer, state: State, token: UUID) {
        guard generation == token, !Task.isCancelled else { return }
        state.codePairing = nil
        codeDisplayTask?.cancel()
        codeDisplayTask = nil
        codeEntryTask?.cancel()
        codeEntryTask = nil
        state.authenticated = true
        authenticated = true
        state.lastActivityAt = ProcessInfo.processInfo.systemUptime
        state.nextPingAt = state.lastActivityAt + 2
        onAuthenticated(peer)
        guard generation == token, !Task.isCancelled else { return }
        onEvent(.connected(state.lastActivityAt - state.startedAt))
    }

    private func write(_ frame: Wire.Frame, token: UUID,
                       send: @escaping @MainActor (Data) async throws -> Void) async throws {
        try await write(frame.encode(), token: token, send: send)
    }

    private func write(_ bytes: Data, token: UUID,
                       send: @escaping @MainActor (Data) async throws -> Void) async throws {
        guard generation == token, !Task.isCancelled else { throw CancellationError() }
        let previous = latestWrite.flatMap { writes[$0] }
        let id = UUID()
        let task = Task { @MainActor [weak self] in
            try await previous?.value
            guard let self, self.generation == token, !Task.isCancelled else { throw CancellationError() }
            try await send(bytes)
        }
        writes[id] = task
        latestWrite = id
        defer {
            writes.removeValue(forKey: id)
            if latestWrite == id { latestWrite = nil }
        }
        try await task.value
    }

    private func fail(_ error: Error, token: UUID) {
        guard generation == token else { return }
        stop()
        if error is Wire.Failure || error is DecodingError {
            onEvent(.failed(PeerDeviceSessionError.invalidProtocol))
        } else { onEvent(.failed(error)) }
    }

    private struct Offer: Codable {
        let publicKey: Data
        let nonce: Data
        let version: UInt16
        var bonjourDisplayName: String? = nil
        let bonjourName: String
        var requiresApproval: Bool? = nil
        var pairingRole: PairingRole? = nil
        var trustedReconnectPeerID: String? = nil
    }
    private enum PairingRole: String, Codable { case host, client }
    private final class CodePairing {
        let peer: PeerDeviceAuthenticatedPeer
        let host: Bool
        var exchange: PeerCodeExchange?
        var remoteMessage: Data?
        var proof: PeerCodeProof?
        var localProofSent = false
        init(peer: PeerDeviceAuthenticatedPeer, host: Bool, exchange: PeerCodeExchange? = nil) {
            self.peer = peer
            self.host = host
            self.exchange = exchange
        }
    }
    private final class State {
        let identity: PeerDeviceIdentity
        let expectedPeerID: String?
        let channelBinding: Data?
        let trustedReconnectPeerID: String?
        let startedAt = ProcessInfo.processInfo.systemUptime
        var handshakeDeadline = ProcessInfo.processInfo.systemUptime + 10
        var localOffer = Data()
        var remoteOffer: Data?
        var remote: Offer?
        var authenticated = false
        var signatureVerified = false
        var sendingApprovalProof = false
        var sendingCodeProof = false
        var codePairing: CodePairing?
        var lastActivityAt = ProcessInfo.processInfo.systemUptime
        var pendingPong: UInt64?
        var parser = Wire.Parser()
        var lastPongSequence: UInt64 = 0
        var outgoingSequence: UInt64 = 0
        var incomingSequence: UInt64 = 0
        var nextPingAt: TimeInterval = 0
        init(identity: PeerDeviceIdentity, expectedPeerID: String?, channelBinding: Data?, trustedReconnectPeerID: String?) {
            self.identity = identity
            self.expectedPeerID = expectedPeerID
            self.channelBinding = channelBinding
            self.trustedReconnectPeerID = trustedReconnectPeerID
        }
    }

    private static func encode<T: Encodable>(_ value: T) throws -> Data {
        let encoder = JSONEncoder()
        encoder.outputFormatting = [.sortedKeys]
        let data = try encoder.encode(value)
        guard data.count <= Wire.maximumPayload else { throw Wire.Failure.excessiveLength }
        return data
    }
    private static func decode<T: Decodable>(_ type: T.Type, _ data: Data) throws -> T {
        guard data.count <= Wire.maximumPayload else { throw Wire.Failure.excessiveLength }
        return try JSONDecoder().decode(type, from: data)
    }
    private static func nonce() throws -> Data {
        var bytes = [UInt8](repeating: 0, count: 32)
        guard SecRandomCopyBytes(kSecRandomDefault, bytes.count, &bytes) == errSecSuccess else {
            throw PeerDeviceSessionError.trust
        }
        return Data(bytes)
    }
    private static func transcript(state: State) throws -> Data {
        guard let remote = state.remote, let remoteOffer = state.remoteOffer else {
            throw PeerDeviceSessionError.invalidProtocol
        }
        var data = Data("Watermelon.Device.Session.Authentication.1\0".utf8)
        let ordered = state.identity.publicKeyData.lexicographicallyPrecedes(remote.publicKey)
            ? [state.localOffer, remoteOffer] : [remoteOffer, state.localOffer]
        for item in ordered + (state.channelBinding.map { [$0] } ?? []) {
            let size = UInt32(item.count)
            data.append(contentsOf: [24, 16, 8, 0].map { UInt8(truncatingIfNeeded: size >> $0) })
            data.append(item)
        }
        return data
    }
}
