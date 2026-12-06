import Combine
import Foundation
import os.log

private let peerDiscoveryLog = Logger(subsystem: "com.zizicici.watermelon", category: "PeerDiscovery")

@MainActor
final class PeerDiscoveryModel: ObservableObject {
    typealias Mode = IOSDeviceConnectionMethod

    enum Role: String { case host, browser }

    let mode: Mode
    let role: Role
    @Published private(set) var running = false
    @Published private(set) var connected = false
    @Published private(set) var connecting = false
    @Published private(set) var status = String(localized: "peer.status.idle")
    @Published private(set) var devices: [PeerDiscoveredDevice] = []

    var localName: String { PeerDeviceDirectory.localBonjourName() }
    let targetDevice: PeerDiscoveredDevice?
    let transfer: PeerTransferController?
    let library: PeerLibraryController?
    var onConnected: ((PeerDeviceAuthenticatedPeer) -> Void)?
    var onDiscoveryErrorChanged: ((Error?) -> Void)?
    var shouldAcceptIncoming: (() -> Bool)?
    var isHostEnabled: () -> Bool = { true }
    var authorizeIncoming: PeerDeviceSession.Authorization?
    var waitForIncomingPairing: ((String) async -> Void)?
    var trustedReconnectPeerID: ((String?, PeerDiscoveredDevice?) -> String?)?
    var isTrustedReconnect: ((PeerDeviceAuthenticatedPeer) -> Bool)?
    var displayPairingCode: (@MainActor (PeerDeviceAuthenticatedPeer, String) async -> Void)?
    var enterPairingCode: (@MainActor (PeerDeviceAuthenticatedPeer) async -> String?)?
    private(set) var awaitingApproval = false
    private(set) var awaitingPairingCode = false
    var acceptPeer: ((PeerDeviceAuthenticatedPeer, PeerDiscoveredDevice?) -> Bool)?
    private(set) var failure: Error?
    private var discoveryFailure: Error?
    var connectedDevice: PeerDiscoveredDevice? {
        device(for: authenticatedPeer)
    }
    func device(for peer: PeerDeviceAuthenticatedPeer?) -> PeerDiscoveredDevice? {
        if let device = transport?.connectedDevice { return device }
        if mode == .bonjour, let peer {
            return .init(id: "\(peer.bonjourName)|\(PeerDeviceProtocol.service)|local.", name: peer.displayName)
        }
        return requestedDevice ?? targetDevice
    }
    var peer: PeerDeviceAuthenticatedPeer? { authenticatedPeer }
    var hasPendingConnection: Bool { connecting || awaitingTarget }
    private var homeOwnsConnection = false
    private var homeTarget: PeerDiscoveredDevice?
    private var homePeerID: String?
    private let expectedPeerID: String?
    private let makeTransport: (Mode, String, String?) throws -> any PeerDiscoveryTransport
    private var transport: (any PeerDiscoveryTransport)?
    private var generation = UUID()
    private var resumesAfterBackground = false
    private var awaitingTarget = false
    private var targetTimeoutTask: Task<Void, Never>?
    private var requestedDevice: PeerDiscoveredDevice?
    private var authenticatedPeer: PeerDeviceAuthenticatedPeer?
    private var releaseTask: Task<Void, Never>?

    var canConnect: Bool {
        running && !connecting && !connected
    }

    init(
        mode: Mode = .bonjour,
        role: Role = .host,
        targetDevice: PeerDiscoveredDevice? = nil,
        expectedPeerID: String? = nil,
        transfer: PeerTransferController? = nil,
        preferences: UserDefaults = PeerNodeReceivingMode.userDefaults,
        makeTransport: ((Mode, String) throws -> any PeerDiscoveryTransport)? = nil
    ) {
        self.targetDevice = targetDevice
        self.expectedPeerID = expectedPeerID
        self.transfer = transfer
        self.library = transfer.map { _ in PeerLibraryController() }
        self.makeTransport = { mode, name, targetID in
            if let makeTransport { return try makeTransport(mode, name) }
            switch mode {
            case .bonjour: return try BonjourPeerDiscovery(name: name, targetID: targetID, preferences: preferences)
            case .nearby:
                if #available(iOS 26.0, *) { return try WiFiAwarePeerDiscovery(targetID: targetID, preferences: preferences) }
                throw PeerDiscoveryError.unavailable
            }
        }
        self.mode = mode
        self.role = role
    }

    func start() {
        stop()
        failure = nil
        guard role != .host || isHostEnabled() else { return }
        if let releaseTask {
            let token = generation
            Task { [weak self] in
                await releaseTask.value
                guard let self, self.generation == token else { return }
                self.releaseTask = nil
                self.start()
            }
            return
        }
        let token = generation
        let target = homeTarget ?? targetDevice
        awaitingTarget = role == .browser && target != nil
        do {
            let transport = try makeTransport(mode, localName, target?.id)
            self.transport = transport
            if transfer != nil { configureConnection(on: transport, token: token, target: target) }
            transport.onDevices = { [weak self] devices in
                guard let self, self.generation == token else { return }
                self.devices = devices.filter { target == nil || $0.id == target?.id }
                if self.awaitingTarget, let device = self.devices.first {
                    self.awaitingTarget = false
                    self.targetTimeoutTask?.cancel()
                    self.connect(device)
                }
            }
            transport.onStatus = { [weak self] status in
                guard let self, self.generation == token else { return }
                if !self.connecting && !self.connected { self.status = status }
                self.log(status)
            }
            transport.onConnectionEvent = { [weak self] event in
                guard let self, self.generation == token else { return }
                self.handle(event)
            }
            running = true
            status = String(localized: "peer.status.starting")
            log("Discovery started")
            try transport.start(host: role == .host)
            if awaitingTarget {
                targetTimeoutTask = Task { [weak self] in
                    do { try await Task.sleep(for: .seconds(15)) }
                    catch { return }
                    guard let self, self.generation == token, self.awaitingTarget else { return }
                    self.stop()
                    self.failure = PeerDiscoveryError.timedOut
                    self.status = String(localized: "peer.saved.notFound")
                    self.log(self.status)
                }
            }
        } catch {
            stop()
            failure = error
            status = error.localizedDescription
            log(status)
        }
    }

    private func configureConnection(on transport: any PeerDiscoveryTransport, token: UUID,
                                     target: PeerDiscoveredDevice?) {
        transport.shouldAcceptIncoming = { [weak self] in
            guard let self, self.generation == token, self.isHostEnabled() else { return false }
            return self.shouldAcceptIncoming?() ?? true
        }
        let pin = homePeerID ?? expectedPeerID
        let trusted = trustedReconnectPeerID?(pin, target)
        transport.trustedReconnectPeerID = trusted == pin ? trusted : nil
        if role == .host {
            transport.isTrustedReconnect = { [weak self] peer in
                guard let self, self.generation == token, self.isHostEnabled(),
                      self.acceptPeer?(peer, self.device(for: peer)) ?? true else { return false }
                return self.isTrustedReconnect?(peer) ?? false
            }
            transport.authorizeIncoming = { [weak self] peer in
                guard let self, self.generation == token, self.isHostEnabled() else { return false }
                if let wait = self.waitForIncomingPairing, let id = self.device(for: peer)?.id { await wait(id) }
                guard self.generation == token, self.isHostEnabled(), !Task.isCancelled,
                      self.acceptPeer?(peer, self.device(for: peer)) ?? true,
                      let authorize = self.authorizeIncoming, await authorize(peer) else { return false }
                return self.generation == token && self.isHostEnabled()
                    && (self.acceptPeer?(peer, self.device(for: peer)) ?? true)
            }
        }
        if mode == .bonjour {
            transport.displayPairingCode = { [weak self] peer, code in
                guard let self, self.generation == token, !Task.isCancelled else { return }
                await self.displayPairingCode?(peer, code)
            }
            transport.enterPairingCode = { [weak self] peer in
                guard let self, self.generation == token, !Task.isCancelled else { return nil }
                let code = await self.enterPairingCode?(peer)
                guard self.generation == token, !Task.isCancelled else { return nil }
                return code
            }
        }
        transport.onTransferFrame = { [weak self] frame in
            guard let self, self.generation == token else { return }
            switch frame.kind {
            case .libraryRequest, .libraryReply, .libraryChanged: await self.library?.receive(frame)
            default: self.transfer?.receive(frame)
            }
        }
        transport.expectedPeerID = homePeerID ?? expectedPeerID
        transport.onAuthenticated = { [weak self] peer in
            guard let self, self.generation == token else { return }
            self.authenticatedPeer = peer
            guard self.acceptPeer?(peer, self.connectedDevice) ?? true else {
                self.stop()
                self.failure = PeerDeviceSessionError.trust
                self.status = PeerDeviceSessionError.trust.localizedDescription
                self.log("incoming rejected")
                return
            }
            self.log("protocol=0.0.\(PeerDeviceProtocol.version) peer=\(peer.id)")
        }
    }

    func connect(_ device: PeerDiscoveredDevice) {
        guard transfer != nil, canConnect else { return }
        requestedDevice = device
        transport?.expectedPeerID = homePeerID ?? expectedPeerID
        transport?.connect(id: device.id)
    }

    func handoffToHome() {
        homeOwnsConnection = true
        homeTarget = requestedDevice ?? targetDevice
        homePeerID = authenticatedPeer?.id
        transport?.expectedPeerID = homePeerID
    }

    func reconnectFromHome(rediscover: Bool = false) async {
        guard homeOwnsConnection, !connected else { return }
        let token = generation
        if role == .host && running && discoveryFailure == nil && !rediscover {
            if let failure, PeerDeviceConnectionRetryPolicy.shouldRetry(failure) { self.failure = nil }
        }
        await awaitDrain()
        guard generation == token, !Task.isCancelled, !connected else { return }
        releaseTask = nil
        if role == .host && running && discoveryFailure == nil && !rediscover { return }
        start()
    }

    func disconnect() {
        if discoveryFailure != nil && !homeOwnsConnection { stop() }
        else { _ = disconnectChannels(); transport?.disconnect() }
        awaitingApproval = false
        awaitingPairingCode = false
        connecting = false
        connected = false
        authenticatedPeer = nil
        status = String(localized: "peer.status.disconnected")
        log(status)
    }

    func stop() {
        generation = UUID()
        discoveryFailure = nil
        targetTimeoutTask?.cancel()
        targetTimeoutTask = nil
        awaitingTarget = false
        requestedDevice = nil
        authenticatedPeer = nil
        let oldTransport = transport
        transport = nil
        oldTransport?.stop()
        _ = disconnectChannels()
        running = false
        awaitingApproval = false
        awaitingPairingCode = false
        connecting = false
        connected = false
        devices = []
        status = String(localized: "peer.status.idle")
        resumesAfterBackground = false
    }

    func stopHostDiscovery() {
        guard role == .host else { return }
        if connected {
            transport?.stopDiscovery()
            discoveryFailure = PeerDiscoveryError.unavailable
        } else { stop() }
    }

    func enteredBackground() {
        let wasRunning = running
        stop()
        resumesAfterBackground = wasRunning
        if wasRunning {
            status = String(localized: "peer.status.background")
            log(status)
        }
    }

    func enteredForeground() {
        guard resumesAfterBackground else { return }
        start()
    }

    private func handle(_ event: PeerConnectionEvent) {
        switch event {
        case .discoveryWaiting(let error):
            onDiscoveryErrorChanged?(error)
            return
        case .discoveryReady:
            onDiscoveryErrorChanged?(nil)
            return
        case .discoveryFailed(let error):
            onDiscoveryErrorChanged?(error)
            if connected || connecting {
                discoveryFailure = error
                transport?.stopDiscovery()
                log(error.localizedDescription)
                return
            }
            stop()
            failure = error
            status = error.localizedDescription
        case .awaitingApproval:
            awaitingPairingCode = false
            awaitingApproval = true
            status = String(localized: "peer.authorization.waiting")
            return
        case .awaitingPairingCode:
            awaitingApproval = false
            awaitingPairingCode = true
            status = String(localized: "peer.pairing.waiting")
            return
        case .connecting:
            awaitingApproval = false
            awaitingPairingCode = false
            failure = nil
            connecting = true
            connected = false
            authenticatedPeer = nil
            status = String(localized: "peer.status.connecting")
        case .connected(let duration):
            awaitingApproval = false
            awaitingPairingCode = false
            connecting = false
            connected = true
            status = String(localized: "peer.status.connected")
            if authenticatedPeer != nil, let transport {
                library?.connect(send: { [weak transport] kind, id, data in
                    guard let transport else { throw PeerLibraryError.disconnected }
                    try await transport.sendTransfer(kind: kind, requestID: id, payload: data)
                }, disconnect: { [weak self] in self?.disconnect() })
                transfer?.connect(send: { [weak transport] kind, id, data in
                    guard let transport else { throw PeerTransferError.disconnected }
                    try await transport.sendTransfer(kind: kind, requestID: id, payload: data)
                }, sendBatch: { [weak transport] frames in
                    guard let transport else { throw PeerTransferError.disconnected }
                    try await transport.sendTransfers(frames)
                }, disconnect: { [weak self] in self?.disconnect() })
            }
            if let authenticatedPeer { onConnected?(authenticatedPeer) }
            log("\(status) \(Int(duration * 1000)) ms")
            return
        case .failed(let error):
            awaitingApproval = false
            awaitingPairingCode = false
            if discoveryFailure != nil && !homeOwnsConnection { stop() }
            else { _ = disconnectChannels() }
            failure = error
            connecting = false
            connected = false
            authenticatedPeer = nil
            status = error.localizedDescription
        }
        log(status)
    }

    func awaitDrain() async {
        await releaseTask?.value
        await transfer?.awaitDrain()
        await library?.awaitDrain()
    }

    @discardableResult
    private func disconnectChannels() -> Task<Void, Never>? {
        let previous = releaseTask
        let transferDrain = transfer?.disconnect()
        let libraryDrain = library?.disconnect()
        guard transferDrain != nil || libraryDrain != nil else { return previous }
        let drain = Task {
            await previous?.value
            await transferDrain?.value
            await libraryDrain?.value
        }
        releaseTask = drain
        return drain
    }

    private func log(_ text: String) {
        peerDiscoveryLog.info("[\(self.mode.rawValue, privacy: .public)/\(self.role.rawValue, privacy: .public)] \(text, privacy: .public)")
    }
}
