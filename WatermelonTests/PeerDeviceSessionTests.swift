#if DEBUG
import XCTest
@testable import Watermelon

final class PeerDeviceSessionTests: XCTestCase {
    @MainActor
    func testHandshakeRejectsDifferentVersionBeforeApproval() async throws {
        struct Offer: Encodable {
            let publicKey: Data
            let nonce: Data
            let version: UInt16
            let bonjourName: String
        }
        let remote = PeerDeviceIdentity()
        let events = DeviceSessionEvents()
        let inbox = DeviceSessionInbox()
        let session = PeerDeviceSession(onEvent: events.record, onAuthenticated: events.authenticated)
        session.authorizeIncoming = { _ in XCTFail("Incompatible peer reached approval"); return false }
        session.start(identity: .init(), expectedPeerID: remote.id,
            send: { _ in }, receive: { await inbox.receive() }, cancel: { inbox.continuation.finish() })
        defer { session.stop() }
        let offer = Offer(publicKey: remote.publicKeyData, nonce: Data(repeating: 0, count: 32),
            version: PeerDeviceProtocol.version - 1, bonjourName: "Remote")
        let frame = PeerDeviceProtocol.Frame(kind: .hello, requestID: 0,
            payload: try JSONEncoder().encode(offer))
        inbox.continuation.yield(try frame.encode())
        try await waitUntil { !events.errors.isEmpty }
        XCTAssertEqual(events.errors.first as? PeerDeviceSessionError, .incompatible)
        XCTAssertTrue(events.peers.isEmpty)
    }

    @MainActor
    func testTrustedPairingReconnectAndEitherSideForgettingTrust() async throws {
        let host = PeerDeviceIdentity(), client = PeerDeviceIdentity()
        for (clientTrustsHost, hostTrustsClient) in [(false, false), (true, true), (true, false), (false, true)] {
            let pair = DeviceSessionPair(leftIdentity: client, rightIdentity: host)
            let ui = DevicePairingUI(pair)
            var approvals = 0
            pair.left.trustedReconnectPeerID = clientTrustsHost ? host.id : nil
            pair.right.isTrustedReconnect = { peer in XCTAssertEqual(peer.id, client.id); return hostTrustsClient }
            pair.right.authorizeIncoming = { _ in approvals += 1; return true }
            ui.input.open()
            ui.start(pair)
            defer { ui.release(); pair.stop() }
            try await waitUntil { pair.leftEvents.peers.count == 1 && pair.rightEvents.peers.count == 1 }
            let skipsCode = clientTrustsHost && hostTrustsClient
            XCTAssertEqual(approvals, skipsCode ? 0 : 1)
            XCTAssertEqual(ui.entryCount, skipsCode ? 0 : 1)
            XCTAssertEqual(ui.code == nil, skipsCode)
            XCTAssertTrue(pair.leftEvents.errors.isEmpty)
            XCTAssertTrue(pair.rightEvents.errors.isEmpty)
        }
    }

    @MainActor
    func testPairingCodeWaitsForApprovalAndBothProofsBeforeOpeningChannels() async throws {
        let pair = DeviceSessionPair()
        let ui = DevicePairingUI(pair)
        let consent = PairingGate()
        pair.right.authorizeIncoming = { _ in await consent.wait(); return true }
        var received = 0
        pair.right.onTransferFrame = { _ in received += 1 }
        ui.start(pair)
        defer { consent.open(); ui.release(); pair.stop() }
        try await waitUntil { consent.waiterCount == 1 }
        XCTAssertNil(ui.code)
        XCTAssertFalse(ui.entered)
        consent.open()
        try await waitUntil { ui.entered && ui.code != nil }
        let code = try XCTUnwrap(ui.code)
        XCTAssertEqual(code.utf8.count, 6)
        XCTAssertTrue(code.utf8.allSatisfy { (48...57).contains($0) })
        XCTAssertTrue(pair.leftEvents.peers.isEmpty)
        XCTAssertTrue(pair.rightEvents.peers.isEmpty)
        for session in [pair.left, pair.right] {
            do { try await session.sendTransfer(kind: .libraryRequest, requestID: 1, payload: Data()); XCTFail("Unconfirmed session opened") }
            catch { XCTAssertEqual(error as? PeerDeviceSessionError, .incompatible) }
        }
        ui.input.open()
        try await waitUntil { pair.leftEvents.peers.count == 1 && pair.rightEvents.peers.count == 1 && ui.displayCancelled }
        try await pair.left.sendTransfer(kind: .libraryRequest, requestID: 1, payload: Data())
        try await waitUntil { received == 1 }
        XCTAssertTrue(pair.leftEvents.errors.isEmpty)
        XCTAssertTrue(pair.rightEvents.errors.isEmpty)
        XCTAssertEqual(ui.entryCount, 1)
    }

    @MainActor
    func testIncorrectPairingCodeFailsBothPeersWithoutRetryingTheEntry() async throws {
        let pair = DeviceSessionPair()
        let ui = DevicePairingUI(pair, enteredCode: { code in
            (code.first == "0" ? "1" : "0") + code.dropFirst()
        })
        ui.input.open()
        ui.start(pair)
        defer { ui.release(); pair.stop() }
        try await waitUntil { !pair.leftEvents.errors.isEmpty && !pair.rightEvents.errors.isEmpty }
        XCTAssertEqual(pair.leftEvents.errors.first as? PeerDeviceSessionError, .incorrectPairingCode)
        XCTAssertEqual(pair.rightEvents.errors.first as? PeerDeviceSessionError, .incorrectPairingCode)
        XCTAssertTrue(pair.leftEvents.peers.isEmpty)
        XCTAssertTrue(pair.rightEvents.peers.isEmpty)
        XCTAssertEqual(ui.entryCount, 1)
        try await waitUntil { ui.displayCancelled }
    }

    @MainActor
    private func waitUntil(timeout: TimeInterval = 4, _ predicate: () -> Bool) async throws {
        let end = ProcessInfo.processInfo.systemUptime + timeout
        while !predicate(), ProcessInfo.processInfo.systemUptime < end {
            try await Task.sleep(for: .milliseconds(10))
        }
        XCTAssertTrue(predicate())
    }
}

@MainActor
private final class DevicePairingUI {
    let input = PairingGate()
    let display = PairingGate()
    private(set) var code: String?
    private(set) var entered = false
    private(set) var entryCount = 0
    private(set) var displayCancelled = false
    init(_ pair: DeviceSessionPair, enteredCode: @escaping (String) -> String? = { $0 }) {
        pair.left.requiresPairingCode = true
        pair.left.requiresRemoteApproval = true
        pair.right.requiresPairingCode = true
        pair.right.authorizeIncoming = { _ in true }
        pair.right.displayPairingCode = { [self] _, code in
            self.code = code
            await withTaskCancellationHandler { await display.wait() } onCancel: {
                Task { @MainActor [self] in displayCancelled = true; display.open() }
            }
        }
        pair.left.enterPairingCode = { [self] _ in
            entered = true
            entryCount += 1
            await input.wait()
            while code == nil, !Task.isCancelled { await Task.yield() }
            return code.flatMap(enteredCode)
        }
    }
    func start(_ pair: DeviceSessionPair) {
        let binding = Data(repeating: 7, count: 32)
        pair.start(binding: binding)
    }
    func release() { input.open(); display.open() }
}

@MainActor
private final class DeviceSessionEvents {
    var peers: [PeerDeviceAuthenticatedPeer] = []
    var errors: [Error] = []
    func authenticated(_ peer: PeerDeviceAuthenticatedPeer) { peers.append(peer) }
    func record(_ event: PeerConnectionEvent) {
        switch event {
        case .failed(let error): errors.append(error)
        default: break
        }
    }
}

@MainActor
private final class DeviceSessionInbox {
    let continuation: AsyncStream<Data>.Continuation
    private var iterator: AsyncStream<Data>.Iterator
    init() {
        let (stream, continuation) = AsyncStream<Data>.makeStream(bufferingPolicy: .bufferingOldest(16))
        self.continuation = continuation
        iterator = stream.makeAsyncIterator()
    }
    func receive() async -> Data {
        var iterator = iterator
        let result = await iterator.next() ?? Data()
        self.iterator = iterator
        return result
    }
}

@MainActor
private final class DeviceSessionPair {
    let leftIdentity: PeerDeviceIdentity
    let rightIdentity: PeerDeviceIdentity
    let leftEvents = DeviceSessionEvents(), rightEvents = DeviceSessionEvents()
    let leftInbox = DeviceSessionInbox(), rightInbox = DeviceSessionInbox()
    let left: PeerDeviceSession
    let right: PeerDeviceSession
    init(leftIdentity: PeerDeviceIdentity = .init(), rightIdentity: PeerDeviceIdentity = .init()) {
        self.leftIdentity = leftIdentity
        self.rightIdentity = rightIdentity
        left = PeerDeviceSession(onEvent: leftEvents.record, onAuthenticated: leftEvents.authenticated)
        right = PeerDeviceSession(onEvent: rightEvents.record, onAuthenticated: rightEvents.authenticated)
    }
    func start(binding: Data) {
        left.start(identity: leftIdentity, expectedPeerID: rightIdentity.id, channelBinding: binding,
            send: { [rightInbox] in rightInbox.continuation.yield($0) },
            receive: { [leftInbox] in await leftInbox.receive() }, cancel: { [leftInbox] in leftInbox.continuation.finish() })
        right.start(identity: rightIdentity, expectedPeerID: leftIdentity.id, channelBinding: binding,
            send: { [leftInbox] in leftInbox.continuation.yield($0) },
            receive: { [rightInbox] in await rightInbox.receive() }, cancel: { [rightInbox] in rightInbox.continuation.finish() })
    }
    func stop() { left.stop(); right.stop() }
}
@MainActor
private final class PairingGate {
    private var opened = false
    private var waiters: [CheckedContinuation<Void, Never>] = []
    var waiterCount: Int { waiters.count }
    func wait() async { if !opened { await withCheckedContinuation { waiters.append($0) } } }
    func open() { opened = true; let pending = waiters; waiters.removeAll(); for waiter in pending { waiter.resume() } }
}
#endif
