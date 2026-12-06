import Foundation
import XCTest
@testable import Watermelon

@MainActor
final class PeerDeviceNodeServiceTests: XCTestCase {
    func testWiFiAwareTargetLookupIncludesLateResults() throws {
        guard #available(iOS 26.0, *) else { throw XCTSkip("Wi-Fi Aware requires iOS 26") }
        let results = Array(1...65)
        let selected = WiFiAwarePeerDiscovery.findEndpoint(results, targetID: "65", id: String.init)
        XCTAssertEqual(selected, 65)
        let missing = WiFiAwarePeerDiscovery.findEndpoint(results, targetID: "66", id: String.init)
        XCTAssertNil(missing)
    }

    func testBonjourConnectableOnlyAcceptsAnExistingIncomingGrant() async throws {
        let defaults = try XCTUnwrap(UserDefaults(suiteName: UUID().uuidString))
        let hosts = HostHarness()
        let env = try environment(hosts: hosts, preferences: defaults)
        let service = env.service
        defer { service.setActive(false); env.cleanup() }
        service.setReceivingMode(.discoverable, for: .bonjour)
        service.setReceivingMode(.connectable, for: .nearby)
        service.setReceivingMode(.connectable, for: .bonjour)
        XCTAssertEqual(PeerNodeReceivingMode.load(from: defaults), [.bonjour: .connectable, .nearby: .connectable])
        service.canAcceptIncoming = { true }
        service.setActive(true)
        let transport = try XCTUnwrap(hosts.transports.first)
        let device = PeerDiscoveredDevice(id: "known", name: "Peer")
        transport.connectedDevice = device
        let trust = try XCTUnwrap(transport.isTrustedReconnect)
        let authorize = try XCTUnwrap(transport.authorizeIncoming)
        service.onAuthorizationRequest = { request in
            if let request { XCTFail("A new request must not reach the prompt"); service.resolveAuthorization(request.id, allowed: false) }
        }
        XCTAssertFalse(trust(HostTransport.peer))
        let allowed = await authorize(HostTransport.peer)
        XCTAssertFalse(allowed)
        try service.profiles.authorizeIncoming(name: device.name, method: .bonjour, locator: device.id, peerID: HostTransport.peer.id)
        XCTAssertTrue(trust(HostTransport.peer))
        try service.profiles.revokeIncoming(XCTUnwrap(service.profiles.incomingAuthorization(method: .bonjour, locator: device.id)))
        XCTAssertFalse(trust(HostTransport.peer))
        service.setReceivingMode(.disabled, for: .bonjour)
        XCTAssertEqual(service.receivingModes, [.nearby: .connectable])
    }

    func testForgottenDeviceCanRequestFreshConsentAndReconnectWithoutBecomingADestination() async throws {
        for method in [IOSDeviceConnectionMethod.bonjour, .nearby] {
            let device = PeerDiscoveredDevice(id: method == .bonjour ? "Incoming|\(PeerDeviceProtocol.service)|local." : "42", name: "A3715")
            let connectedDevice = method == .nearby ? PeerDiscoveredDevice(id: device.id, name: nil) : device
            let directory = PeerDeviceDirectory(supportsNearby: true, deviceUpdates: { _ in try await Task.sleep(for: .seconds(60)) })
            directory.replacePairedDevices([device])
            let hosts = HostHarness()
            let env = try environment(hosts: hosts, deviceDirectory: directory)
            let service = env.service
            defer { service.disconnectServingDevice(); service.setActive(false); env.cleanup() }
            var peer = HostTransport.peer
            peer.bonjourDisplayName = method == .bonjour ? "书房 A3715" : nil
            let expectedName = method == .nearby ? device.name : peer.displayName
            let identity = peer.id
            let old = try service.profiles.save(name: device.name, method: method, locator: device.id,
                verifiedPeerID: identity)
            try service.profiles.authorizeIncoming(name: device.name, method: method, locator: device.id, peerID: identity)
            try service.profiles.forget(old)
            service.canAcceptIncoming = { true }
            service.onStartServing = { _ in }
            service.setReceivingMode(method == .bonjour ? .discoverable : .connectable, for: method)
            service.setActive(true)
            let transport = try XCTUnwrap(hosts.transports.first)
            transport.connectedDevice = connectedDevice
            XCTAssertFalse(try XCTUnwrap(transport.isTrustedReconnect)(peer))
            let authorize = try XCTUnwrap(transport.authorizeIncoming)
            for allowed in [false, true] {
                var prompted = false
                service.onAuthorizationRequest = { request in
                    guard let request else { return }
                    XCTAssertEqual(request.deviceName, expectedName)
                    prompted = true
                    service.resolveAuthorization(request.id, allowed: allowed)
                }
                let accepted = await authorize(peer)
                XCTAssertTrue(prompted, "A forgotten device must reach the authorization prompt over \(method)")
                XCTAssertEqual(accepted, allowed)
                XCTAssertNil(try service.profiles.incomingAuthorization(method: method, locator: device.id))
            }
            transport.establish(peer)
            try await waitUntil { service.servingConnection != nil }
            XCTAssertTrue(try service.profiles.profiles().isEmpty)
            XCTAssertEqual(service.servingConnection?.name, expectedName)
            XCTAssertEqual(try service.profiles.incomingAuthorizations().map(\.name), [expectedName])
            XCTAssertFalse(service.profiles.canAutoConnect(old))
            service.disconnectServingDevice()
            try await waitUntil { hosts.transports.count == 2 }
            let fresh = hosts.transports[1]
            fresh.connectedDevice = connectedDevice
            XCTAssertTrue(try XCTUnwrap(fresh.isTrustedReconnect)(peer))
            peer.bonjourDisplayName = "旅行 A3715"
            peer.reusedIncomingAuthorization = true
            fresh.establish(peer)
            try await waitUntil { service.servingConnection != nil }
            XCTAssertEqual(try service.profiles.incomingAuthorizations().map(\.name), ["旅行 A3715"])
        }
    }

    func testBonjourAddCommitsAndHandsOffOnlyTheAuthenticatedConnection() async throws {
        let harness = HostHarness()
        let env = try environment(hosts: harness)
        let service = env.service
        let device = PeerDiscoveredDevice(id: "Phone|_wm-device._tcp|local.", name: "书房的 iPhone")
        var adopted: HomePeerConnection?
        service.canAcceptIncoming = { true }
        service.onAdoptConnection = { connection, _ in adopted = connection }
        service.setActive(true)
        service.beginSetup()
        defer { adopted?.close(); service.endSetup(); env.cleanup() }

        let cancelled = Task { try await service.addBonjourDevice(device) { _ in } }
        try await waitUntil { harness.transports.count == 1 }
        let old = harness.transports[0]
        old.onDevices?([device])
        old.onConnectionEvent?(.awaitingApproval)
        XCTAssertTrue(try service.profiles.profiles().isEmpty)
        cancelled.cancel()
        do { _ = try await cancelled.value; XCTFail("Cancelled add completed") } catch is CancellationError {}
        old.establish()
        XCTAssertTrue(try service.profiles.profiles().isEmpty)
        XCTAssertNil(adopted)

        let add = Task { try await service.addBonjourDevice(device) { _ in } }
        try await waitUntil { harness.transports.count == 2 }
        let transport = harness.transports[1]
        transport.onDevices?([device])
        transport.onConnectionEvent?(.awaitingPairingCode)
        XCTAssertTrue(try service.profiles.profiles().isEmpty)
        XCTAssertNil(adopted)
        transport.establish()
        let saved = try await add.value
        XCTAssertEqual(saved.name, device.name)
        XCTAssertEqual(saved.iosDeviceParams?.locator, device.id)
        XCTAssertEqual(saved.iosDeviceParams?.peerID, HostTransport.peer.id)
        XCTAssertEqual(try service.profiles.profiles().map(\.id), [saved.id])
        XCTAssertTrue(adopted?.model === harness.models[1])
        XCTAssertEqual(adopted?.profile?.id, saved.id)
        try env.dependencies.databaseManager.setServerProfileName("家里的手机", profileID: XCTUnwrap(saved.id))
        let reselected = try await service.addBonjourDevice(device) { _ in }
        XCTAssertEqual(reselected.id, saved.id)
        XCTAssertEqual(reselected.name, "家里的手机")
        XCTAssertEqual(harness.transports.count, 2)
    }

    func testSystemPairingSavesBeforeDirectoryUpdateAndConnectsWhenDeviceAppears() async throws {
        let hosts = HostHarness()
        let directory = PeerDeviceDirectory(supportsNearby: true, deviceUpdates: { _ in
            try await Task.sleep(for: .seconds(60))
        })
        let env = try environment(hosts: hosts, deviceDirectory: directory)
        let service = env.service
        defer { service.setActive(false); env.cleanup() }
        let device = PeerDiscoveredDevice(id: "42", name: "A2400")
        let other = PeerDiscoveredDevice(id: "43", name: "A3521")
        directory.replacePairedDevices([other])
        XCTAssertTrue(try service.profiles.profiles().isEmpty)
        var refreshed = false
        service.onProfilesChanged = { refreshed = true }
        let saved = try service.savePairedNearbyDevice(device)
        XCTAssertTrue(refreshed)
        XCTAssertEqual(saved.iosDeviceParams?.locator, device.id)
        XCTAssertEqual(saved.name, device.name)
        XCTAssertEqual(saved.iosDeviceParams?.method, .nearby)
        XCTAssertNil(saved.iosDeviceParams?.peerID)
        XCTAssertFalse(service.profiles.canAutoConnect(saved))
        XCTAssertEqual(try service.savePairedNearbyDevice(device).id, saved.id)
        XCTAssertEqual(try service.profiles.profiles().map(\.id), [saved.id])
        XCTAssertEqual(try service.unaddedNearbyDevices(among: service.profiles.profiles()), [other])
        XCTAssertTrue(try service.profiles.incomingAuthorizations().isEmpty)
        XCTAssertTrue(hosts.transports.isEmpty)

        service.setActive(true)
        let establish = Task {
            directory.replacePairedDevices([other, device])
            try await waitUntil { hosts.transports.count == 1 }
            try XCTUnwrap(hosts.transports.first).establish()
        }
        defer { establish.cancel() }
        let connection = try await service.connect(profile: saved)
        defer { connection.close() }
        try await establish.value
        XCTAssertEqual(connection.profile?.id, saved.id)
        XCTAssertEqual(connection.profile?.iosDeviceParams?.peerID, HostTransport.peer.id)
    }

    func testNearbyTrustedReconnectStopsWhenSystemPairingIsRemoved() throws {
        let directory = PeerDeviceDirectory(supportsNearby: true, deviceUpdates: { _ in
            try await Task.sleep(for: .seconds(60))
        })
        directory.replacePairedDevices([.init(id: "paired", name: "Nearby")])
        let hosts = HostHarness()
        let env = try environment(hosts: hosts, deviceDirectory: directory)
        defer { env.service.setReceivingMode(.disabled, for: .nearby); env.cleanup() }
        try env.service.profiles.authorizeIncoming(name: "Nearby", method: .nearby, locator: "paired", peerID: HostTransport.peer.id)
        env.service.canAcceptIncoming = { true }
        env.service.setReceivingMode(.connectable, for: .nearby)
        env.service.setActive(true)
        let index = try XCTUnwrap(hosts.models.firstIndex(where: { $0.mode == .nearby }))
        let transport = hosts.transports[index]
        transport.connectedDevice = .init(id: "paired", name: "Nearby")
        let trust = try XCTUnwrap(transport.isTrustedReconnect)
        XCTAssertTrue(trust(HostTransport.peer))
        directory.replacePairedDevices([])
        XCTAssertFalse(trust(HostTransport.peer))
    }

    private struct Environment {
        let directory: URL
        let dependencies: DependencyContainer
        let service: PeerDeviceNodeService

        func cleanup() {
            try? dependencies.databaseManager.dbQueue.close()
            try? FileManager.default.removeItem(at: directory)
        }
    }

    private func waitUntil(_ predicate: () -> Bool) async throws {
        let deadline = ContinuousClock.now.advanced(by: .seconds(2))
        while !predicate(), ContinuousClock.now < deadline { try await Task.sleep(for: .milliseconds(1)) }
        XCTAssertTrue(predicate())
        guard predicate() else { throw PeerDiscoveryError.timedOut }
    }

    private func environment(hosts: HostHarness, deviceDirectory: PeerDeviceDirectory? = nil,
                             preferences: UserDefaults = UserDefaults(suiteName: UUID().uuidString)!) throws -> Environment {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent("peer-node-tests-\(UUID())")
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let database = try DatabaseManager(databaseURL: directory.appendingPathComponent("test.sqlite"))
        let dependencies = DependencyContainer(databaseManager: database, startProfileReachability: false,
            reconcileOneDriveAccounts: false)
        hosts.makeTransfer = {
            let bridge = PeerPhotoLibraryBridge(fetchAssets: { _ in [] },
                importer: { _, _ in throw PeerLibraryError.unavailable },
                inspector: { _, _ in throw PeerLibraryError.unavailable }, writeIndex: { _, _, _ in })
            return PeerTransferController(bridge: bridge,
                disk: PeerTransferDiskStore(root: directory.appendingPathComponent(UUID().uuidString)))
        }
        let service = PeerDeviceNodeService(dependencies: dependencies, fetchAssets: { _ in [] },
            directory: deviceDirectory, preferences: preferences,
            modelFactory: hosts.makeModel)
        return .init(directory: directory, dependencies: dependencies, service: service)
    }
}

@MainActor
private final class HostHarness {
    var transports: [HostTransport] = []
    var models: [PeerDiscoveryModel] = []
    var makeTransfer: (() throws -> PeerTransferController)?
    func makeModel(_ method: IOSDeviceConnectionMethod, role: PeerDiscoveryModel.Role = .host,
                   target: PeerDiscoveredDevice? = nil, expectedID: String? = nil) throws -> PeerDiscoveryModel {
        let model = PeerDiscoveryModel(mode: method, role: role, targetDevice: target, expectedPeerID: expectedID,
            transfer: try makeTransfer?(), makeTransport: { [weak self] _, _ in
            let transport = HostTransport()
            self?.transports.append(transport)
            return transport
        })
        models.append(model)
        return model
    }

}

@MainActor
private final class HostTransport: PeerDiscoveryTransport {
    static let peer = PeerDeviceAuthenticatedPeer(id: String(repeating: "a", count: 64),
        bonjourName: "Incoming")
    func establish(_ peer: PeerDeviceAuthenticatedPeer = HostTransport.peer) {
        onAuthenticated?(peer)
        onConnectionEvent?(.connected(0.01))
    }
    var connectedDevice: PeerDiscoveredDevice?
    var shouldAcceptIncoming: (() -> Bool)?
    var onDevices: (([PeerDiscoveredDevice]) -> Void)?
    var onStatus: ((String) -> Void)?
    var onConnectionEvent: ((PeerConnectionEvent) -> Void)?
    var onAuthenticated: ((PeerDeviceAuthenticatedPeer) -> Void)?
    var authorizeIncoming: PeerDeviceSession.Authorization?
    var trustedReconnectPeerID: String?
    var isTrustedReconnect: ((PeerDeviceAuthenticatedPeer) -> Bool)?
    var displayPairingCode: (@MainActor (PeerDeviceAuthenticatedPeer, String) async -> Void)?
    var enterPairingCode: (@MainActor (PeerDeviceAuthenticatedPeer) async -> String?)?
    var expectedPeerID: String?
    var onTransferFrame: (@MainActor @Sendable (PeerDeviceProtocol.Frame) async -> Void)?
    func start(host: Bool) throws {}
    func connect(id: String) {}
    func disconnect() {}
    func stopDiscovery() {}
    func stop() {}
    func sendTransfer(kind: PeerDeviceProtocol.Frame.Kind, requestID: UInt64, payload: Data) async throws {}
}
