import Foundation

enum PeerDiscoveryError: LocalizedError {
    case timedOut
    case disconnected
    case unavailable
    case busy

    var errorDescription: String? {
        switch self {
        case .timedOut: String(localized: "peer.error.timeout")
        case .disconnected: String(localized: "peer.error.disconnected")
        case .unavailable: String(localized: "peer.error.unavailable")
        case .busy: String(localized: "peer.error.busy")
        }
    }
}

enum PeerConnectionEvent {
    case connecting
    case awaitingApproval
    case awaitingPairingCode
    case connected(TimeInterval)
    case failed(Error)
    case discoveryFailed(Error)
    case discoveryWaiting(Error)
    case discoveryReady
}

struct PeerDiscoveredDevice: Identifiable, Equatable {
    let id: String
    let reportedName: String?
    var name: String { reportedName ?? "iOS" }

    init(id: String, name: String?) {
        self.id = id
        reportedName = name
    }
}

@MainActor
protocol PeerDiscoveryTransport: AnyObject {
    var connectedDevice: PeerDiscoveredDevice? { get }
    var shouldAcceptIncoming: (() -> Bool)? { get set }
    var onDevices: (([PeerDiscoveredDevice]) -> Void)? { get set }
    var onStatus: ((String) -> Void)? { get set }
    var onConnectionEvent: ((PeerConnectionEvent) -> Void)? { get set }
    var onAuthenticated: ((PeerDeviceAuthenticatedPeer) -> Void)? { get set }
    var authorizeIncoming: PeerDeviceSession.Authorization? { get set }
    var displayPairingCode: (@MainActor (PeerDeviceAuthenticatedPeer, String) async -> Void)? { get set }
    var enterPairingCode: (@MainActor (PeerDeviceAuthenticatedPeer) async -> String?)? { get set }
    var trustedReconnectPeerID: String? { get set }
    var isTrustedReconnect: ((PeerDeviceAuthenticatedPeer) -> Bool)? { get set }
    var expectedPeerID: String? { get set }
    var onTransferFrame: (@MainActor @Sendable (PeerDeviceProtocol.Frame) async -> Void)? { get set }
    func sendTransfer(kind: PeerDeviceProtocol.Frame.Kind, requestID: UInt64, payload: Data) async throws
    func sendTransfers(_ frames: [PeerDeviceProtocol.Frame]) async throws
    func start(host: Bool) throws
    func connect(id: String)
    func disconnect()
    func stopDiscovery()
    func stop()
}

extension PeerDiscoveryTransport {
    var displayPairingCode: (@MainActor (PeerDeviceAuthenticatedPeer, String) async -> Void)? { get { nil } set {} }
    var enterPairingCode: (@MainActor (PeerDeviceAuthenticatedPeer) async -> String?)? { get { nil } set {} }
    func sendTransfers(_ frames: [PeerDeviceProtocol.Frame]) async throws {
        for frame in frames { try await sendTransfer(kind: frame.kind, requestID: frame.requestID, payload: frame.payload) }
    }
}
