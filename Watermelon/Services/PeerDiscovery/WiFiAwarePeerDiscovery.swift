import Foundation
import Network
import WiFiAware

@available(iOS 26.0, *)
@MainActor
final class WiFiAwarePeerDiscovery: PeerDiscoveryTransport {
    static var isSupported: Bool { WACapabilities.supportedFeatures.contains(.wifiAware) }
    static var publishableService: WAPublishableService? { WAPublishableService.allServices[PeerDeviceProtocol.service] }
    static var subscribableService: WASubscribableService? { WASubscribableService.allServices[PeerDeviceProtocol.service] }

    var onDevices: (([PeerDiscoveredDevice]) -> Void)?
    var onStatus: ((String) -> Void)?
    var onConnectionEvent: ((PeerConnectionEvent) -> Void)?
    var onAuthenticated: ((PeerDeviceAuthenticatedPeer) -> Void)?
    var authorizeIncoming: PeerDeviceSession.Authorization?
    var trustedReconnectPeerID: String?
    var isTrustedReconnect: ((PeerDeviceAuthenticatedPeer) -> Bool)?
    var expectedPeerID: String?
    var connectedDevice: PeerDiscoveredDevice? { connectionContext.device }
    var shouldAcceptIncoming: (() -> Bool)?
    var onTransferFrame: (@MainActor @Sendable (PeerDeviceProtocol.Frame) async -> Void)? {
        get { session.onTransferFrame }
        set { session.onTransferFrame = newValue }
    }

    func sendTransfer(kind: PeerDeviceProtocol.Frame.Kind, requestID: UInt64, payload: Data) async throws {
        try await session.sendTransfer(kind: kind, requestID: requestID, payload: payload)
    }

    func sendTransfers(_ frames: [PeerDeviceProtocol.Frame]) async throws { try await session.sendTransfers(frames) }

    private let targetID: String?
    private let preferences: UserDefaults
    private let identity: PeerDeviceIdentity
    private var generation = UUID()
    private var discoveryTask: Task<Void, Never>?
    private var publicationTask: Task<Void, Error>?
    private var publicationGeneration = UUID()
    private var targetEndpoint: WAEndpoint?
    private let connectionContext = PeerConnectionDeviceContext()
    private var activeConnection: Bool { connectionContext.isActive }
    private lazy var session = PeerDeviceSession(preferences: preferences, onEvent: { [weak self] event in
        if case .failed(let error) = event {
            self?.connectionContext.end()
            self?.report(error, phase: "connection")
        }
        self?.onConnectionEvent?(event)
    }, onAuthenticated: { [weak self] peer in self?.onAuthenticated?(peer) })

    init(targetID: String?, preferences: UserDefaults) throws {
        self.targetID = targetID
        self.preferences = preferences
        identity = try PeerDeviceIdentityStore.loadContext().identity
    }

    func start(host: Bool) throws {
        stop()
        session.requiresRemoteApproval = !host
        session.authorizeIncoming = host ? (authorizeIncoming ?? { _ in false }) : nil
        session.trustedReconnectPeerID = host ? nil : trustedReconnectPeerID
        session.isTrustedReconnect = host ? isTrustedReconnect : nil
        guard Self.isSupported,
              let publishing = Self.publishableService,
              let subscribing = Self.subscribableService else { throw PeerDiscoveryError.unavailable }
        let token = generation
        if host {
            discoveryTask = Task { [weak self] in
                while let self, self.generation == token, !Task.isCancelled {
                    let cycle = UUID()
                    self.publicationGeneration = cycle
                    let publication = Task { [weak self] in
                        let listener = try NetworkListener(
                            for: .wifiAware(.connecting(to: publishing, from: .allPairedDevices), active: .seconds(3600)),
                            using: .parameters { TCP().noDelay(true).connectionTimeout(10) }
                                .wifiAware { $0.performanceMode = .bulk }
                        )
                        listener.onStateUpdate { [weak self] _, state in
                            guard let self, self.generation == token, self.publicationGeneration == cycle else { return }
                            switch state {
                            case .ready:
                                self.onStatus?(String(localized: "peer.status.listening"))
                                self.onConnectionEvent?(.discoveryReady)
                            case .waiting(let error):
                                self.report(error, phase: "listener.waiting")
                                self.onConnectionEvent?(.discoveryWaiting(error))
                            case .failed(let error):
                                if Self.isPublisherTimeout(error) { self.report(error, phase: "listener.failed") }
                                else { self.discoveryFailed(error, phase: "listener.failed", token: token) }
                            default: break
                            }
                        }
                        try await listener.run { [weak self] connection in
                            guard let self, self.generation == token, self.publicationGeneration == cycle,
                                  !Task.isCancelled, !self.activeConnection,
                                  self.shouldAcceptIncoming?() ?? true else { return }
                            // Publishing may expire while the independently retained connection is still active.
                            self.open(connection)
                        }
                    }
                    self.publicationTask = publication
                    do {
                        try await publication.value
                    } catch {
                        guard self.generation == token, !Task.isCancelled else { return }
                        if !publication.isCancelled {
                            guard Self.isPublisherTimeout(error) else {
                                self.discoveryFailed(error, phase: "listener.run", token: token)
                                return
                            }
                            self.report(error, phase: "listener.run")
                        }
                    }
                    guard self.generation == token, !Task.isCancelled else { return }
                    self.publicationTask = nil
                    self.onStatus?("listener.restarting")
                    try? await Task.sleep(for: .milliseconds(250))
                }
            }
        } else {
            guard let targetID else { throw PeerDiscoveryError.unavailable }
            let browser = NetworkBrowser(for: .wifiAware(.connecting(to: .allPairedDevices, from: subscribing)))
            browser.onStateUpdate { [weak self] _, state in
                guard let self, self.generation == token else { return }
                switch state {
                case .ready: self.onStatus?(String(localized: "peer.status.browsing"))
                case .waiting(let error): self.report(error, phase: "browser.waiting")
                case .failed(let error): self.report(error, phase: "browser.failed")
                default: break
                }
            }
            discoveryTask = Task { [weak self] in
                do {
                    try await browser.run { [weak self] (results: [WAEndpoint]) async throws -> Void in
                        guard let self, self.generation == token else { return }
                        let endpoint = Self.findEndpoint(results, targetID: targetID) { String($0.device.id) }
                        self.targetEndpoint = endpoint
                        self.onDevices?(endpoint.map { [Self.device(at: $0)] } ?? [])
                    }
                } catch {
                    self?.discoveryFailed(error, phase: "browser.run", token: token)
                }
            }
        }
    }

    static func findEndpoint<Endpoint>(_ results: [Endpoint], targetID: String,
                                       id: (Endpoint) -> String) -> Endpoint? {
        results.first { id($0) == targetID }
    }

    static func device(at endpoint: WAEndpoint) -> PeerDiscoveredDevice {
        device(endpoint.device)
    }

    static func device(_ pairedDevice: WAPairedDevice) -> PeerDiscoveredDevice {
        let name = pairedDevice.name.map { String($0.prefix(80)) }.flatMap(PeerDeviceDirectory.validDisplayName)
        return .init(id: String(pairedDevice.id), name: name)
    }

    func connect(id: String) {
        guard !activeConnection, id == targetID, let endpoint = targetEndpoint else { return }
        let device = Self.device(at: endpoint)
        generation = UUID()
        discoveryTask?.cancel()
        discoveryTask = nil
        targetEndpoint = nil
        onDevices?([])
        let connection = NetworkConnection(to: endpoint, using: .parameters {
            TCP().noDelay(true).connectionTimeout(10)
        }.wifiAware { $0.performanceMode = .bulk })
        open(connection, selectedDevice: device)
    }

    func disconnect() {
        session.stop()
        connectionContext.end()
    }

    func stop() {
        generation = UUID()
        disconnect()
        stopDiscovery()
    }

    func stopDiscovery() {
        publicationGeneration = UUID()
        discoveryTask?.cancel()
        publicationTask?.cancel()
        discoveryTask = nil
        publicationTask = nil
        targetEndpoint = nil
        onDevices?([])
    }

    private func discoveryFailed(_ error: Error, phase: String, token: UUID) {
        guard generation == token, !Task.isCancelled else { return }
        report(error, phase: phase)
        stopDiscovery()
        onConnectionEvent?(.discoveryFailed(error))
    }

    private static func isPublisherTimeout(_ error: Error) -> Bool {
        if case .publisherTimeout? = (error as? NWError)?.wifiAware ?? (error as? WAError) { return true }
        return false
    }

    private func report(_ error: Error, phase: String) {
        var details = "\(phase) cancelled=\(Task.isCancelled)"
        if let awareError = (error as? NWError)?.wifiAware ?? (error as? WAError) {
            let encoder = JSONEncoder()
            encoder.outputFormatting = .sortedKeys
            if let data = try? encoder.encode(awareError), let json = String(data: data, encoding: .utf8) {
                details += " WAError=\(json)"
            } else {
                details += " WAError=\(String(reflecting: awareError))"
            }
        }
        onStatus?("\(details) \(String(reflecting: error))")
    }

    private func open(_ connection: NetworkConnection<TCP>, selectedDevice: PeerDiscoveredDevice? = nil) {
        let device: PeerDiscoveredDevice?
        if #available(iOS 26.4, *), let endpoint = connection.remoteEndpoint?.wifiAware {
            device = Self.device(at: endpoint)
        } else { device = selectedDevice }
        let token = connectionContext.begin(device: device)
        onConnectionEvent?(.connecting)
        session.start(identity: identity, expectedPeerID: expectedPeerID, send: { data in
            try await connection.send(data)
        }, receive: { [weak self] in
            let (data, _) = try await connection.receive(atLeast: 1, atMost: 65_556)
            guard !data.isEmpty else { throw PeerDiscoveryError.disconnected }
            guard let self else { throw CancellationError() }
            try await self.connectionContext.resolve(for: token) {
                guard let path = connection.currentPath, let aware = try await path.wifiAware else { return nil }
                return Self.device(at: aware.endpoint)
            }
            return data
        }, cancel: {})
    }
}
