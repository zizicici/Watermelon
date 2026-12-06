import Combine
import Foundation
import Network
import Security

@MainActor
final class BonjourPeerDiscovery: PeerDiscoveryTransport {
    var onDevices: (([PeerDiscoveredDevice]) -> Void)?
    var onStatus: ((String) -> Void)?
    var onConnectionEvent: ((PeerConnectionEvent) -> Void)?
    var onAuthenticated: ((PeerDeviceAuthenticatedPeer) -> Void)?
    var authorizeIncoming: PeerDeviceSession.Authorization?
    var displayPairingCode: (@MainActor (PeerDeviceAuthenticatedPeer, String) async -> Void)?
    var enterPairingCode: (@MainActor (PeerDeviceAuthenticatedPeer) async -> String?)?
    var trustedReconnectPeerID: String?
    var isTrustedReconnect: ((PeerDeviceAuthenticatedPeer) -> Bool)?
    var expectedPeerID: String?
    private(set) var connectedDevice: PeerDiscoveredDevice?
    var shouldAcceptIncoming: (() -> Bool)?
    var onTransferFrame: (@MainActor @Sendable (PeerDeviceProtocol.Frame) async -> Void)? {
        get { session.onTransferFrame }
        set { session.onTransferFrame = newValue }
    }

    func sendTransfer(kind: PeerDeviceProtocol.Frame.Kind, requestID: UInt64, payload: Data) async throws {
        try await session.sendTransfer(kind: kind, requestID: requestID, payload: payload)
    }

    func sendTransfers(_ frames: [PeerDeviceProtocol.Frame]) async throws { try await session.sendTransfers(frames) }

    private let identity: PeerDeviceIdentity
    private var name: String
    private let registrationID = UUID()
    private let targetID: String?
    private let preferences: UserDefaults
    private var registrationObservation: AnyCancellable?
    private var listener: NWListener?
    private var browser: NWBrowser?
    private var connection: NWConnection?
    private var sessionStarted = false
    private var startupTimeoutTask: Task<Void, Never>?
    private var endpoints: [String: (endpoint: NWEndpoint, name: String)] = [:]
    private lazy var session = PeerDeviceSession(preferences: preferences, onEvent: { [weak self] event in
        if case .failed = event { self?.connection = nil }
        self?.onConnectionEvent?(event)
    }, onAuthenticated: { [weak self] peer in self?.onAuthenticated?(peer) })

    init(name: String, targetID: String?, preferences: UserDefaults) throws {
        self.name = name
        self.targetID = targetID
        self.preferences = preferences
        identity = try PeerDeviceIdentityStore.loadContext().identity
    }

    func start(host: Bool) throws {
        stop()
        session.trustedReconnectPeerID = host ? nil : trustedReconnectPeerID
        session.isTrustedReconnect = host ? isTrustedReconnect : nil
        session.requiresPairingCode = true
        session.displayPairingCode = host ? displayPairingCode : nil
        session.enterPairingCode = host ? nil : enterPairingCode
        session.requiresRemoteApproval = !host
        session.authorizeIncoming = host ? (authorizeIncoming ?? { _ in false }) : nil
        if host {
            let listener = try NWListener(using: Self.parameters())
            self.listener = listener
            publishName(on: listener)
            registrationObservation = NotificationCenter.default.publisher(for: PeerDeviceDirectory.advertisementDidChange, object: preferences)
                .sink { [weak self, weak listener] _ in
                    guard let self, let listener, self.listener === listener else { return }
                    self.publishName(on: listener)
                }
            listener.serviceRegistrationUpdateHandler = { [weak self, weak listener] change in
                MainActor.assumeIsolated {
                    guard let self, let listener, self.listener === listener else { return }
                    switch change {
                    case .add(let endpoint):
                        guard case .service(let name, _, _, _) = endpoint else { return }
                        do {
                            if self.name != name { try PeerDeviceIdentityStore.saveBonjourName(name, identity: self.identity); self.name = name }
                            PeerDeviceDirectory.updateBonjourRegistration(name: name, owner: self.registrationID)
                        } catch {
                            self.stopDiscovery()
                            self.onConnectionEvent?(.discoveryFailed(error))
                        }
                    case .remove(let endpoint):
                        guard case .service(let name, _, _, _) = endpoint,
                              name == PeerDeviceDirectory.registeredBonjourName else { return }
                        PeerDeviceDirectory.updateBonjourRegistration(name: nil, owner: self.registrationID)
                    @unknown default: break
                    }
                }
            }
            listener.stateUpdateHandler = { [weak self, weak listener] state in
                MainActor.assumeIsolated {
                    guard let self, let listener, self.listener === listener else { return }
                    switch state {
                    case .ready:
                        self.onStatus?(String(localized: "peer.status.listening"))
                        self.onConnectionEvent?(.discoveryReady)
                    case .waiting(let error):
                        self.onStatus?(error.localizedDescription)
                        self.onConnectionEvent?(.discoveryWaiting(error))
                    case .failed(let error): self.stopDiscovery(); self.onConnectionEvent?(.discoveryFailed(error))
                    default: break
                    }
                }
            }
            listener.newConnectionHandler = { [weak self, weak listener] connection in
                MainActor.assumeIsolated {
                    guard let self, let listener, self.listener === listener, self.connection == nil,
                          self.shouldAcceptIncoming?() ?? true else {
                        connection.cancel()
                        return
                    }
                    self.open(connection)
                }
            }
            listener.start(queue: .main)
        } else {
            let parameters = NWParameters.tcp
            parameters.includePeerToPeer = false
            let browser = NWBrowser(for: .bonjourWithTXTRecord(type: PeerDeviceProtocol.service, domain: "local."), using: parameters)
            self.browser = browser
            browser.stateUpdateHandler = { [weak self, weak browser] state in
                MainActor.assumeIsolated {
                    guard let self, let browser, self.browser === browser else { return }
                    switch state {
                    case .ready: self.onStatus?(String(localized: "peer.status.browsing"))
                    case .waiting(let error): self.onStatus?(error.localizedDescription)
                    case .failed(let error): self.stopDiscovery(); self.onConnectionEvent?(.discoveryFailed(error))
                    default: break
                    }
                }
            }
            browser.browseResultsChangedHandler = { [weak self, weak browser] results, _ in
                MainActor.assumeIsolated {
                    guard let self, let browser, self.browser === browser else { return }
                    self.updateEndpoints(results)
                }
            }
            registrationObservation = NotificationCenter.default.publisher(for: PeerDeviceDirectory.bonjourNameDidChange)
                .sink { [weak self, weak browser] _ in
                    guard let self, let browser, self.browser === browser else { return }
                    self.updateEndpoints(browser.browseResults)
                }
            browser.start(queue: .main)
        }
    }

    private func publishName(on listener: NWListener) {
        var service = NWListener.Service(name: name, type: PeerDeviceProtocol.service)
        if PeerNodeReceivingMode.load(for: .bonjour, from: preferences) == .connectable {
            service.txtRecordObject = NWTXTRecord(["listed": "0"])
        } else if let displayName = PeerDeviceDirectory.customDisplayName(in: preferences) {
            service.txtRecordObject = NWTXTRecord(["name": displayName])
        }
        listener.service = service
    }

    private func updateEndpoints(_ results: Set<NWBrowser.Result>) {
        var devices: [PeerDiscoveredDevice] = []
        endpoints.removeAll()
        for result in results {
            guard case let .service(name, type, domain, _) = result.endpoint,
                  name != PeerDeviceDirectory.registeredBonjourName else { continue }
            let id = "\(name)|\(type)|\(domain)"
            guard targetID == nil || targetID == id, endpoints[id] == nil, devices.count < 64 else { continue }
            if targetID == nil, case .bonjour(let record) = result.metadata, record["listed"] == "0" { continue }
            let displayName: String
            if case .bonjour(let record) = result.metadata, let alias = record["name"].flatMap(PeerDeviceDirectory.validDisplayName) {
                displayName = alias
            } else { displayName = String(name.prefix(80)) }
            endpoints[id] = (result.endpoint, displayName)
            devices.append(PeerDiscoveredDevice(id: id, name: displayName))
        }
        onDevices?(devices.sorted { $0.name < $1.name })
    }

    func connect(id: String) {
        guard connection == nil, let candidate = endpoints[id] else { return }
        connectedDevice = .init(id: id, name: candidate.name)
        stopBrowsing()
        open(NWConnection(to: candidate.endpoint, using: Self.parameters()))
    }

    func disconnect() {
        startupTimeoutTask?.cancel()
        startupTimeoutTask = nil
        sessionStarted = false
        session.stop()
        connection?.cancel()
        connection = nil
        connectedDevice = nil
    }

    func stop() {
        disconnect()
        stopDiscovery()
    }

    func stopDiscovery() {
        stopBrowsing()
        let oldListener = listener
        listener = nil
        PeerDeviceDirectory.updateBonjourRegistration(name: nil, owner: registrationID)
        oldListener?.cancel()
    }

    private func stopBrowsing() {
        registrationObservation = nil
        let oldBrowser = browser
        browser = nil
        oldBrowser?.cancel()
        endpoints.removeAll()
        onDevices?([])
    }

    static func parameters() -> NWParameters {
        let tls = NWProtocolTLS.Options()
        let options = tls.securityProtocolOptions
        // TLS provides channel binding; SPAKE2 authenticates the devices before library access.
        let secret = Data("Watermelon Bonjour bootstrap v2".utf8).withUnsafeBytes { DispatchData(bytes: $0) }
        let identity = Data("watermelon-device-v2".utf8).withUnsafeBytes { DispatchData(bytes: $0) }
        sec_protocol_options_add_pre_shared_key(options, secret as __DispatchData, identity as __DispatchData)
        sec_protocol_options_append_tls_ciphersuite(options, tls_ciphersuite_t(rawValue: UInt16(TLS_ECDHE_PSK_WITH_CHACHA20_POLY1305_SHA256))!)
        sec_protocol_options_set_min_tls_protocol_version(options, .TLSv12)
        sec_protocol_options_set_max_tls_protocol_version(options, .TLSv12)
        let tcp = NWProtocolTCP.Options()
        tcp.noDelay = true
        tcp.connectionTimeout = 10
        let parameters = NWParameters(tls: tls, tcp: tcp)
        parameters.includePeerToPeer = false
        return parameters
    }

    static func usesEphemeralPSK(_ connection: NWConnection) -> Bool {
        guard let metadata = connection.metadata(definition: NWProtocolTLS.definition) as? NWProtocolTLS.Metadata else { return false }
        return sec_protocol_metadata_get_negotiated_tls_protocol_version(metadata.securityProtocolMetadata) == .TLSv12
            && sec_protocol_metadata_get_negotiated_tls_ciphersuite(metadata.securityProtocolMetadata).rawValue == UInt16(TLS_ECDHE_PSK_WITH_CHACHA20_POLY1305_SHA256)
    }

    static func channelBinding(_ connection: NWConnection) -> Data? {
        guard usesEphemeralPSK(connection),
              let metadata = connection.metadata(definition: NWProtocolTLS.definition) as? NWProtocolTLS.Metadata else { return nil }
        let label = "EXPORTER-Watermelon-Device-Identity-1"
        guard let secret = label.withCString({
            sec_protocol_metadata_create_secret(metadata.securityProtocolMetadata, label.utf8.count, $0, 32)
        }) else { return nil }
        let binding = Data(secret as DispatchData)
        return binding.count == 32 ? binding : nil
    }

    private func failConnection(_ error: Error) {
        disconnect()
        onConnectionEvent?(.failed(error))
    }

    private func open(_ connection: NWConnection) {
        self.connection = connection
        sessionStarted = false
        startupTimeoutTask?.cancel()
        startupTimeoutTask = Task { [weak self, weak connection] in
            do { try await Task.sleep(for: .seconds(10)) } catch { return }
            guard let self, let connection, self.connection === connection, !self.sessionStarted else { return }
            self.failConnection(PeerDeviceSessionError.timedOut)
        }
        onConnectionEvent?(.connecting)
        connection.stateUpdateHandler = { [weak self, weak connection] state in
            MainActor.assumeIsolated {
                guard let self, let connection, self.connection === connection else { return }
                switch state {
                case .ready:
                    guard !self.sessionStarted else { return }
                    self.startupTimeoutTask?.cancel()
                    self.startupTimeoutTask = nil
                    guard let binding = Self.channelBinding(connection) else {
                        self.failConnection(PeerDeviceSessionError.trust)
                        return
                    }
                    self.sessionStarted = true
                    self.startSession(connection, channelBinding: binding)
                case .failed(let error): self.failConnection(error)
                case .waiting(let error):
                    if case .tls = error { self.failConnection(error) }
                default: break
                }
            }
        }
        connection.start(queue: .main)
    }

    private func startSession(_ connection: NWConnection, channelBinding: Data) {
        session.start(identity: identity, expectedPeerID: expectedPeerID, channelBinding: channelBinding,
            send: { data in
            try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
                connection.send(content: data, completion: .contentProcessed { error in
                    if let error { continuation.resume(throwing: error) }
                    else { continuation.resume() }
                })
            }
        }, receive: {
            try await withCheckedThrowingContinuation { continuation in
                connection.receive(minimumIncompleteLength: 1, maximumLength: 65_556) { data, _, _, error in
                    if let error { continuation.resume(throwing: error) }
                    else if let data, !data.isEmpty { continuation.resume(returning: data) }
                    else { continuation.resume(throwing: PeerDiscoveryError.disconnected) }
                }
            }
        }, cancel: { connection.cancel() })
    }
}
