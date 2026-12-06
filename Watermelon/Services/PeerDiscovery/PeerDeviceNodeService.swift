import Combine
import DeviceDiscoveryUI
import Foundation
import Network
import UIKit
import WiFiAware

@MainActor
final class PeerDeviceNodeService: ObservableObject {
    struct AuthorizationRequest: Identifiable {
        let id = UUID()
        let deviceName: String
    }
    struct PairingCodeRequest: Identifiable {
        let id = UUID()
        let deviceName: String
        let code: String?
    }
    var onPairingCodeRequest: ((PairingCodeRequest?) -> Void)?
    private var pendingPairingCode: (id: UUID, isHost: Bool, continuation: CheckedContinuation<String?, Never>)?
    private let preferences: UserDefaults
    @Published private(set) var receivingModes: [IOSDeviceConnectionMethod: PeerNodeReceivingMode]
    var onAuthorizationRequest: ((AuthorizationRequest?) -> Void)?
    private var pendingAuthorization: (id: UUID, method: IOSDeviceConnectionMethod, continuation: CheckedContinuation<Bool, Never>)?
    let directory: PeerDeviceDirectory
    let profiles: PeerDeviceProfileStore
    @Published private(set) var bonjourName = "Watermelon"
    @Published private(set) var receivingErrors: [IOSDeviceConnectionMethod: String] = [:]
    @Published private(set) var servingConnection: HomePeerConnection?
    var onStartServing: ((HomePeerConnection) -> Void)?
    var onEndServing: ((HomePeerConnection) -> Void)?
    var outgoingStatus: String? { outgoing?.status }
    var onOutgoingStatusChanged: (() -> Void)?
    var onProfilesChanged: (() -> Void)?
    var onAdoptConnection: ((HomePeerConnection, ServerProfileRecord?) -> Void)?
    var canAcceptIncoming: () -> Bool = { false }
    var isSettingUp: Bool { setupCount > 0 }
    var canPickNearbyDevice: Bool {
        guard #available(iOS 26.0, *) else { return false }
        return directory.supportsNearby && WiFiAwarePeerDiscovery.subscribableService != nil
    }
    var supportsNearbyReceiving: Bool {
        guard #available(iOS 26.0, *) else { return false }
        return directory.supportsNearby && WiFiAwarePeerDiscovery.publishableService != nil
    }
    var canShowNearbyPairing: Bool {
        guard #available(iOS 26.0, *) else { return false }
        return nearbyPairingListener != nil
    }
    @available(iOS 26.0, *)
    private var nearbyPairingListener: WAPublisherListener? {
        guard active, !isPresentingNearbyPairing, occupiedHost != .nearby,
              servingConnection?.model.mode != .nearby,
              receivingMode(for: .nearby) == .connectable, directory.supportsNearby,
              let service = WiFiAwarePeerDiscovery.publishableService else { return nil }
        if let homeConnection, !homeConnection.isClosed,
           homeConnection.model.mode == .nearby, homeConnection.model.role == .host { return nil }
        let listener = WAPublisherListener.wifiAware(.connecting(to: service, from: .userSpecifiedDevices))
        return DDDevicePairingViewController.isSupported(listener) ? listener : nil
    }
    weak var homeConnection: HomePeerConnection? {
        didSet {
            guard let connection = homeConnection else { return }
            connection.onClose = { [weak self, weak model = connection.model] in
                guard let model else { return }
                self?.settle([model])
            }
        }
    }
    private let dependencies: DependencyContainer
    private let fetchAssets: PeerPhotoLibraryBridge.FetchAssets
    typealias ModelFactory = (IOSDeviceConnectionMethod, PeerDiscoveryModel.Role, PeerDiscoveredDevice?, String?) throws -> PeerDiscoveryModel
    private let modelFactory: ModelFactory?
    private var observations = Set<AnyCancellable>()
    private var observationTask: Task<Void, Never>?
    private var hosts: [IOSDeviceConnectionMethod: PeerDiscoveryModel] = [:]
    private var active = false
    private var isPresentingNearbyPairing = false
    private var setupCount = 0
    private var outgoing: PeerDiscoveryModel?
    private var outgoingTarget: IOSDeviceConnectionParams?
    private var incomingForOutgoing: HomePeerConnection?
    private var occupiedHost: IOSDeviceConnectionMethod?
    private var incomingTask: Task<Void, Never>?
    private var pendingIncoming: HomePeerConnection?
    private var generation = UUID()
    private var hostObservations: [IOSDeviceConnectionMethod: AnyCancellable] = [:]
    private struct HostRetry {
        let id: UUID
        let task: Task<Void, Never>
    }
    private var hostRetries: [IOSDeviceConnectionMethod: HostRetry] = [:]
    private var hostRetryAttempts: [IOSDeviceConnectionMethod: Int] = [:]
    private var settlementTask: Task<Void, Never>?
    private var settlementGeneration = UUID()
    private var localPeerID: String?

    init(dependencies: DependencyContainer, fetchAssets: @escaping PeerPhotoLibraryBridge.FetchAssets,
         directory: PeerDeviceDirectory? = nil, preferences: UserDefaults = PeerNodeReceivingMode.userDefaults,
         modelFactory: ModelFactory? = nil) {
        self.preferences = preferences
        receivingModes = PeerNodeReceivingMode.load(from: preferences)
        self.dependencies = dependencies
        self.fetchAssets = fetchAssets
        self.directory = directory ?? PeerDeviceDirectory()
        self.modelFactory = modelFactory
        profiles = dependencies.peerDeviceProfileStore
        initializePairingIdentityIfNeeded()
        NotificationCenter.default.publisher(for: UIApplication.didEnterBackgroundNotification)
            .sink { [weak self] _ in self?.deactivate() }.store(in: &observations)
        NotificationCenter.default.publisher(for: PeerDeviceDirectory.bonjourNameDidChange)
            .sink { [weak self] _ in
                guard let self else { return }
                self.bonjourName = PeerDeviceDirectory.customDisplayName(in: self.preferences) ?? PeerDeviceDirectory.localBonjourName()
            }.store(in: &observations)
        self.directory.$pairedDevices.dropFirst().receive(on: RunLoop.main).sink { [weak self] _ in
            self?.refreshAdvertising()
        }.store(in: &observations)
    }

    private func initializePairingIdentityIfNeeded() {
        guard localPeerID == nil else { return }
        do {
            let context = try PeerDeviceIdentityStore.loadContext()
            localPeerID = context.identity.id
            bonjourName = PeerDeviceDirectory.customDisplayName(in: preferences) ?? PeerDeviceDirectory.registeredBonjourName ?? context.bonjourName
            setReceivingError(nil, for: .bonjour)
        } catch {
            setReceivingError(error, for: .bonjour)
        }
    }

    isolated deinit {
        observationTask?.cancel()
        incomingTask?.cancel()
        for retry in hostRetries.values { retry.task.cancel() }
        let advertised = Array(hosts.values)
        let outgoing = outgoing
        let pending = pendingIncoming
        let serving = servingConnection
        let incoming = incomingForOutgoing
        let settlement = settlementTask
        Task { @MainActor in
            let models = advertised + [outgoing, pending?.model, incoming?.model, serving?.model].compactMap { $0 }
            for model in models { model.stop() }
            await settlement?.value
            for model in models { await model.awaitDrain() }
        }
    }

    func setActive(_ active: Bool) {
        if !active, UIApplication.shared.applicationState == .inactive { return }
        if active {
            guard UIApplication.shared.applicationState != .background else { return }
            if !self.active { initializePairingIdentityIfNeeded() }
            self.active = true
            if observationTask == nil { observationTask = Task { [directory] in await directory.observePairedDevices() } }
            refreshAdvertising()
        } else { deactivate() }
    }

    private func deactivate() {
        active = false
        disconnectServingDevice()
        cancelAuthorization()
        cancelPairingCode()
        generation = UUID()
        observationTask?.cancel()
        observationTask = nil
        incomingTask?.cancel()
        incomingTask = nil
        let models = [outgoing, pendingIncoming?.model, incomingForOutgoing?.model].compactMap { $0 }
        for model in models { model.stop() }
        pendingIncoming = nil
        incomingForOutgoing = nil
        settle(models)
        stopAdvertising()
    }

    func setBonjourDisplayName(_ raw: String) throws {
        guard let name = PeerDeviceDirectory.validDisplayName(raw) else { throw RemoteStorageClientError.invalidConfiguration }
        guard name != bonjourName else { return }
        preferences.set(name, forKey: PeerDeviceDirectory.displayNameKey)
        bonjourName = name
        NotificationCenter.default.post(name: PeerDeviceDirectory.advertisementDidChange, object: preferences)
    }

    func receivingMode(for method: IOSDeviceConnectionMethod) -> PeerNodeReceivingMode {
        receivingModes[method] ?? .disabled
    }

    func setReceivingMode(_ mode: PeerNodeReceivingMode, for method: IOSDeviceConnectionMethod) {
        let previous = receivingMode(for: method)
        guard mode != previous, PeerNodeReceivingMode.options(for: method).contains(mode) else { return }
        receivingModes[method] = mode == .disabled ? nil : mode
        mode.save(for: method, in: preferences)
        if method == .bonjour, previous == .discoverable, mode == .connectable {
            if pendingAuthorization?.method == .bonjour { cancelAuthorization() }
            if pendingPairingCode?.isHost == true { cancelPairingCode() }
        }
        if method == .bonjour, previous != .disabled, mode != .disabled {
            NotificationCenter.default.post(name: PeerDeviceDirectory.advertisementDidChange, object: preferences)
        }
        if mode != .disabled {
            initializePairingIdentityIfNeeded()
            if active, let home = homeConnection, !home.isClosed, home.model.mode == method,
               home.model.role == .host, !home.model.running {
                home.model.start()
            }
        } else {
            if pendingAuthorization?.method == method { cancelAuthorization() }
            if method == .bonjour, pendingPairingCode?.isHost == true { cancelPairingCode() }
            if pendingIncoming?.model.mode == method {
                incomingTask?.cancel()
                pendingIncoming?.close()
            }
            if incomingForOutgoing?.model.mode == method { incomingForOutgoing?.close() }
            if homeConnection?.model.mode == method { homeConnection?.model.stopHostDiscovery() }
            if servingConnection?.model.mode == method { servingConnection?.model.stopHostDiscovery() }
        }
        refreshAdvertising()
    }

    private func requestAuthorization(for peer: PeerDeviceAuthenticatedPeer, model: PeerDiscoveryModel) async -> Bool {
        guard active, receivingMode(for: model.mode) != .disabled,
              model.mode != .bonjour || receivingMode(for: .bonjour) == .discoverable,
              !Task.isCancelled, pendingAuthorization == nil, pendingPairingCode == nil,
              hosts[model.mode] === model || (homeConnection?.model === model && homeConnection?.id == peer.id),
              let present = onAuthorizationRequest else { return false }
        let request = AuthorizationRequest(deviceName: incomingDisplayName(for: peer, method: model.mode,
            device: model.device(for: peer)))
        return await withTaskCancellationHandler {
            await withCheckedContinuation { continuation in
                pendingAuthorization = (request.id, model.mode, continuation)
                present(request)
            }
        } onCancel: {
            Task { @MainActor [weak self] in self?.resolveAuthorization(request.id, allowed: false) }
        }
    }

    private func incomingDisplayName(for peer: PeerDeviceAuthenticatedPeer, method: IOSDeviceConnectionMethod,
                                     device: PeerDiscoveredDevice?) -> String {
        guard method == .nearby, let device else { return peer.displayName }
        return peer.bonjourDisplayName
            ?? directory.pairedDevices.first(where: { $0.id == device.id })?.reportedName
            ?? device.reportedName
            ?? peer.bonjourName
    }

    func resolveAuthorization(_ id: UUID, allowed: Bool) {
        guard let pending = pendingAuthorization, pending.id == id else { return }
        pendingAuthorization = nil
        onAuthorizationRequest?(nil)
        pending.continuation.resume(returning: allowed && active && receivingMode(for: pending.method) != .disabled)
    }

    private func cancelAuthorization() {
        if let pendingAuthorization { resolveAuthorization(pendingAuthorization.id, allowed: false) }
    }

    func beginSetup() {
        if setupCount == 0 { initializePairingIdentityIfNeeded() }
        setupCount += 1
        refreshAdvertising()
    }
    func endSetup() { setupCount = max(0, setupCount - 1); refreshAdvertising() }

    @available(iOS 26.0, *)
    func withNearbyPairing(_ present: (WAPublisherListener) async -> Void) async {
        guard let listener = nearbyPairingListener else { return }
        // The system pairing screen publishes the same Wi-Fi Aware service.
        isPresentingNearbyPairing = true
        refreshAdvertising()
        defer {
            isPresentingNearbyPairing = false
            refreshAdvertising()
        }
        await present(listener)
    }

    func refreshAdvertising() {
        guard active else { return }
        var desired = Set<IOSDeviceConnectionMethod>()
        if servingConnection == nil {
            if receivingMode(for: .bonjour) != .disabled, localPeerID != nil { desired.insert(.bonjour) }
            if !isPresentingNearbyPairing, receivingMode(for: .nearby) != .disabled,
               directory.supportsNearby, !directory.pairedDevices.isEmpty {
                desired.insert(.nearby)
            }
        }
        if let connection = homeConnection, !connection.isClosed, connection.model.role == .host {
            desired.remove(connection.model.mode)
        }
        for method in Array(receivingErrors.keys) where !desired.contains(method) {
            if method == .bonjour, localPeerID == nil { continue }
            setReceivingError(nil, for: method)
        }
        for method in Array(hosts.keys) where !desired.contains(method) {
            hosts.removeValue(forKey: method)?.stop()
            hostObservations[method] = nil
            if occupiedHost == method { occupiedHost = nil }
        }
        for method in Array(hostRetryAttempts.keys) where !desired.contains(method) { cancelHostRetry(method) }
        guard settlementTask == nil else { return }
        for method in desired { startHost(method) }
    }

    private func accepts(_ peer: PeerDeviceAuthenticatedPeer, device: PeerDiscoveredDevice, method: IOSDeviceConnectionMethod) -> Bool {
        let mode = receivingMode(for: method)
        guard mode != .disabled else { return false }
        do {
            let consent = try profiles.incomingAuthorization(method: method, locator: device.id)
            if method == .bonjour, mode == .connectable, consent == nil { return false }
            if let consent, consent.peerID != peer.id { return false }
        } catch { return false }
        guard let saved = try? profiles.profiles() else { return false }
        return PeerDeviceNodeTrustPolicy.isEligible(method: method, locator: device.id, verifiedPeerID: peer.id,
            saved: saved, pairedLocators: Set(directory.pairedDevices.map(\.id)))
    }

    private func canServeIncoming(_ peer: PeerDeviceAuthenticatedPeer) -> Bool {
        if let homeConnection, homeConnection.isConnected, homeConnection.id == peer.id { return false }
        return canAcceptIncoming()
    }

    private func settle(_ models: [PeerDiscoveryModel]) {
        guard !models.isEmpty else { return }
        let previous = settlementTask
        let token = UUID()
        settlementGeneration = token
        settlementTask = Task { [weak self] in
            await previous?.value
            for model in models { await model.awaitDrain() }
            guard let self, self.settlementGeneration == token else { return }
            self.settlementTask = nil
            self.refreshAdvertising()
        }
    }

    private func startHost(_ method: IOSDeviceConnectionMethod) {
        guard active, method != .nearby || !isPresentingNearbyPairing,
              receivingMode(for: method) != .disabled, hosts[method] == nil, hostRetries[method] == nil else { return }
        do {
            let model = try makeModel(method: method, role: .host)
            let startedAt = ContinuousClock.now
            model.isHostEnabled = { [weak self] in self?.receivingModes[method] != nil }
            if method == .nearby { model.waitForIncomingPairing = { [directory] in await directory.waitForPairing(of: $0) } }
            model.authorizeIncoming = { [weak self, weak model] peer in
                guard let self, let model else { return false }
                return await self.requestAuthorization(for: peer, model: model)
            }
            model.shouldAcceptIncoming = { [weak self, weak model] in
                guard let self, let model, self.hosts[method] === model, self.active, self.occupiedHost == nil, self.settlementTask == nil,
                      self.pendingIncoming == nil, self.servingConnection == nil, self.incomingForOutgoing == nil,
                      self.outgoingTarget != nil || self.canAcceptIncoming() else { return false }
                self.occupiedHost = method
                return true
            }
            model.acceptPeer = { [weak self, weak model] peer, device in
                guard let self, let model, let device, self.hosts[method] === model,
                      self.receivingMode(for: method) != .disabled, self.active else { return false }
                if let target = self.outgoingTarget {
                    guard target.method == method, target.locator == device.id,
                          target.peerID.map({ $0 == peer.id }) ?? true,
                          let localID = self.localPeerID, localID > peer.id else { return false }
                } else if !self.canServeIncoming(peer) { return false }
                return self.accepts(peer, device: device, method: method)
            }
            model.onConnected = { [weak self, weak model] peer in
                guard let self, let model, self.hosts[method] === model else { return }
                self.receive(model, peer: peer)
            }
            model.onDiscoveryErrorChanged = { [weak self, weak model] error in
                guard let self, let model, self.active,
                      self.hosts[method] === model else { return }
                self.setReceivingError(error, for: method)
            }
            hostObservations[method] = model.$connecting.combineLatest(model.$connected).dropFirst().sink { [weak self, weak model] _ in
                Task { @MainActor [weak self, weak model] in
                    guard let self, let model, self.hosts[method] === model else { return }
                    if model.connected { self.hostRetryAttempts[method] = nil; return }
                    guard !model.connecting else { return }
                    if self.occupiedHost == method { self.occupiedHost = nil }
                    if !model.running {
                        self.hosts[method] = nil
                        self.hostObservations[method] = nil
                        if let error = model.failure, (error as? PeerDeviceSessionError) != .trust {
                            if startedAt.duration(to: .now) >= .seconds(30) { self.hostRetryAttempts[method] = nil }
                            self.scheduleHostRetry(method, error: error)
                        }
                        self.settle([model])
                    }
                }
            }
            hosts[method] = model
            model.start()
        } catch { scheduleHostRetry(method, error: error) }
    }

    private func scheduleHostRetry(_ method: IOSDeviceConnectionMethod, error: Error) {
        guard active, hostRetries[method] == nil else { return }
        setReceivingError(error, for: method)
        let attempt = min(hostRetryAttempts[method, default: 0], 5)
        hostRetryAttempts[method] = attempt + 1
        let delay = Duration.seconds(min(1 << attempt, 30))
        let id = UUID(), token = generation
        let task = Task { [weak self] in
            do { try await Task.sleep(for: delay) } catch { return }
            guard let self, !Task.isCancelled, self.active, self.generation == token,
                  self.hostRetries[method]?.id == id else { return }
            self.hostRetries[method] = nil
            self.refreshAdvertising()
        }
        hostRetries[method] = HostRetry(id: id, task: task)
    }

    private func cancelHostRetry(_ method: IOSDeviceConnectionMethod) {
        hostRetries.removeValue(forKey: method)?.task.cancel()
        hostRetryAttempts[method] = nil
    }

    private func setReceivingError(_ error: Error?, for method: IOSDeviceConnectionMethod) {
        let message = error?.localizedDescription
        guard receivingErrors[method] != message else { return }
        receivingErrors[method] = message
    }

    private func receive(_ model: PeerDiscoveryModel, peer: PeerDeviceAuthenticatedPeer) {
        setReceivingError(nil, for: model.mode)
        guard active, pendingIncoming == nil, let device = model.connectedDevice,
              accepts(peer, device: device, method: model.mode) else {
            if hosts[model.mode] === model {
                hosts[model.mode] = nil
                hostObservations[model.mode] = nil
            }
            model.stop()
            occupiedHost = nil
            settle([model])
            return
        }
        let matchesOutgoing = outgoingTarget.map {
            $0.method == model.mode && $0.locator == device.id && ($0.peerID == nil || $0.peerID == peer.id)
        } ?? false
        let name = incomingDisplayName(for: peer, method: model.mode, device: device)
        let connection = HomePeerConnection(model: model, peer: peer, name: name,
                                            servingOnly: !matchesOutgoing)
        hosts[model.mode] = nil
        hostObservations[model.mode] = nil
        occupiedHost = nil
        if matchesOutgoing {
            outgoing?.stop()
            incomingForOutgoing = connection
            return
        }
        guard canServeIncoming(peer) else { connection.close(); settle([model]); return }
        let token = generation
        pendingIncoming = connection
        incomingTask = Task { [weak self] in
            guard let self else { connection.close(); return }
            defer {
                if self.pendingIncoming === connection { self.pendingIncoming = nil; self.incomingTask = nil }
                self.refreshAdvertising()
            }
            guard self.active, self.receivingMode(for: model.mode) != .disabled, self.generation == token, !Task.isCancelled,
                  self.pendingIncoming === connection, connection.isConnected,
                  self.canServeIncoming(peer),
                  self.accepts(peer, device: device, method: model.mode) else {
                connection.close()
                self.settle([model])
                return
            }
            while let settlement = self.settlementTask { await settlement.value }
            guard self.active, self.receivingMode(for: model.mode) != .disabled, self.generation == token, !Task.isCancelled,
                  self.pendingIncoming === connection, connection.isConnected,
                  self.canServeIncoming(peer),
                  self.accepts(peer, device: device, method: model.mode) else {
                connection.close()
                self.settle([model])
                return
            }
            do {
                guard let startServing = self.onStartServing else { throw PeerDiscoveryError.unavailable }
                let requiresGrant = model.mode == .bonjour && self.receivingMode(for: .bonjour) == .connectable
                try self.profiles.authorizeIncoming(name: name, method: model.mode, locator: device.id,
                    peerID: peer.id, reusingAuthorization: requiresGrant || peer.reusedIncomingAuthorization)
                model.stopHostDiscovery()
                self.servingConnection = connection
                connection.onStateChanged = { [weak self, weak connection] in
                    guard let self, let connection, self.servingConnection === connection, !connection.isConnected else { return }
                    self.disconnectServingDevice()
                }
                startServing(connection)
            } catch {
                connection.close()
                self.settle([model])
            }
        }
    }

    func disconnectServingDevice() {
        guard let connection = servingConnection else { return }
        connection.close()
        settle([connection.model])
        servingConnection = nil
        onEndServing?(connection)
    }

    func connect(profile: ServerProfileRecord, automatically: Bool = false) async throws -> HomePeerConnection {
        guard let params = profile.iosDeviceParams, profile.id != nil else { throw PeerDiscoveryError.unavailable }
        let result = try await connect(to: .init(id: params.locator, name: profile.name), params: params,
            automatically: automatically, persist: { try self.profiles.recordAuthenticated(expectedProfile: profile, verifiedPeerID: $0.id) })
        return result.connection
    }

    func savePairedNearbyDevice(_ device: PeerDiscoveredDevice) throws -> ServerProfileRecord {
        let profile = try profiles.save(name: device.name, method: .nearby, locator: device.id)
        onProfilesChanged?()
        return profile
    }

    func unaddedNearbyDevices(among saved: [ServerProfileRecord]) -> [PeerDiscoveredDevice] {
        let savedIDs = Set(saved.compactMap(\.iosDeviceParams).filter { $0.method == .nearby }.map(\.locator))
        return directory.pairedDevices.filter { !savedIDs.contains($0.id) }
            .sorted { $0.name.localizedStandardCompare($1.name) == .orderedAscending }
    }

    func addBonjourDevice(_ device: PeerDiscoveredDevice,
                          progress: @escaping (String) -> Void) async throws -> ServerProfileRecord {
        guard active, isSettingUp, canAcceptIncoming(), let adopt = onAdoptConnection,
              outgoing == nil, pendingIncoming == nil else { throw PeerDiscoveryError.busy }
        let saved = try profiles.profiles().first { $0.iosDeviceParams?.method == .bonjour && $0.iosDeviceParams?.locator == device.id }
        let params = saved?.iosDeviceParams ?? IOSDeviceConnectionParams(method: .bonjour, locator: device.id)
        func save(peer: PeerDeviceAuthenticatedPeer) throws -> ServerProfileRecord {
            try Task.checkCancellation()
            guard active, isSettingUp, canAcceptIncoming() else { throw PeerDiscoveryError.busy }
            return try profiles.save(name: device.name, method: .bonjour, locator: device.id, verifiedPeerID: peer.id, editingProfileID: saved?.id)
        }
        guard let profile = try await dependencies.appRuntimeFlags.withAsyncProfileMutationLease(profileID: saved?.id, {
            if let saved, let current = homeConnection, current.isConnected, current.profile?.id == saved.id,
               params.peerID == current.id, let peer = current.model.peer {
                let profile = try save(peer: peer)
                current.profile = profile
                onProfilesChanged?()
                return profile
            }
            let result = try await connect(to: device, params: params, progress: progress, persist: save, adopt: adopt)
            return result.profile
        }) else { throw PeerDiscoveryError.busy }
        return profile
    }

    private func connect(to device: PeerDiscoveredDevice, params: IOSDeviceConnectionParams, automatically: Bool = false,
                         progress: ((String) -> Void)? = nil, persist: (PeerDeviceAuthenticatedPeer) throws -> ServerProfileRecord,
                         adopt: ((HomePeerConnection, ServerProfileRecord?) -> Void)? = nil) async throws
        -> (connection: HomePeerConnection, profile: ServerProfileRecord) {
        if params.method == .nearby, active, servingConnection == nil {
            guard directory.supportsNearby else { throw PeerDiscoveryError.unavailable }
            let token = generation
            await directory.waitForPairing(of: params.locator)
            try Task.checkCancellation()
            guard active, generation == token else { throw PeerDiscoveryError.disconnected }
        }
        while active, outgoing != nil || outgoingTarget != nil || settlementTask != nil {
            try Task.checkCancellation()
            try await Task.sleep(for: .milliseconds(50))
        }
        try Task.checkCancellation()
        guard active, servingConnection == nil, settlementTask == nil, outgoing == nil, outgoingTarget == nil else {
            throw PeerDiscoveryError.busy
        }
        try params.validate()
        if params.method == .nearby {
            guard directory.supportsNearby,
                  directory.pairedDevices.contains(where: { $0.id == params.locator }) else { throw PeerDiscoveryError.unavailable }
        }
        let model = try makeModel(method: params.method, role: .browser,
            target: device, expectedID: params.peerID)
        outgoing = model
        let statusObserver = model.$status.removeDuplicates().receive(on: RunLoop.main).sink { [weak self] status in
            progress?(status)
            self?.onOutgoingStatusChanged?()
        }
        defer { statusObserver.cancel() }
        outgoingTarget = params
        incomingForOutgoing = nil
        var handedOff = false
        defer {
            if !handedOff { model.stop(); incomingForOutgoing?.close() }
            outgoing = nil
            outgoingTarget = nil
            incomingForOutgoing = nil
            refreshAdvertising()
        }
        let token = generation
        var failureSince: Date?
        var retried = false
        do {
            if automatically, params.method == .nearby, receivingMode(for: .nearby) != .disabled, let peerID = params.peerID, let localPeerID,
               localPeerID > peerID {
                try await waitForIncoming(until: Date().addingTimeInterval(2.5), method: params.method, token: token)
            }
            if incomingForOutgoing == nil { model.start() }
            var deadline = Date().addingTimeInterval(45)
            var allowedTimeForApproval = false
            var allowedTimeForPairingCode = false
            while Date() < deadline {
                if !allowedTimeForApproval, model.awaitingApproval || hosts[params.method]?.awaitingApproval == true {
                    allowedTimeForApproval = true
                    deadline = max(deadline, Date().addingTimeInterval(PeerDeviceSession.approvalTimeout + 3))
                }
                if !allowedTimeForPairingCode, model.awaitingPairingCode || hosts[params.method]?.awaitingPairingCode == true {
                    allowedTimeForPairingCode = true
                    deadline = max(deadline, Date().addingTimeInterval(PeerDeviceSession.pairingTimeout + 3))
                }
                guard active, generation == token else { throw PeerDiscoveryError.disconnected }
                try Task.checkCancellation()
                let connection: HomePeerConnection?
                if let incomingForOutgoing {
                    guard incomingForOutgoing.isConnected else { throw PeerDiscoveryError.disconnected }
                    connection = incomingForOutgoing
                } else if model.connected, let peer = model.peer { connection = HomePeerConnection(model: model, peer: peer, name: device.name) }
                else { connection = nil }
                if let connection {
                    do {
                        guard let peer = connection.model.peer else { throw PeerDiscoveryError.disconnected }
                        if connection === incomingForOutgoing {
                            try profiles.authorizeIncoming(name: connection.name, method: params.method,
                                locator: device.id, peerID: connection.id, reusingAuthorization: peer.reusedIncomingAuthorization)
                        }
                        let live = try persist(peer)
                        connection.profile = live
                        handedOff = true
                        homeConnection = connection
                        adopt?(connection, live)
                        onProfilesChanged?()
                        return (connection, live)
                    } catch { connection.close(); throw error }
                }
                if let error = model.failure, incomingForOutgoing == nil {
                    if failureSince == nil { failureSince = Date() }
                    if Date().timeIntervalSince(failureSince!) >= 1 {
                        guard params.method == .nearby, !retried, PeerDeviceConnectionRetryPolicy.shouldRetry(error) else { throw error }
                        retried = true
                        failureSince = nil
                        model.stop()
                        await model.awaitDrain()
                        try Task.checkCancellation()
                        guard active, generation == token else { throw PeerDiscoveryError.disconnected }
                        if incomingForOutgoing != nil { continue }
                        if occupiedHost == nil, let host = hosts.removeValue(forKey: params.method) {
                            hostObservations[params.method] = nil
                            host.stop()
                            await host.awaitDrain()
                            try Task.checkCancellation()
                            guard active, generation == token else { throw PeerDiscoveryError.disconnected }
                            startHost(params.method)
                        }
                        let delay = localPeerID.map { local in params.peerID.map { local > $0 } ?? false } == true ? 2.5 : 0.5
                        try await waitForIncoming(until: Date().addingTimeInterval(delay), method: params.method, token: token)
                        if incomingForOutgoing == nil { model.start() }
                    }
                }
                try await Task.sleep(for: .milliseconds(50))
            }
            throw PeerDiscoveryError.timedOut
        } catch {
            model.stop()
            let incoming = incomingForOutgoing
            incoming?.close()
            await model.awaitDrain()
            await incoming?.model.awaitDrain()
            await settlementTask?.value
            throw error
        }
    }

    private func waitForIncoming(until deadline: Date, method: IOSDeviceConnectionMethod, token: UUID) async throws {
        let handshakeDeadline = deadline.addingTimeInterval(10)
        while incomingForOutgoing == nil,
              Date() < deadline || (occupiedHost == method && (Date() < handshakeDeadline || hosts[method]?.awaitingApproval == true)) {
            try Task.checkCancellation()
            guard active, generation == token else { throw PeerDiscoveryError.disconnected }
            try await Task.sleep(for: .milliseconds(50))
        }
    }

    func makeBrowser() -> PeerDiscoveryModel {
        PeerDiscoveryModel(mode: .bonjour, role: .browser, preferences: preferences)
    }

    private func makeModel(method: IOSDeviceConnectionMethod, role: PeerDiscoveryModel.Role,
                           target: PeerDiscoveredDevice? = nil, expectedID: String? = nil) throws -> PeerDiscoveryModel {
        let model: PeerDiscoveryModel
        if let modelFactory {
            model = try modelFactory(method, role, target, expectedID)
        } else {
            let bridge = PeerPhotoLibraryBridge(photoLibraryService: dependencies.photoLibraryService,
                repository: dependencies.hashIndexRepository, fetchAssets: fetchAssets,
                importPublication: dependencies.peerImportPublication)
            model = PeerDiscoveryModel(mode: method, role: role,
                targetDevice: target, expectedPeerID: expectedID,
                transfer: PeerTransferController(bridge: bridge, disk: PeerTransferDiskStore()),
                preferences: preferences)
        }
        configureAuthentication(model)
        return model
    }

    private func configureAuthentication(_ model: PeerDiscoveryModel) {
        model.trustedReconnectPeerID = { [weak self, weak model] peerID, device in
            guard let self, let model, self.outgoing === model || (self.homeConnection?.model === model && self.homeConnection?.isClosed == false) else { return nil }
            return self.trustedReconnectPeerID(peerID, device: device, method: model.mode)
        }
        model.isTrustedReconnect = { [weak self, weak model] peer in
            guard let self, let model, self.receivingMode(for: model.mode) != .disabled,
                  self.hosts[model.mode] === model || (self.homeConnection?.model === model && self.homeConnection?.isClosed == false && self.homeConnection?.id == peer.id) else { return false }
            guard let device = model.device(for: peer),
                  model.mode != .nearby || self.directory.pairedDevices.contains(where: { $0.id == device.id }) else { return false }
            return (try? self.profiles.incomingAuthorization(method: model.mode, locator: device.id))?.peerID == peer.id
        }
        guard model.mode == .bonjour else { return }
        model.displayPairingCode = { [weak self, weak model] peer, code in
            guard let self, let model else { return }
            _ = await self.requestPairingCode(for: peer, code: code, model: model)
        }
        model.enterPairingCode = { [weak self, weak model] peer in
            guard let self, let model else { return nil }
            return await self.requestPairingCode(for: peer, code: nil, model: model)
        }
    }

    private func trustedReconnectPeerID(_ peerID: String?, device: PeerDiscoveredDevice?, method: IOSDeviceConnectionMethod) -> String? {
        guard active, let peerID, let device,
              method != .nearby || (directory.supportsNearby && directory.pairedDevices.contains(where: { $0.id == device.id })),
              let saved = try? profiles.profiles(), saved.contains(where: {
                  guard let params = $0.iosDeviceParams else { return false }
                  return params.method == method && params.locator == device.id && params.peerID == peerID
              }) else { return nil }
        return peerID
    }

    private func requestPairingCode(for peer: PeerDeviceAuthenticatedPeer, code: String?, model: PeerDiscoveryModel) async -> String? {
        guard active, !Task.isCancelled, pendingPairingCode == nil, pendingAuthorization == nil,
              model.role != .host || receivingMode(for: model.mode) == .discoverable,
              hosts[model.mode] === model || outgoing === model || homeConnection?.model === model,
              let present = onPairingCodeRequest else { return nil }
        let request = PairingCodeRequest(deviceName: peer.displayName, code: code)
        let result = await withTaskCancellationHandler {
            await withCheckedContinuation { continuation in
                pendingPairingCode = (request.id, model.role == .host, continuation)
                present(request)
            }
        } onCancel: {
            Task { @MainActor [weak self] in self?.resolvePairingCode(request.id, code: nil) }
        }
        guard active, !Task.isCancelled, model.role != .host || receivingMode(for: model.mode) == .discoverable,
              hosts[model.mode] === model || outgoing === model || homeConnection?.model === model else { return nil }
        return result
    }

    func resolvePairingCode(_ id: UUID, code: String?) {
        guard let pending = pendingPairingCode, pending.id == id else { return }
        pendingPairingCode = nil
        onPairingCodeRequest?(nil)
        pending.continuation.resume(returning: active ? code : nil)
    }

    private func cancelPairingCode() {
        if let pendingPairingCode { resolvePairingCode(pendingPairingCode.id, code: nil) }
    }

    private func stopAdvertising() {
        if localPeerID != nil { setReceivingError(nil, for: .bonjour) }
        setReceivingError(nil, for: .nearby)
        for method in Array(hostRetryAttempts.keys) { cancelHostRetry(method) }
        let models = Array(hosts.values)
        for host in models { host.stop() }
        hosts.removeAll()
        hostObservations.removeAll()
        occupiedHost = nil
        settle(models)
    }
}

enum PeerDeviceConnectionRetryPolicy {
    static func shouldRetry(_ error: Error) -> Bool {
        if let error = error as? PeerDeviceSessionError { return error == .timedOut || error == .disconnected }
        if let error = error as? PeerDiscoveryError { return error == .timedOut || error == .disconnected }
        if case .posix(let code) = error as? NWError {
            return [.ENETDOWN, .ENETUNREACH, .ETIMEDOUT, .ECONNRESET, .ECONNABORTED, .ECONNREFUSED, .EHOSTUNREACH].contains(code)
        }
        return false
    }
}

enum PeerDeviceNodeTrustPolicy {
    static func isEligible(method: IOSDeviceConnectionMethod, locator: String, verifiedPeerID: String,
                           saved: [ServerProfileRecord], pairedLocators: Set<String>) -> Bool {
        guard IOSDeviceConnectionParams.validPeerID(verifiedPeerID) else { return false }
        guard method == .bonjour || pairedLocators.contains(locator) else { return false }
        return !saved.compactMap(\.iosDeviceParams).contains {
            $0.method == method && $0.locator == locator && $0.peerID.map { $0 != verifiedPeerID } == true
        }
    }
}
