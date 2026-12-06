import Foundation
import os
import UIKit

// Hands out a monotonic sequence stamped at progress-emission time (before the main-actor hop), so the
// sink can apply frames in emission order regardless of Task delivery order.
private final class ProgressSequencer: @unchecked Sendable {
    private let lock = NSLock()
    private var value: UInt64 = 0
    func next() -> UInt64 {
        lock.lock()
        defer { lock.unlock() }
        value &+= 1
        return value
    }
}

@MainActor
final class HomeConnectionController {

    private let dependencies: DependencyContainer
    private let applicationState: @MainActor () -> UIApplication.State
    private let reloadRemoteIndex: @MainActor (ServerProfileRecord, String) async throws -> Void
    private var remoteReloadWatermark: Date?
    private(set) var peerConnection: HomePeerConnection? {
        didSet { updateBrowserPeerState() }
    }
    private let browserPeerState = OSAllocatedUnfairLock(initialState: (hasPeer: false, profileKey: String?.none))
    private var connectingProfile: ServerProfileRecord?
    private struct CredentialPrompt {
        let id = UUID()
        let profile: ServerProfileRecord

        func matches(_ live: ServerProfileRecord) -> Bool {
            live.runtimeConnectionIdentity == profile.runtimeConnectionIdentity &&
                live.credentialRef == profile.credentialRef && live.storageType == profile.storageType &&
                live.connectionParams == profile.connectionParams && live.canonicalConnection == profile.canonicalConnection
        }
    }
    private var credentialPrompt: CredentialPrompt?
    var hasPendingCredentialPrompt: Bool { credentialPrompt != nil }
    var hasPendingConnectionIntent: Bool {
        hasPendingCredentialPrompt || connectingProfile != nil || peerConnection?.model.hasPendingConnection == true
    }
    private var connectTask: Task<Void, Never>?
    private var remoteRefreshTask: Task<Void, Never>?
    private var remoteSnapshotObserverID: UUID?
    private let reconciliationObservers = NotificationObserverBag()

    var state: ConnectionState {
        if let peerConnection {
            return .peer(.init(id: peerConnection.id, name: peerConnection.name,
                               isConnected: peerConnection.isConnected, isConnecting: peerConnection.model.hasPendingConnection,
                               isUploading: peerConnection.isUploading, libraryError: peerConnection.libraryError, profile: peerConnection.profile))
        }
        if let profile = connectingProfile {
            return .connecting(profile)
        }
        if let profile = dependencies.appSession.activeProfile {
            return .connected(profile)
        }
        return .disconnected
    }

    private(set) var savedProfiles: [ServerProfileRecord] = []
    private(set) var syncProgress: RemoteSyncProgress?

    // Progress frames hop onto the main actor via independent Tasks (delivery order not guaranteed) and
    // parallel sync can emit them near-simultaneously. Stamp each connect with an epoch + per-frame
    // sequence so the UI applies them strictly in emission order and ignores stale/old-attempt frames.
    private var progressEpoch: UInt64 = 0
    private var lastProgressEpoch: UInt64 = 0
    private var lastProgressSequence: UInt64 = 0
    private var isAutoConnectSuppressedForBrowserLink = false
    private var isAutoConnectSuperseded = false

    var onStateChanged: (() -> Void)?
    var onConnectionIntentChanged: (() -> Void)?
    var onProfilesChanged: (() -> Void)?
    var onSyncProgressChanged: (() -> Void)?
    var onNeedsPasswordPrompt: ((ServerProfileRecord, _ completion: @escaping (String?) -> Void) -> Void)?
    var onNeedsSFTPHostKeyTrust: ((ServerProfileRecord, SFTPHostKeyPromptPolicy.Decision, String) async -> Bool)?
    var onConnectFailed: ((ServerProfileRecord, Error) -> Void)?
    var connectPeer: ((ServerProfileRecord, Bool) async throws -> HomePeerConnection)?
    var onPeerConnected: ((HomePeerConnection) -> Void)?
    var retainDisconnectedPeer: () -> Bool = { false }

    func browserProfileKeyProvider() -> @Sendable () -> String? {
        let peerState = browserPeerState
        let appSession = dependencies.appSession
        return {
            let state = peerState.withLock { $0 }
            if state.hasPeer { return state.profileKey }
            return appSession.activeProfile.map(RemoteIndexSyncService.remoteProfileKey)
        }
    }

    private func updateBrowserPeerState() {
        let peer = peerConnection
        let profileKey = peer?.isConnected == true ? peer?.catalog.owner : nil
        browserPeerState.withLock { $0 = (hasPeer: peer != nil, profileKey: profileKey) }
    }

    init(
        dependencies: DependencyContainer,
        applicationState: @escaping @MainActor () -> UIApplication.State = { UIApplication.shared.applicationState },
        reloadRemoteIndex: (@MainActor (ServerProfileRecord, String) async throws -> Void)? = nil
    ) {
        self.dependencies = dependencies
        self.applicationState = applicationState
        self.reloadRemoteIndex = reloadRemoteIndex ?? { profile, credential in
            _ = try await dependencies.backupCoordinator.reloadRemoteIndex(profile: profile, password: credential)
        }
        dependencies.appSession.onSessionChanged = { [weak self] _ in
            guard let self else { return }
            self.loadProfiles()
            self.onStateChanged?()
            self.refreshRemoteIndexIfNeeded()
        }
        remoteSnapshotObserverID = dependencies.backupCoordinator.remoteSnapshotChanges.addCoalescedMainActorObserver { [weak self] in
            self?.refreshRemoteIndexIfNeeded()
        }
        for name in [Notification.Name.ExecutionLifecycleDidChange, .RemoteMaintenanceDidChange, .BackgroundBackupRunMarkerDidChange,
                     UIApplication.didBecomeActiveNotification] {
            reconciliationObservers.insert(NotificationCenter.default.addObserver(forName: name, object: nil, queue: .main) { [weak self] _ in
                MainActor.assumeIsolated {
                    self?.refreshRemoteIndexIfNeeded()
                    if name == UIApplication.didBecomeActiveNotification { self?.reconcilePeerConnection() }
                }
            })
        }
        reconciliationObservers.insert(NotificationCenter.default.addObserver(
            forName: UIApplication.willResignActiveNotification, object: nil, queue: .main
        ) { [weak self] _ in
            MainActor.assumeIsolated { self?.cancelRemoteRefresh() }
        })
    }

    deinit {
        if let remoteSnapshotObserverID {
            dependencies.backupCoordinator.remoteSnapshotChanges.removeObserver(remoteSnapshotObserverID)
        }
    }

    private func cancelRemoteRefresh() {
        remoteRefreshTask?.cancel()
        remoteRefreshTask = nil
    }

    func refreshRemoteIndexIfNeeded() {
        guard applicationState() == .active, !dependencies.appRuntimeFlags.isExecuting,
              !dependencies.remoteMaintenanceController.isBusy else {
            cancelRemoteRefresh()
            return
        }
        guard remoteRefreshTask == nil, connectingProfile == nil,
              let profile = dependencies.appSession.activeProfile,
              profile.resolvedStorageType.supportsRepositoryStorage,
              let credentialPayload = profile.resolvedSessionCredential(from: dependencies.appSession) else { return }
        let marker = Self.latestBackgroundRun(dependencies.databaseManager, profileID: profile.id)
        guard dependencies.backupCoordinator.remoteSnapshotRequiresReconciliation ||
              (marker ?? .distantPast) > (remoteReloadWatermark ?? .distantPast) else { return }
        remoteRefreshTask = Task { [weak self] in
            guard let self else { return }
            var didReload = false
            defer {
                if !Task.isCancelled {
                    self.remoteRefreshTask = nil
                    if didReload { self.refreshRemoteIndexIfNeeded() }
                }
            }
            do {
                try await self.reloadRemoteIndex(profile, credentialPayload)
            } catch {
                return  // failed or cancelled — don't sync a reload that didn't complete
            }
            didReload = true
            guard !Task.isCancelled,
                  self.dependencies.appSession.activeProfile?.runtimeConnectionIdentity == profile.runtimeConnectionIdentity else { return }
            self.remoteReloadWatermark = marker
        }
    }

    static func latestBackgroundRun(_ db: DatabaseManager, profileID: Int64?) -> Date? {
        guard let profileID else { return nil }
        let ran = try? db.backgroundBackupLastRanAt(profileID: profileID)
        let completed = try? db.backgroundBackupLastCompletedAt(profileID: profileID)
        return [ran, completed].compactMap { $0 }.max()
    }

    func loadProfiles() {
        savedProfiles = (try? dependencies.databaseManager.fetchServerProfiles()) ?? []
        if let prompt = credentialPrompt, !savedProfiles.contains(where: prompt.matches) {
            clearCredentialPrompt()
        }
        if let peer = peerConnection, let id = peer.profile?.id {
            if let live = savedProfiles.first(where: { $0.id == id }) {
                peer.profile = live
            } else {
                peerConnection = nil
                peer.close()
                dependencies.appSession.clear()
            }
        }
    }

    func connectBrowserLink(
        profile: ServerProfileRecord,
        completion: @escaping (Result<Void, Error>) -> Void
    ) {
        isAutoConnectSuperseded = true
        let sessionID = profile.credentialRef
        guard dependencies.appRuntimeFlags.tryBeginEphemeralConnecting(sessionID: sessionID) else {
            completion(.failure(connectionRejection(profile: profile, reason: "runtime_gate")))
            return
        }
        guard connectingProfile == nil, credentialPrompt == nil, peerConnection == nil,
              dependencies.appSession.activeProfile == nil else {
            dependencies.appRuntimeFlags.endEphemeralConnecting(sessionID: sessionID)
            browserLinkLog.error("Home rejected temporary profile because another connection is active")
            completion(.failure(connectionRejection(profile: profile, reason: "connection_already_active")))
            return
        }
        browserLinkLog.info("Home temporary profile index reload started")
        connectTask?.cancel()
        progressEpoch &+= 1
        let epoch = progressEpoch
        let sequencer = ProgressSequencer()
        let marker = Self.latestBackgroundRun(dependencies.databaseManager, profileID: profile.id)
        connectingProfile = profile
        clearSyncProgress()
        onStateChanged?()
        connectTask = Task { [weak self] in
            guard let self else { return }
            do {
                _ = try await self.dependencies.backupCoordinator.reloadRemoteIndex(
                    profile: profile,
                    password: "",
                    onSyncProgress: { [weak self] progress in
                        let sequence = sequencer.next()
                        Task { @MainActor [weak self] in
                            self?.applyOrderedSyncProgress(progress, profile: profile, epoch: epoch, sequence: sequence)
                        }
                    }
                )
                guard !Task.isCancelled,
                      self.connectingProfile?.credentialRef == profile.credentialRef,
                      self.progressEpoch == epoch else {
                    throw CancellationError()
                }
                self.connectingProfile = nil
                self.connectTask = nil
                self.remoteReloadWatermark = marker
                self.dependencies.appSession.activate(profile: profile, password: "")
                self.dependencies.appRuntimeFlags.endEphemeralConnecting(sessionID: sessionID)
                self.clearSyncProgress()
                browserLinkLog.info("Home temporary profile activated")
                completion(.success(()))
            } catch {
                guard self.connectingProfile?.credentialRef == profile.credentialRef,
                      self.progressEpoch == epoch else { return }
                self.connectingProfile = nil
                self.connectTask = nil
                self.dependencies.appRuntimeFlags.endEphemeralConnecting(sessionID: sessionID)
                self.clearSyncProgress()
                self.onStateChanged?()
                browserLinkLog.error("Home temporary profile activation failed type=\(String(reflecting: type(of: error)), privacy: .public) message=\(error.localizedDescription, privacy: .public)")
                completion(.failure(error))
            }
        }
    }

    func cancelBrowserLinkConnection(sessionID: String) {
        guard let profile = connectingProfile,
              profile.browserLinkSessionID == sessionID else { return }
        connectTask?.cancel()
        connectTask = nil
        connectingProfile = nil
        dependencies.appRuntimeFlags.endEphemeralConnecting(sessionID: profile.runtimeConnectionIdentity)
        clearSyncProgress()
        onStateChanged?()
    }

    func suppressAutoConnectForBrowserLink() {
        // The ephemeral flow owns this launch and must not reconnect a saved destination afterward.
        isAutoConnectSuppressedForBrowserLink = true
    }

    func attemptAutoConnect() -> HomeAutoConnectCoordinator.AttemptResult {
        guard !isAutoConnectSuppressedForBrowserLink, !isAutoConnectSuperseded else { return .finished }
        guard !AppRuntimeFlags.hasActiveShortcutSession,
              applicationState() == .active,
              !dependencies.appRuntimeFlags.isExecuting else { return .deferred }
        guard !hasPendingConnectionIntent, dependencies.appSession.activeProfile == nil else { return .finished }

        let activeID = try? dependencies.databaseManager.activeServerProfileID()
        guard let activeID,
              let profile = savedProfiles.first(where: { $0.id == activeID }) else {
            return .finished
        }
        if profile.resolvedStorageType == .iosDevice,
           !dependencies.peerDeviceProfileStore.canAutoConnect(profile) { return .finished }

        if profile.storageProfile.requiresStoredCredential {
            guard let password = try? dependencies.keychainService.readPassword(account: profile.credentialRef) else {
                return .finished
            }
            try? dependencies.keychainService.save(password: password, account: profile.credentialRef)
            return connect(profile: profile, password: password, reportFailure: false, isAutomatic: true) ? .finished : .deferred
        } else {
            return connect(profile: profile, password: "", reportFailure: false, isAutomatic: true) ? .finished : .deferred
        }
    }

    func promptAndConnect(profile: ServerProfileRecord) {
        isAutoConnectSuperseded = true
        // Re-tapping the profile already connecting is a no-op; tapping a different one supersedes it.
        guard connectingProfile?.id != profile.id, credentialPrompt?.profile.id != profile.id else { return }
        clearCredentialPrompt()

        if !profile.storageProfile.requiresStoredCredential {
            connect(profile: profile, password: "")
            return
        }

        if let saved = try? dependencies.keychainService.readPassword(account: profile.credentialRef) {
            try? dependencies.keychainService.save(password: saved, account: profile.credentialRef)
            connect(profile: profile, password: saved)
            return
        }

        guard profile.storageProfile.supportsPasswordPrompt else {
            onConnectFailed?(profile, RemoteStorageClientError.invalidConfiguration)
            return
        }

        guard let onNeedsPasswordPrompt else { return }
        let prompt = CredentialPrompt(profile: profile)
        credentialPrompt = prompt
        onConnectionIntentChanged?()
        onNeedsPasswordPrompt(profile) { [weak self] password in
            guard let self, self.credentialPrompt?.id == prompt.id else { return }
            self.credentialPrompt = nil
            defer { self.onConnectionIntentChanged?() }
            guard let password, let id = profile.id,
                  let live = try? self.dependencies.databaseManager.fetchServerProfile(id: id),
                  prompt.matches(live) else { return }
            if self.connect(profile: live, password: password) {
                try? self.dependencies.keychainService.save(password: password, account: live.credentialRef)
            }
        }
    }

    private func clearCredentialPrompt() {
        guard credentialPrompt != nil else { return }
        credentialPrompt = nil
        onConnectionIntentChanged?()
    }

    func disconnect() {
        clearCredentialPrompt()
        let peer = peerConnection
        peerConnection = nil
        peer?.close()
        isAutoConnectSuperseded = true
        let wasBrowserLink = connectingProfile?.isBrowserLinkProfile == true ||
            dependencies.appSession.activeProfile?.isBrowserLinkProfile == true
        let ephemeralSessionID = connectingProfile?.isBrowserLinkProfile == true
            ? connectingProfile?.credentialRef
            : nil
        let previousConnectingID = connectingProfile?.id
        connectTask?.cancel()
        connectTask = nil
        cancelRemoteRefresh()
        remoteReloadWatermark = nil
        connectingProfile = nil
        dependencies.appRuntimeFlags.endConnecting(profileID: previousConnectingID)
        if let ephemeralSessionID {
            dependencies.appRuntimeFlags.endEphemeralConnecting(sessionID: ephemeralSessionID)
        }
        clearSyncProgress()
        if !wasBrowserLink {
            try? dependencies.databaseManager.setActiveServerProfileID(nil)
        }
        dependencies.appSession.clear()
        if peer != nil { onStateChanged?() }
    }

    func adoptPeer(_ connection: HomePeerConnection) {
        disconnect()
        peerConnection = connection
        connection.onStateChanged = { [weak self] in self?.reconcilePeerConnection() }
        if let profile = connection.profile {
            try? dependencies.databaseManager.setActiveServerProfileID(profile.id)
            dependencies.appSession.activate(profile: profile, password: "")
        }
        onStateChanged?()
    }

    func reconcilePeerConnection() {
        updateBrowserPeerState()
        guard let peer = peerConnection else { return }
        if !peer.isConnected, !peer.model.hasPendingConnection,
           applicationState() == .active, !retainDisconnectedPeer() {
            peerConnection = nil
            peer.close()
            dependencies.appSession.clear()
        }
        onStateChanged?()
    }

    func disconnectBrowserLink() {
        guard connectingProfile?.isBrowserLinkProfile == true ||
                dependencies.appSession.activeProfile?.isBrowserLinkProfile == true else { return }
        disconnect()
    }

    // Applies a connect progress frame only if it belongs to the current attempt and is newer (by emission
    // sequence) than the last applied one — so a late earlier-phase frame (e.g. a delayed `.scanningRemoteIndex`
    // landing after `.remoteIndex`) or a previous same-profile attempt's frame can't roll the UI backwards.
    private func applyOrderedSyncProgress(
        _ progress: RemoteSyncProgress,
        profile: ServerProfileRecord,
        epoch: UInt64,
        sequence: UInt64
    ) {
        guard connectingProfile?.runtimeConnectionIdentity == profile.runtimeConnectionIdentity,
              epoch == progressEpoch else { return }
        if epoch == lastProgressEpoch, sequence <= lastProgressSequence { return }
        lastProgressEpoch = epoch
        lastProgressSequence = sequence
        updateSyncProgress(progress)
    }

    private func updateSyncProgress(_ progress: RemoteSyncProgress?) {
        guard syncProgress != progress else { return }
        syncProgress = progress
        onSyncProgressChanged?()
    }

    private func clearSyncProgress() {
        updateSyncProgress(nil)
    }

    func resolvedSessionCredential(for profile: ServerProfileRecord) -> String? {
        profile.resolvedSessionCredential(from: dependencies.appSession)
    }

    // MARK: - Internal

    @discardableResult
    private func connect(
        profile: ServerProfileRecord,
        password: String,
        reportFailure: Bool = true,
        isAutomatic: Bool = false
    ) -> Bool {
        guard connectingProfile?.id != profile.id else { return false }
        guard dependencies.appSession.activeProfile?.isBrowserLinkProfile != true else {
            if reportFailure { onConnectFailed?(profile, connectionRejection(profile: profile, reason: "browser_link_active")) }
            return false
        }
        guard dependencies.appRuntimeFlags.tryBeginConnecting(profileID: profile.id, isAutomatic: isAutomatic) else {
            if reportFailure {
                onConnectFailed?(profile, connectionRejection(profile: profile, reason: "runtime_gate"))
            }
            return false
        }
        clearCredentialPrompt()
        // A connect supersedes any in-flight connect (switching off a slow node) and background remote refresh.
        connectTask?.cancel()
        cancelRemoteRefresh()
        remoteReloadWatermark = nil
        connectingProfile = profile
        if let peer = peerConnection {
            peerConnection = nil
            peer.close()
            try? dependencies.databaseManager.setActiveServerProfileID(nil)
            dependencies.appSession.clear()
        }
        progressEpoch &+= 1
        let epoch = progressEpoch
        let sequencer = ProgressSequencer()
        clearSyncProgress()
        onStateChanged?()

        connectTask = Task { [weak self] in
            guard let self else { return }
            let totalStart = CFAbsoluteTimeGetCurrent()
            Self.traceConnect(
                "start",
                profile: profile,
                duration: nil,
                extra: "reportFailure=\(reportFailure)"
            )
            var failureProfile = profile
            let diagnostics = RepoFailureDiagnostics()
            var failureStage = "connection.prepare"
            do {
                if profile.resolvedStorageType == .iosDevice {
                    guard let connectPeer = self.connectPeer else { throw PeerDiscoveryError.unavailable }
                    let peer = try await connectPeer(profile, isAutomatic)
                    guard !Task.isCancelled, self.credentialPrompt == nil,
                          self.connectingProfile?.id == profile.id, epoch == self.progressEpoch else {
                        peer.close()
                        throw CancellationError()
                    }
                    let live = peer.profile ?? profile
                    do { try self.dependencies.databaseManager.setActiveServerProfileID(live.id) }
                    catch { peer.close(); throw error }
                    self.peerConnection?.close()
                    self.peerConnection = peer
                    peer.onStateChanged = { [weak self] in self?.reconcilePeerConnection() }
                    self.onPeerConnected?(peer)
                    self.connectingProfile = nil
                    self.connectTask = nil
                    self.dependencies.appRuntimeFlags.endConnecting(profileID: profile.id)
                    self.dependencies.appSession.activate(profile: live, password: "")
                    self.clearSyncProgress()
                    self.onStateChanged?()
                    return
                }
                let prepareStart = CFAbsoluteTimeGetCurrent()
                let connectionProfile = try await RepoFailureDiagnostics.$current.withValue(diagnostics) {
                    try await RepoFailureDiagnostics.capture(stage: "connection.prepare") {
                        try await self.dependencies.storageProfileConnectionService.prepareForConnection(
                            profile: profile,
                            confirmSFTPHostKey: { [weak self] decision, actual in
                                guard let self, let confirm = self.onNeedsSFTPHostKeyTrust else { return false }
                                return await confirm(profile, decision, actual)
                            }
                        )
                    }
                }
                Self.traceConnect(
                    "prepareForConnection",
                    profile: connectionProfile,
                    duration: Self.elapsedSeconds(since: prepareStart),
                    extra: connectionProfile.connectionParams == profile.connectionParams ? "changed=false" : "changed=true"
                )
                if connectionProfile.connectionParams != profile.connectionParams {
                    failureProfile = connectionProfile
                    let adoptStart = CFAbsoluteTimeGetCurrent()
                    self.adoptPersistedConnectionProfile(connectionProfile)
                    Self.traceConnect(
                        "adoptPersistedConnectionProfile",
                        profile: connectionProfile,
                        duration: Self.elapsedSeconds(since: adoptStart)
                    )
                }
                let marker = Self.latestBackgroundRun(self.dependencies.databaseManager, profileID: connectionProfile.id)
                let reloadStart = CFAbsoluteTimeGetCurrent()
                failureStage = "connection.reload_index"
                _ = try await RepoFailureDiagnostics.$current.withValue(diagnostics) {
                    try await self.dependencies.backupCoordinator.reloadRemoteIndex(
                        profile: connectionProfile,
                        password: password,
                        onSyncProgress: { [weak self] progress in
                            let sequence = sequencer.next()
                            Task { @MainActor [weak self] in
                                self?.applyOrderedSyncProgress(progress, profile: profile, epoch: epoch, sequence: sequence)
                            }
                        }
                    )
                }
                Self.traceConnect(
                    "reloadRemoteIndex",
                    profile: connectionProfile,
                    duration: Self.elapsedSeconds(since: reloadStart)
                )
                guard !Task.isCancelled else { return }
                guard self.connectingProfile?.id == profile.id, epoch == self.progressEpoch else { return }
                failureStage = "connection.activate"
                let liveFetchStart = CFAbsoluteTimeGetCurrent()
                guard let liveProfile = try self.dependencies.databaseManager.fetchServerProfiles().first(where: { $0.id == profile.id }) else {
                    throw RemoteStorageClientError.invalidConfiguration
                }
                Self.traceConnect(
                    "fetchLiveProfile",
                    profile: liveProfile,
                    duration: Self.elapsedSeconds(since: liveFetchStart)
                )
                let acceptedBookmarkRefresh = connectionProfile.resolvedStorageType == .externalVolume &&
                    connectionProfile.id.map {
                        self.dependencies.databaseManager.matchesAcceptedExternalBookmarkRefresh(
                            profileID: $0,
                            previousConnectionParams: connectionProfile.connectionParams,
                            currentConnectionParams: liveProfile.connectionParams
                        )
                    } == true
                guard liveProfile.hasSameRemoteDestination(as: connectionProfile) || acceptedBookmarkRefresh else {
                    throw RemoteStorageClientError.invalidConfiguration
                }
                let activateStart = CFAbsoluteTimeGetCurrent()
                try self.dependencies.databaseManager.setActiveServerProfileID(liveProfile.id)
                self.dependencies.appRuntimeFlags.endConnecting(profileID: profile.id)
                self.connectingProfile = nil
                self.connectTask = nil
                self.remoteReloadWatermark = marker
                self.dependencies.appSession.activate(profile: liveProfile, password: password)
                self.clearSyncProgress()
                Self.traceConnect(
                    "activate",
                    profile: liveProfile,
                    duration: Self.elapsedSeconds(since: activateStart)
                )
                Self.traceConnect(
                    "complete",
                    profile: liveProfile,
                    duration: Self.elapsedSeconds(since: totalStart)
                )
            } catch {
                Self.traceConnect(
                    "failed",
                    profile: failureProfile,
                    duration: Self.elapsedSeconds(since: totalStart),
                    extra: "error=\((error as NSError).localizedDescription)"
                )
                guard !Task.isCancelled else { return }
                guard self.connectingProfile?.id == profile.id, epoch == self.progressEpoch else { return }
                if error is CancellationError || RemoteFaultLite.classify(error) == .cancelled {
                    self.connectingProfile = nil
                    self.connectTask = nil
                    self.dependencies.appRuntimeFlags.endConnecting(profileID: profile.id)
                    self.clearSyncProgress()
                    self.onStateChanged?()
                    return
                }
                RepoFailureDiagnostics.$current.withValue(diagnostics) {
                    RepoFailureDiagnostics.record(.operationFailed, stage: failureStage, error: error,
                        detail: "duration_scope=connection_attempt",
                        elapsedSeconds: Self.elapsedSeconds(since: totalStart))
                }

                // The failed sync may have reset the shared snapshot cache. If a previous profile is
                // still active, restore its remote index so Home keeps showing its real library.
                if let prev = self.dependencies.appSession.activeProfile, prev.resolvedStorageType.supportsRepositoryStorage {
                    var restored = false
                    if let prevPassword = prev.resolvedSessionCredential(from: self.dependencies.appSession) {
                        restored = (try? await self.dependencies.backupCoordinator.reloadRemoteIndex(
                            profile: prev,
                            password: prevPassword,
                            onSyncProgress: nil
                        )) != nil
                    }
                    guard !Task.isCancelled else { return }
                    if !restored {
                        // Cache is empty after the failed restore; disconnect rather than present the
                        // previous profile as connected-and-ready over an empty remote view.
                        self.disconnect()
                        if reportFailure {
                            self.onConnectFailed?(failureProfile, StorageConnectionFailure(
                                underlying: error, diagnostics: diagnostics.snapshot()))
                        }
                        return
                    }
                }

                self.connectingProfile = nil
                self.connectTask = nil
                self.dependencies.appRuntimeFlags.endConnecting(profileID: profile.id)
                self.clearSyncProgress()
                self.onStateChanged?()
                if reportFailure {
                    self.onConnectFailed?(failureProfile, StorageConnectionFailure(
                        underlying: error, diagnostics: diagnostics.snapshot()))
                }
            }
        }
        return true
    }

    private func connectionRejection(profile: ServerProfileRecord, reason: String) -> StorageConnectionFailure {
        let error = RemoteStorageClientError.connectionBusy
        let diagnostics = RepoFailureDiagnostics()
        RepoFailureDiagnostics.$current.withValue(diagnostics) {
            RepoFailureDiagnostics.record(.operationFailed, stage: "connection.admission", error: error, detail: "reason=\(reason)")
        }
        Self.traceConnect("rejected", profile: profile, duration: nil, extra: "reason=\(reason) error=\(error.diagnosticCode)")
        return StorageConnectionFailure(underlying: error, diagnostics: diagnostics.snapshot())
    }

    func adoptPersistedConnectionProfile(_ profile: ServerProfileRecord) {
        guard let profileID = profile.id else { return }
        let isPreparingCurrentConnection = connectingProfile?.id == profileID
        if isPreparingCurrentConnection {
            connectingProfile = profile
        }
        let session = dependencies.appSession.snapshot
        let updatesActiveProfile = session.activeProfile?.id == profileID
        if let activeProfile = session.activeProfile,
           !isPreparingCurrentConnection,
           updatesActiveProfile,
           activeProfile.remoteDestinationIdentity != profile.remoteDestinationIdentity {
            disconnect()
        }
        loadProfiles()
        dependencies.profileReachabilityService.setProfiles(
            savedProfiles,
            activeProfileID: dependencies.appSession.activeProfile?.id
        )
        onProfilesChanged?()
    }

    private static func traceConnect(
        _ stage: String,
        profile: ServerProfileRecord,
        duration: TimeInterval?,
        extra: String = ""
    ) {
        let durationText = duration.map { String(format: "%.1f", $0 * 1_000) } ?? "-"
        let suffix = extra.isEmpty ? "" : " \(extra)"
        let idText = profile.id.map(String.init) ?? "-"
        let message = "[ConnectTrace] stage=\(stage) profileID=\(idText) storage=\(profile.resolvedStorageType.rawValue) durationMs=\(durationText)\(suffix)"
        #if DEBUG
        print(message)
        #endif
    }

    private static func elapsedSeconds(since start: CFAbsoluteTime) -> TimeInterval {
        max(CFAbsoluteTimeGetCurrent() - start, 0)
    }
}
