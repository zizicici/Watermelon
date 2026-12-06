import Foundation
@preconcurrency import Photos
import UIKit
import MoreKit
import os.log

private let homeLog = Logger(subsystem: "com.zizicici.watermelon", category: "HomeSync")

@MainActor
final class HomeScreenStore {
    // MARK: - Sub-controllers

    let dataManager: HomeIncrementalDataManager
    let executionCoordinator: HomeExecutionCoordinator
    let connectionController: HomeConnectionController
    let peerDeviceService: PeerDeviceNodeService
    private let pipBridge: PiPExecutionBridge
    private let scopeController: HomeScopeController
    private var defaultSourceTracker: BackupDataSourceDefaultsTracker
    private let sectionBuilder: HomeSectionBuilder
    private let photoAccessGate: HomePhotoAccessGate
    private let scopeNormalizer: HomeScopeNormalizer
    // Lazily binds hooks after stored properties are initialized.
    private lazy var monthGroupingTimeZoneChangeObserver = makeMonthGroupingTimeZoneChangeObserver()
    private lazy var refreshScheduler = makeRefreshScheduler()
    private lazy var selectionController = makeSelectionController()
    private lazy var autoConnectCoordinator = HomeAutoConnectCoordinator(hooks: .init(
        isReady: { [weak self] in
            guard let self else { return false }
            return self.isAppActive && self.peerDeviceService.servingConnection == nil
                && !self.isBrowserLinkPairingActive && !self.isBrowserLinkTransportActive
                && !self.isExecutionActive && !self.isMaintenanceBlocked
        },
        attempt: { [weak self] in self?.connectionController.attemptAutoConnect() ?? .finished }
    ))

    private let dependencies: DependencyContainer

    // MARK: - State

    private(set) var albumDisplayCache: [String: LocalAlbumDescriptor] = [:]
    private(set) var localDataSourceError: LocalDataSourceError?

    var sections: [HomeMergedYearSection] { sectionBuilder.sections }
    var rowLookup: [LibraryMonthKey: HomeMonthRow] { sectionBuilder.rowLookup }
    var selection: SelectionState { selectionController.state }
    var localPhotoAccessState: LocalPhotoAccessState { photoAccessGate.state }

    var localLibraryScope: HomeLocalLibraryScope { scopeController.activeScope }
    var isLocalIndexReloading: Bool {
        scopeController.isReloading
            || refreshScheduler.hasQueuedOrRunningReloadLocal
    }
    // Excludes reloads deferred behind execution/maintenance — nothing is scanning then.
    var isLocalIndexReloadUnderway: Bool { refreshScheduler.isReloadUnderway }

    var connectionState: ConnectionState { connectionController.state }
    var remoteSyncProgress: RemoteSyncProgress? { connectionController.syncProgress }
    var executionState: HomeExecutionState? { executionCoordinator.currentState }
    var isExecutionActive: Bool { executionState != nil || dependencies.appRuntimeFlags.isExecuting }

    private(set) var isRemoteMaintenanceActive: Bool = false
    private var isBrowserLinkPairingActive = false
    private var isBrowserLinkTransportActive = false
    private(set) var isAppActive = false
    private(set) var isPresentationCatchingUp = false

    private enum RemoteMonthData: Equatable {
        case unavailable
        case storage(generation: UInt64)
        case peer(id: ObjectIdentifier, current: Bool)
    }

    private var remoteMonthData: RemoteMonthData = .unavailable
    var isRemoteReady: Bool {
        switch remoteMonthData {
        case .unavailable: return false
        case .storage(let generation):
            guard case .connected = connectionState else { return false }
            return dependencies.appSession.snapshot.generation == generation
        case .peer(let id, let current):
            guard current, let peer = connectionController.peerConnection else { return false }
            return ObjectIdentifier(peer) == id && peer.isReady
        }
    }

    var canDisplayRemoteMonths: Bool {
        switch connectionState {
        case .peer(let peer):
            guard peer.isConnected, case .peer(_, let current) = remoteMonthData else { return false }
            return current || peer.libraryError == nil
        case .connected: return isRemoteReady
        case .connecting, .disconnected: return false
        }
    }

    var isSelectable: Bool {
        connectionState.isConnected
            && !connectionController.hasPendingCredentialPrompt
            && localPhotoAccessState.isAuthorized
            && !isExecutionActive
            && !isLocalIndexReloading
            && !dataManager.needsLocalIndexReload
            && !isMaintenanceBlocked
            && !isPresentationCatchingUp
            && localDataSourceError == nil
    }

    var canChangeLocalSource: Bool {
        !isExecutionActive && !isLocalIndexReloading && !isMaintenanceBlocked
    }

    var canInteractWithRemoteNode: Bool {
        !isExecutionActive && !isMaintenanceBlocked && !connectionController.hasPendingCredentialPrompt
    }

    private var canAdoptIncomingPeer: Bool {
        peerDeviceService.servingConnection == nil && !isExecutionActive && !isMaintenanceBlocked && !connectionController.hasPendingConnectionIntent &&
            !isBrowserLinkPairingActive && !isBrowserLinkTransportActive
    }

    var isMaintenanceBlocked: Bool {
        isRemoteMaintenanceActive || dependencies.remoteMaintenanceController.isBusy
    }

    var isRemoteSelectionAllowed: Bool {
        localLibraryScope.isEntireLibrary
    }

    func browserLocalSeed() async -> HomeBrowserLocalSeed? {
        guard localLibraryScope == .device(.all),
              !dataManager.needsLocalIndexReload,
              !isLocalIndexReloading,
              !isLocalIndexReloadUnderway,
              !isExecutionActive,
              !isMaintenanceBlocked,
              dataManager.monthGroupingTimeZoneForLocalIndex() == .frozenCurrent() else { return nil }
        let seed = await dataManager.browserLocalSeed(expectedScope: .device(.all))
        guard localLibraryScope == .device(.all),
              !isLocalIndexReloading,
              !isLocalIndexReloadUnderway,
              !isExecutionActive,
              !isMaintenanceBlocked,
              seed?.monthGroupingTimeZone == .frozenCurrent() else { return nil }
        return seed
    }

    var savedProfiles: [ServerProfileRecord] { connectionController.savedProfiles }

    func setBrowserLinkSessionActive(_ isActive: Bool) {
        guard isBrowserLinkPairingActive != isActive else { return }
        isBrowserLinkPairingActive = isActive
        autoConnectCoordinator.resumeIfPossible()
    }

    func setBrowserLinkTransportActive(_ isActive: Bool) {
        guard isBrowserLinkTransportActive != isActive else { return }
        isBrowserLinkTransportActive = isActive
        autoConnectCoordinator.resumeIfPossible()
    }

    func reachability(for profileID: Int64) -> ProfileReachabilityService.Reachability {
        dependencies.profileReachabilityService.reachability(for: profileID)
    }

    // MARK: - Notification

    var onChange: (@MainActor (HomeChangeKind) -> Void)?
    var onAlert: (@MainActor (String, String) -> Void)?
    var onSkipDecisionRequest: (@MainActor (LibraryMonthKey, RestoreItemFailure) async -> Bool)?
    var onDataSourceError: (@MainActor (LocalDataSourceError) -> Void)?
    var onDisconnecting: (() -> Void)?
    var onNeedsPasswordPrompt: ((ServerProfileRecord, _ completion: @escaping (String?) -> Void) -> Void)?
    var onNeedsSFTPHostKeyTrust: ((ServerProfileRecord, SFTPHostKeyPromptPolicy.Decision, String) async -> Bool)?
    var onConnectFailed: ((ServerProfileRecord, Error) -> Void)?

    // MARK: - Private

    private var wasExecutionActive = false
    private var uploadMonthSummaries: [LibraryMonthKey: BackupUploadMonthSummary] = [:]
    private var isAdoptingPeer = false
    private let remoteSnapshotRouter: HomeRemoteSnapshotRouter
    var browserRemoteSource: LibraryRemoteSnapshotSource { remoteSnapshotRouter.source }
    private var lastMonthPhases: [LibraryMonthKey: MonthPlan.Phase] = [:]
    private var notificationObservers: [NSObjectProtocol] = []
    private var indexChangeObserverID: UUID?
    private var remoteSnapshotObserverID: UUID?

    // MARK: - Init

    init(dependencies: DependencyContainer) {
        self.dependencies = dependencies
        let profile = dependencies.appSession.activeProfile
        let source = profile?.defaultBackupDataSource() ?? LocalDataSourceStore.shared.defaultSource
        self.scopeController = HomeScopeController(initialScope: source.scope)
        self.defaultSourceTracker = BackupDataSourceDefaultsTracker(profile: profile, source: source)
        self.isRemoteMaintenanceActive = dependencies.remoteMaintenanceController.isBusy
        self.photoAccessGate = HomePhotoAccessGate(photoLibraryService: dependencies.photoLibraryService)
        let photoLib = dependencies.photoLibraryService
        self.scopeNormalizer = HomeScopeNormalizer(hooks: HomeScopeNormalizer.Hooks(
            authorizationStatus: { photoLib.authorizationStatus() },
            existingUserAlbumIdentifiers: { ids in photoLib.existingUserAlbumIdentifiers(in: ids) }
        ))
        let backupCoordinator = dependencies.backupCoordinator
        let remoteRouter = HomeRemoteSnapshotRouter(coordinator: backupCoordinator)
        self.remoteSnapshotRouter = remoteRouter
        let scopeController = self.scopeController
        self.dataManager = HomeIncrementalDataManager(
            photoLibraryService: dependencies.photoLibraryService,
            contentHashIndexRepository: ContentHashIndexRepository(databaseManager: dependencies.databaseManager),
            hooks: HomeIncrementalDataManager.Hooks(
                remoteMonthSnapshot: { backupCoordinator.remoteMonthSnapshot(for: $0) },
                currentScope: { scopeController.activeScope }
            )
        )
        self.dataManager.setAppActive(false)
        self.peerDeviceService = PeerDeviceNodeService(dependencies: dependencies,
            fetchAssets: { [dataManager] in await dataManager.fetchAssetsForPeerTransfer(localIdentifiers: $0) })
        self.connectionController = HomeConnectionController(dependencies: dependencies)
        let connectionCtrl = self.connectionController
        self.executionCoordinator = HomeExecutionCoordinator(
            dependencies: dependencies,
            dataAccess: HomeExecutionCoordinator.DataAccess(
                localAssetIDs: { [dataManager] month in dataManager.localAssetIDs(for: month) },
                localMonthGroupingTimeZone: { [dataManager] in dataManager.monthGroupingTimeZoneForLocalIndex() },
                remoteOnlyItems: { [dataManager] month, query in
                    try await dataManager.remoteOnlyItems(for: month, query: query)
                },
                syncRemoteData: { [dataManager, dependencies, weak connectionCtrl] in
                    if let peer = connectionCtrl?.peerConnection {
                        if !peer.catalog.isCurrent { try? await peer.refreshCatalog() }
                        return await dataManager.syncRemoteSnapshotOnProcessingQueue(
                            state: peer.catalog.snapshot(), hasActiveConnection: peer.isConnected && peer.catalog.view() != nil,
                            peerCatalog: peer.catalog)
                    }
                    let active = connectionCtrl?.state.isConnected == true
                    let profileKey = connectionCtrl?.state.activeProfile.map(RemoteIndexSyncService.remoteProfileKey)
                    let revision = dataManager.remoteSnapshotRevisionForQuery(hasActiveConnection: active, profileKey: profileKey)
                    let snapshotState = dependencies.backupCoordinator.currentRemoteSnapshotState(since: revision)
                    return await dataManager.syncRemoteSnapshotOnProcessingQueue(
                        state: snapshotState,
                        hasActiveConnection: active
                    )
                },
                refreshLocalIndex: { [dataManager] assetIDs in
                    await dataManager.refreshLocalIndex(forAssetIDs: assetIDs)
                },
                allLocalAssetIDs: { [dataManager] in await dataManager.allAccessibleAssetIDs() },
                beginPeerImportIndexCheck: { [dataManager] in await dataManager.beginPeerImportIndexCheck() },
                finishPeerImportIndexCheck: { [dataManager] in await dataManager.finishPeerImportIndexCheck($0, prepared: $1) },
                peerDownloadMatches: { [dataManager] in try await dataManager.peerDownloadMatches($0, in: $1) },
                peerUploadMatches: { [dataManager] in try await dataManager.peerUploadMatches($0, in: $1) },
                assetMonths: { [dataManager] identifiers in
                    let assets = await dataManager.fetchAssetsForPeerTransfer(localIdentifiers: identifiers)
                    let calendar = LibraryMonthKey.monthCalendar(preference: dataManager.monthGroupingTimeZoneForLocalIndex())
                    return Dictionary(grouping: assets, by: {
                        LibraryMonthKey.from(date: LibraryCreationDate.normalized($0.creationDate).date, calendar: calendar)
                    }).mapValues { Set($0.map(\.localIdentifier)) }
                }
            )
        )
        self.pipBridge = PiPExecutionBridge(coordinator: self.executionCoordinator)
        let dataManagerRef = self.dataManager
        self.sectionBuilder = HomeSectionBuilder(hooks: HomeSectionBuilder.Hooks(
            allMonthRows: { dataManagerRef.allMonthRows() },
            monthRow: { dataManagerRef.monthRow(for: $0) }
        ))
        for album in LocalDataSourceStore.shared.albumReferences + source.albums {
            albumDisplayCache[album.id] = LocalAlbumDescriptor(localIdentifier: album.id, title: album.name, assetCount: 0, thumbnailAssetIdentifier: nil)
        }
        scopeNormalizer.albumNames = albumDisplayCache.mapValues(\.title)
        bind()
        pipBridge.attach()
        _ = monthGroupingTimeZoneChangeObserver
        observeExecutionLifecycle()
        observeMaintenance()
        observeRemoteSnapshotChange()
        observeLocalIndexChanges()
        for name in [Notification.Name.NodeBackupDataSourceChanged, .SettingsUpdate] {
            observeNotification(name) { [weak self] in self?.applyDefaultDataSourceIfNeeded() }
        }
    }

    private func observeLocalIndexChanges() {
        indexChangeObserverID = dependencies.hashIndexRepository.changes.addCoalescedMainActorObserver { [weak self] in
            self?.refreshScheduler.enqueue(.reconcileLocal, coalescing: true)
            self?.connectionController.peerConnection?.localLibraryChanged()
            self?.peerDeviceService.servingConnection?.localLibraryChanged()
        }
    }

    private func observeExecutionLifecycle() {
        observeNotification(.ExecutionLifecycleDidChange) { [weak self] in
            self?.handleRuntimeExecutionLifecycleChange()
        }
    }

    private func observeMaintenance() {
        observeNotification(.RemoteMaintenanceDidChange) { [weak self] in
            self?.handleRemoteMaintenanceChange()
        }
    }

    private func observeRemoteSnapshotChange() {
        remoteSnapshotObserverID = dependencies.backupCoordinator.remoteSnapshotChanges.addCoalescedMainActorObserver { [weak self] in
            self?.handleRemoteSnapshotChange()
        }
    }

    private func handleRemoteSnapshotChange() {
        guard isAppActive, !isMaintenanceBlocked, case .connected = connectionState else { return }
        refreshScheduler.enqueueRemoteChanges()
    }

    private func handleRemoteMaintenanceChange() {
        let active = dependencies.remoteMaintenanceController.isBusy
        let changed = isRemoteMaintenanceActive != active
        isRemoteMaintenanceActive = active

        guard !active else {
            if changed { onChange?(.structural) }
            return
        }

        applyDefaultDataSourceIfNeeded()
        refreshScheduler.resumeIfPossible()
        guard changed else { return }
        // Sync first: verify's `replaceMonth` won't reach the grid until HomeIncrementalDataManager pulls the new revision.
        scheduleRefresh([.syncRemote, .notifyStructural])
    }

    private func observeNotification(_ name: Notification.Name, handler: @escaping @MainActor () -> Void) {
        let observer = NotificationCenter.default.addObserver(
            forName: name,
            object: nil,
            queue: .main
        ) { _ in
            MainActor.assumeIsolated {
                handler()
            }
        }
        notificationObservers.append(observer)
    }

    private func makeMonthGroupingTimeZoneChangeObserver() -> HomeMonthGroupingTimeZoneChangeObserver {
        HomeMonthGroupingTimeZoneChangeObserver(hooks: .init(
            requestLocalIndexReload: { [weak self] in
                guard let self else { return }
                self.selectionController.clear()
                self.scheduleRefresh([.reloadLocal, .notifyStructural])
            }
        ))
    }

    private func makeRefreshScheduler() -> HomeRefreshScheduler {
        HomeRefreshScheduler(initiallyActive: isAppActive, hooks: HomeRefreshScheduler.Hooks(
            normalizeBeforeReload: { [weak self] in
                self?.normalizeLocalLibraryScopeIfNeeded(shouldAlert: true) ?? false
            },
            isReloadBlocked: { [weak self] in
                self?.isLocalIndexReloadBlocked ?? false
            },
            reloadLocal: { [weak self] in
                await self?.dataManager.reloadLocalIndex()
                if let peer = self?.connectionController.peerConnection { try? await peer.refreshCatalog() }
            },
            reconcileLocal: { [weak self] in
                await self?.dataManager.refreshLocalIndex(forAssetIDs: [], allowFullReload: false) ?? []
            },
            refreshAccessState: { [weak self] in
                self?.refreshLocalPhotoAccessState() ?? false
            },
            afterReload: { [weak self] scopeChanged, accessChanged, hasMoreReloadPending in
                guard let self else { return }
                guard !self.dataManager.needsLocalIndexReload else {
                    self.selectionController.clear()
                    return
                }
                if accessChanged || scopeChanged { self.selectionController.clear() }
                self.scopeController.completeReload(
                    loaded: self.scopeController.activeScope,
                    hasMoreReloadPending: hasMoreReloadPending
                )
                self.autoConnectCoordinator.request()
            },
            syncRemote: { [weak self] in
                await self?.syncRemoteDataIfNeeded() ?? .init()
            },
            onIterationComplete: { [weak self] work, scopeChanged, accessChanged, changedMonths in
                guard let self, self.isAppActive else { return }
                if work.isSubset(of: [.reconcileLocal, .syncRemote]) {
                    if !changedMonths.isEmpty { self.handleDataChange(changedMonths) }
                    return
                }
                self.sectionBuilder.rebuildAll()
                self.reconcileSelectionToVisibleSides()
                self.isPresentationCatchingUp = false
                if work.contains(.notifyConnection) {
                    self.onChange?(.connection)
                } else if work.contains(.notifyStructural) || work.contains(.reloadLocal) || accessChanged || scopeChanged {
                    self.onChange?(.structural)
                }
            }
        ))
    }

    private func makeSelectionController() -> HomeSelectionController {
        HomeSelectionController(hooks: HomeSelectionController.Hooks(
            isSelectable: { [weak self] in self?.isSelectable ?? false },
            isRemoteSelectionAllowed: { [weak self] in self?.isRemoteSelectionAllowed ?? false },
            isRemoteReady: { [weak self] in self?.isRemoteReady ?? false },
            sections: { [weak self] in self?.sections ?? [] },
            committedRow: { [weak self] in self?.sectionBuilder.committedRow(for: $0) }
        ))
    }

    deinit {
        for observer in notificationObservers {
            NotificationCenter.default.removeObserver(observer)
        }
        if let id = indexChangeObserverID {
            dependencies.hashIndexRepository.changes.removeObserver(id)
        }
        if let id = remoteSnapshotObserverID {
            dependencies.backupCoordinator.remoteSnapshotChanges.removeObserver(id)
        }
    }

    // MARK: - Bind Sub-controllers

    private func bind() {
        connectionController.connectPeer = { [peerDeviceService] profile, automatically in
            try await peerDeviceService.connect(profile: profile, automatically: automatically)
        }
        connectionController.onPeerConnected = { [weak self] in self?.configurePeerConnection($0) }
        connectionController.retainDisconnectedPeer = { [weak self] in self?.isExecutionActive == true }
        peerDeviceService.canAcceptIncoming = { [weak self] in
            guard let self else { return false }
            return self.canAdoptIncomingPeer
                && (self.connectionController.peerConnection == nil || self.peerDeviceService.isSettingUp)
        }
        peerDeviceService.onStartServing = { [weak self] connection in self?.configurePeerServices(connection) }
        peerDeviceService.onEndServing = { [weak self] connection in
            self?.executionCoordinator.endServing(connection)
            self?.autoConnectCoordinator.resumeIfPossible()
        }
        peerDeviceService.onAdoptConnection = { [weak self] connection, _ in self?.adoptPeer(connection) }
        peerDeviceService.onOutgoingStatusChanged = { [weak self] in self?.onChange?(.connectionProgress) }
        peerDeviceService.onProfilesChanged = { [weak self] in
            self?.connectionController.loadProfiles()
            self?.onChange?(.connection)
        }
        scopeController.onChange = { [weak self] in
            self?.onChange?(.selection)
        }
        scopeNormalizer.onAlert = { [weak self] error in
            self?.onDataSourceError?(error)
        }
        dataManager.onReloadNeeded = { [weak self] in
            guard let self, !self.refreshScheduler.hasQueuedOrRunningReloadLocal else { return }
            self.scheduleRefresh([.reloadLocal, .notifyStructural])
        }
        dataManager.onMonthsChanged = { [weak self] months in
            self?.handleDataChange(months)
        }
        dataManager.onFingerprintValidationNeeded = { [weak self] assetIDs in
            self?.dependencies.localIndexBuildCoordinator.scheduleFingerprintRevalidation(
                for: assetIDs
            )
        }
        dataManager.fileSizeCoordinator.onFileSizesUpdated = { [weak self] months in
            self?.handleFileSizeChange(months)
        }
        executionCoordinator.onStateChanged = { @MainActor [weak self] in
            self?.handleExecutionChange()
        }
        executionCoordinator.onUploadMonthSummary = { [weak self] month, summary in
            guard let self, self.uploadMonthSummaries[month] != summary else { return }
            self.uploadMonthSummaries[month] = summary
            self.refreshScheduler.enqueueRemoteChanges()
        }
        executionCoordinator.onAlert = { @MainActor [weak self] title, message in
            self?.onAlert?(title, message)
        }
        executionCoordinator.onSkipDecisionRequest = { @MainActor [weak self] month, failure in
            await self?.onSkipDecisionRequest?(month, failure) ?? false
        }
        connectionController.onStateChanged = { [weak self] in
            self?.handleConnectionChange()
        }
        connectionController.onConnectionIntentChanged = { [weak self] in
            self?.onChange?(.connection)
        }
        connectionController.onProfilesChanged = { [weak self] in
            self?.onChange?(.structural)
        }
        connectionController.onSyncProgressChanged = { [weak self] in
            self?.onChange?(.connectionProgress)
        }
        // Remote snapshot data accumulates in snapshotCache on the connection thread;
        // processing happens in handleConnectionChange once connected.
        connectionController.onNeedsPasswordPrompt = { [weak self] profile, completion in
            guard let prompt = self?.onNeedsPasswordPrompt else { completion(nil); return }
            prompt(profile, completion)
        }
        connectionController.onNeedsSFTPHostKeyTrust = { [weak self] profile, decision, actual in
            guard let self, let confirm = self.onNeedsSFTPHostKeyTrust else { return false }
            return await confirm(profile, decision, actual)
        }
        connectionController.onConnectFailed = { [weak self] profile, error in
            self?.onConnectFailed?(profile, error)
        }
        dependencies.profileReachabilityService.onChange = { [weak self] in
            self?.scheduleRefresh([.notifyConnection])
        }
    }

    private func pushProfilesToReachabilityService() {
        if connectionState.activeProfile?.isBrowserLinkProfile == true {
            dependencies.profileReachabilityService.setProfiles([], activeProfileID: nil)
            return
        }
        dependencies.profileReachabilityService.setProfiles(
            connectionController.savedProfiles.filter { $0.resolvedStorageType.supportsRepositoryStorage },
            activeProfileID: connectionState.activeProfile?.id
        )
    }

    // MARK: - Lifecycle

    func setAppActive(_ active: Bool) {
        guard isAppActive != active else { return }
        isAppActive = active
        if active { isPresentationCatchingUp = true }
        dataManager.setAppActive(active)
        peerDeviceService.setActive(active)
        refreshScheduler.setActive(active)
        guard active else { return }
        refreshLocalPhotoAccessIfNeeded()
        scheduleRefresh([.reconcileLocal, .syncRemote, .notifyStructural])
        autoConnectCoordinator.resumeIfPossible()
    }

    func load() {
        connectionController.loadProfiles()
        pushProfilesToReachabilityService()
        scheduleRefresh([.reloadLocal, .notifyStructural])
    }

    func reloadProfiles() {
        connectionController.loadProfiles()
        applyDefaultDataSourceIfNeeded()
        pushProfilesToReachabilityService()
        onChange?(.connection)
    }

    func setLocalLibraryScope(_ scope: HomeLocalLibraryScope, descriptors: [LocalAlbumDescriptor] = []) {
        guard !isExecutionActive,
              !isLocalIndexReloading,
              !isMaintenanceBlocked else { return }
        for descriptor in descriptors {
            albumDisplayCache[descriptor.localIdentifier] = descriptor
        }
        scopeNormalizer.albumNames = albumDisplayCache.mapValues(\.title)
        let normalized = scopeNormalizer.normalize(scope)
        let validationChanged = applySourceValidation(normalized.alert, shouldAlert: true)
        switch scopeController.setActive(normalized.scope, isExecuting: false) {
        case .applied:
            selectionController.clear()
            onChange?(.selection)
            scheduleRefresh([.reloadLocal, .notifyStructural])
        case .noChange:
            if validationChanged { scheduleRefresh([.reloadLocal, .notifyStructural]) }
            if !descriptors.isEmpty {
                onChange?(.selection)
            }
        case .deferred:
            break
        }
    }

    // MARK: - Selection Actions

    func selectionState(forRows rows: [HomeMonthRow], side: SelectionSide) -> HomeSelectionState {
        selectionController.selectionState(forRows: rows, side: side)
    }

    func canSelect(_ side: SelectionSide) -> Bool { selectionController.canSelect(side) }

    func canSelect(_ month: LibraryMonthKey, side: SelectionSide) -> Bool {
        selectionController.canSelect(month, side: side)
    }

    func toggleMonth(_ month: LibraryMonthKey, side: SelectionSide) {
        if selectionController.toggleMonth(month, side: side) {
            onChange?(.selection)
        }
    }

    func toggleYear(sectionIndex: Int, side: SelectionSide) {
        if selectionController.toggleYear(sectionIndex: sectionIndex, side: side) {
            onChange?(.selection)
        }
    }

    func toggleAll(side: SelectionSide) {
        if selectionController.toggleAll(side: side) {
            onChange?(.selection)
        }
    }

    // MARK: - Execution Actions

    fileprivate enum ExecutionDestination: Equatable {
        case storage(profileKey: String, generation: UInt64)
        case peer(ObjectIdentifier)
    }

    struct ExecutionSelection {
        let backup: [LibraryMonthKey]
        let download: [LibraryMonthKey]
        let complement: [LibraryMonthKey]
        fileprivate let destination: ExecutionDestination

        var needsDownload: Bool { !download.isEmpty || !complement.isEmpty }
    }

    func executionSelection() -> ExecutionSelection? {
        guard isSelectable, let destination = executionDestination() else { return nil }
        return revalidate(.init(backup: selection.months(for: .backup), download: selection.months(for: .download),
            complement: selection.months(for: .complement), destination: destination))
    }

    private func executionDestination() -> ExecutionDestination? {
        if let peer = connectionController.peerConnection {
            return peer.isConnected ? .peer(ObjectIdentifier(peer)) : nil
        }
        guard case .connected = connectionState else { return nil }
        let session = dependencies.appSession.snapshot
        guard let profile = session.activeProfile else { return nil }
        return .storage(profileKey: RemoteIndexSyncService.remoteProfileKey(profile), generation: session.generation)
    }

    private func revalidate(_ request: ExecutionSelection) -> ExecutionSelection? {
        guard executionDestination() == request.destination,
              !request.needsDownload || (isRemoteSelectionAllowed && isRemoteReady) else { return nil }
        let live = selection.revalidated(backup: request.backup, download: request.download, complement: request.complement)
        let backup = live.backup.filter { selectionController.rowHasSide($0, .local) }
        let download = live.download.filter { selectionController.rowHasSide($0, .remote) }
        let complement = live.complement.filter { selectionController.rowHasSide($0, .local) && selectionController.rowHasSide($0, .remote) }
        guard !backup.isEmpty || !download.isEmpty || !complement.isEmpty else { return nil }
        return .init(backup: backup, download: download, complement: complement, destination: request.destination)
    }

    func startExecution(_ request: ExecutionSelection, incompletePolicy: IncompleteDownloadPolicy = .skip) {
        guard isSelectable else { return }
        _ = normalizeLocalLibraryScopeIfNeeded(shouldAlert: true)
        guard localDataSourceError == nil else {
            onChange?(.structural)
            return
        }
        guard !rejectIfMaintaining() else { return }
        guard !rejectIfLocalIndexBuilding() else { return }
        guard let live = revalidate(request) else { return }
        executionCoordinator.enter(backup: live.backup, download: live.download, complement: live.complement,
                                   incompletePolicy: incompletePolicy, peer: connectionController.peerConnection)
    }

    func incompleteDownloadItemCount(for request: ExecutionSelection) async throws -> Int {
        guard isSelectable, let live = revalidate(request) else { throw HomeRemoteMonthUnavailable() }
        guard case .storage(let profileKey, _) = live.destination else { return 0 }
        var count = 0
        let query = HomeRemoteMonthQuery(profileKey: profileKey)
        for month in live.download + live.complement {
            guard executionDestination() == live.destination else { throw HomeRemoteMonthUnavailable() }
            count += try await dataManager.remoteOnlyItems(for: month, query: query).lazy.filter(\.isIncomplete).count
        }
        guard executionDestination() == live.destination else { throw HomeRemoteMonthUnavailable() }
        return count
    }

    func pauseExecution() { executionCoordinator.pause() }
    func resumeExecution() { executionCoordinator.resume() }
    func stopExecution() { executionCoordinator.stop() }
    func exitExecution() { executionCoordinator.exit() }

    // MARK: - Connection Actions

    func connectProfile(_ profile: ServerProfileRecord) {
        guard !isExecutionActive else { return }
        guard !rejectIfMaintaining() else { return }
        guard !isBrowserLinkPairingActive, !isBrowserLinkTransportActive else { return }
        guard connectionState.activeProfile?.isBrowserLinkProfile != true else { return }
        connectionController.promptAndConnect(profile: profile)
    }

    func adoptPeer(_ connection: HomePeerConnection) {
        guard canAdoptIncomingPeer else { connection.close(); return }
        configurePeerConnection(connection)
        connectionController.adoptPeer(connection)
    }

    private func configurePeerConnection(_ connection: HomePeerConnection) {
        peerDeviceService.homeConnection = connection
        connection.monthGroupingTimeZone = { [dataManager] in dataManager.monthGroupingTimeZoneForLocalIndex() }
        isAdoptingPeer = true
        defer { isAdoptingPeer = false }
        configurePeerServices(connection)
        connection.onCatalogChanged = { [weak self, weak connection] in
            guard let self, let connection, self.connectionController.peerConnection === connection else { return }
            self.scheduleRefresh(.syncRemote)
        }
        remoteSnapshotRouter.use(connection.catalog.source)
        remoteMonthData = .unavailable
        Task { try? await connection.refreshCatalog() }
    }

    private func ownsPeerServices(_ connection: HomePeerConnection) -> Bool {
        connectionController.peerConnection === connection || peerDeviceService.servingConnection === connection
    }

    private func configurePeerServices(_ connection: HomePeerConnection) {
        connection.transfer.authorizeIncoming = { [weak self, weak connection] offer in
            guard let self, let connection, !self.isMaintenanceBlocked,
                  self.ownsPeerServices(connection) else { return false }
            if connection.isRequestingDownload { return await connection.transfer.photoAccess() }
            return await self.executionCoordinator.acceptIncomingPeer(connection, offer: offer)
        }
        connection.transfer.onIncomingEvent = { [weak self, weak connection] event in
            guard let self, let connection, self.ownsPeerServices(connection) else { return }
            connection.receive(event)
            self.executionCoordinator.handleIncomingPeerEvent(event, from: connection)
        }
        let bridge = PeerPhotoLibraryBridge(photoLibraryService: dependencies.photoLibraryService,
            repository: dependencies.hashIndexRepository,
            fetchAssets: { [dataManager] in await dataManager.fetchAssetsForPeerTransfer(localIdentifiers: $0) })
        let publication = dependencies.peerImportPublication
        let service = PeerLibraryLocalService(bridge: bridge,
            loadAssets: { [dataManager] revision in
                try await dataManager.peerLibraryAssets(since: revision, publication: publication)
            },
            fetchAssets: { [dataManager] in await dataManager.fetchAssetsForPeerTransfer(localIdentifiers: $0) },
            prepareComparison: { [weak self, weak connection] handles in
                guard let self, let connection, self.ownsPeerServices(connection) else {
                    throw PeerLibraryError.disconnected
                }
                try await self.executionCoordinator.performPeerLibraryOperation(connection) {
                    try await self.executionCoordinator.preparePeerComparison(handles: handles.map(Set.init))
                }
            }, export: { [weak self, weak connection] handles, plan in
                guard let self, let connection, self.ownsPeerServices(connection) else {
                    throw PeerLibraryError.disconnected
                }
                try await self.executionCoordinator.exportPeerAssets(handles, to: connection, plan: plan)
            }, remove: { [weak self, weak connection] targets in
                guard let self, let connection, self.ownsPeerServices(connection) else {
                    throw PeerLibraryError.disconnected
                }
                try await self.executionCoordinator.performPeerLibraryOperation(connection) {
                    let handles = targets.map(\.handle)
                    let assets = await self.dataManager.fetchAssetsForPeerTransfer(localIdentifiers: Set(handles))
                    guard assets.count == handles.count else { throw PeerLibraryError.notFound }
                    let expected = Dictionary(uniqueKeysWithValues: targets.map { ($0.handle, $0) })
                    guard assets.allSatisfy({ asset in
                        expected[asset.localIdentifier]?.matches(
                            creationDateMs: LibraryCreationDate.optionalMilliseconds(asset.creationDate),
                            modificationDateMs: LibraryCreationDate.optionalMilliseconds(asset.modificationDate)) == true
                    }) else { throw PeerLibraryError.stale }
                    try Task.checkCancellation()
                    do {
                        try await PHPhotoLibrary.shared().performChanges { PHAssetChangeRequest.deleteAssets(assets as NSArray) }
                    } catch let error as NSError where error.domain == PHPhotosErrorDomain && error.code == PHPhotosError.userCancelled.rawValue {
                        throw CancellationError()
                    }
                    try self.dependencies.hashIndexRepository.deleteIndexEntries(assetIDs: handles)
                    _ = await self.dataManager.refreshLocalIndex(forAssetIDs: Set(handles))
                    connection.localLibraryChanged()
                }
            }, onCatalogClosed: { [dataManager] in
                dataManager.resetPeerLibrary()
            })
        connection.serve(service, changes: [dataManager.peerLibraryChanges, publication.changes])
    }

    func disconnect() {
        guard !isExecutionActive else { return }
        guard !rejectIfMaintaining() else { return }
        let wasBrowserLink = connectionState.activeProfile?.isBrowserLinkProfile == true
        onDisconnecting?()
        if wasBrowserLink {
            connectionController.disconnectBrowserLink()
        } else {
            connectionController.disconnect()
        }
    }

    func connectBrowserLink(
        profile: ServerProfileRecord,
        completion: @escaping (Result<Void, Error>) -> Void
    ) {
        connectionController.connectBrowserLink(profile: profile, completion: completion)
    }

    func cancelBrowserLinkConnection(sessionID: String) {
        connectionController.cancelBrowserLinkConnection(sessionID: sessionID)
    }

    func browserLinkTransportDidClose(message: String) {
        let hadRunningExecution = executionCoordinator.isRunning
        if hadRunningExecution {
            executionCoordinator.failForMissingConnection(message: message)
        }
        setBrowserLinkTransportActive(false)
        if !hadRunningExecution {
            onAlert?(
                String(localized: "common.error"),
                message
            )
        }
    }

    private func rejectIfMaintaining() -> Bool {
        guard isMaintenanceBlocked else { return false }
        onAlert?(
            String(localized: "common.error"),
            String(localized: "home.alert.maintenanceInProgress")
        )
        return true
    }

    private func rejectIfLocalIndexBuilding() -> Bool {
        guard dependencies.localIndexBuildCoordinator.isRunning else { return false }
        onAlert?(
            String(localized: "common.error"),
            String(localized: "home.alert.localIndexBuildInProgress")
        )
        return true
    }

    func requestLocalPhotoAccessIfNeeded() {
        Task { @MainActor [weak self] in
            guard let self else { return }

            let access = LocalPhotoAccessState(authorizationStatus: self.photoAccessGate.currentSystemAuthorizationStatus())
            switch access {
            case .authorized:
                self.scheduleRefresh([.reloadLocal, .notifyStructural])
            case .notDetermined:
                _ = await self.photoAccessGate.requestAuthorization()
                guard !Task.isCancelled else { return }
                // Begin-time .structural lets the overlay show its scanning state during the first index load.
                self.scheduleRefresh([.reloadLocal, .notifyStructural])
            case .denied:
                break
            }
        }
    }

    func refreshLocalPhotoAccessIfNeeded() {
        applyDefaultDataSourceIfNeeded()
        let scopeChanged = normalizeLocalLibraryScopeIfNeeded(shouldAlert: true)
        let accessChanged = photoAccessGate.hasSystemStateDiverged()
        let timeZoneChanged = dataManager.monthGroupingTimeZoneForLocalIndex() != .frozenCurrent()
        if scopeChanged || accessChanged || timeZoneChanged {
            scheduleRefresh([.reloadLocal, .notifyStructural])
        }
        connectionController.refreshRemoteIndexIfNeeded()
    }

    // MARK: - Derived State

    func intent(for month: LibraryMonthKey) -> MonthIntent? {
        executionState?.intent(for: month) ?? selection.intent(for: month)
    }

    func progressPercent(for month: LibraryMonthKey) -> Double? {
        let row = sectionBuilder.committedRow(for: month)
        let monthIntent = intent(for: month)
        let matched = row?.local?.backedUpCount ?? 0

        if let exec = executionState {
            return exec.progressPercent(for: month, row: row, intent: monthIntent, matchedCount: matched)
        }

        return HomeProgressCalculator.basePercent(
            row: row,
            intent: monthIntent,
            matchedCount: matched
        )
    }

    // MARK: - Change Handlers

    private func handleDataChange(_ months: Set<LibraryMonthKey>) {
        guard isAppActive, !isPresentationCatchingUp else { return }
        // Execution-deferred reloads still allow incremental presentation until a full reload is queued.
        guard !refreshScheduler.isReloadUnderway else { return }
        if normalizeLocalLibraryScopeIfNeeded(shouldAlert: true) {
            scheduleRefresh([.reloadLocal, .notifyStructural])
            return
        }

        let previousMonths = Set(sectionBuilder.rowLookup.keys)
        sectionBuilder.rebuildAll()
        let currentMonths = Set(sectionBuilder.rowLookup.keys)

        let selectionChanged = reconcileSelectionToVisibleSides()

        // A side eviction that keeps the month key (survives via the opposite side) leaves the key set
        // unchanged but trims the selection; emit .structural so the action panel and top toggles re-render
        // (the .data path refreshes neither).
        if previousMonths != currentMonths || selectionChanged || dataManager.needsLocalIndexReload {
            onChange?(.structural)
        } else {
            onChange?(.data(months))
        }
    }

    // Trim each selection side to months that still carry that side's summary, so a month surviving via the
    // opposite side can't keep a stale local/remote selection (which would execute as no-op backup/download).
    @discardableResult
    private func reconcileSelectionToVisibleSides() -> Bool {
        var localMonths = Set<LibraryMonthKey>()
        let reconcileRemote = isRemoteReady
        var remoteMonths = reconcileRemote ? Set<LibraryMonthKey>() : selection.remoteMonths
        for month in sectionBuilder.rowLookup.keys {
            guard let row = sectionBuilder.committedRow(for: month) else { continue }
            if row.local != nil { localMonths.insert(month) }
            if reconcileRemote, row.remote != nil { remoteMonths.insert(month) }
        }
        return selectionController.intersect(localMonths: localMonths, remoteMonths: remoteMonths)
    }

    private func handleFileSizeChange(_ months: Set<LibraryMonthKey>) {
        guard isAppActive, !isPresentationCatchingUp else { return }
        guard !refreshScheduler.isReloadUnderway else { return }
        let changed = sectionBuilder.refreshFileSizeRows(for: months)
        guard !changed.isEmpty else { return }
        onChange?(.fileSizes(changed))
    }

    private func handleExecutionChange() {
        pipBridge.observeStateChange()

        let isNowActive = executionCoordinator.isActive
        if executionCoordinator.phase != .uploading, !uploadMonthSummaries.isEmpty {
            uploadMonthSummaries.removeAll()
            scheduleRefresh(.syncRemote)
        }
        homeLog.info("[HomeSync] handleExecutionChange: active=\(isNowActive), wasActive=\(self.wasExecutionActive)")

        if wasExecutionActive && !isNowActive {
            // Execution ended
            connectionController.reconcilePeerConnection()
            selectionController.clear()
            wasExecutionActive = false
            applyDefaultDataSourceIfNeeded()
            let allPrevious = Set(lastMonthPhases.keys)
            lastMonthPhases.removeAll()

            applyDeferredScopeNormalizationIfNeeded(shouldAlert: true)
            refreshScheduler.resumeIfPossible()

            scheduleRefresh([.reloadLocal, .syncRemote, .notifyStructural])

            onChange?(.execution(allPrevious))
            return
        }

        if !wasExecutionActive && isNowActive {
            wasExecutionActive = true
        }

        guard isAppActive, !isPresentationCatchingUp else {
            _ = executionCoordinator.consumePendingDataChangedMonths()
            lastMonthPhases = executionCoordinator.currentState?.monthPlans.mapValues(\.phase) ?? [:]
            return
        }

        // Compute which months actually need UI update:
        // - months whose phase changed
        // - months that are active (progress bar updates)
        var changedMonths = executionCoordinator.consumePendingDataChangedMonths()
        if let state = executionCoordinator.currentState {
            for (month, plan) in state.monthPlans {
                if lastMonthPhases[month] != plan.phase || plan.isActive {
                    changedMonths.insert(month)
                }
            }
            // Months removed from execution
            for month in lastMonthPhases.keys where state.monthPlans[month] == nil {
                changedMonths.insert(month)
            }
            lastMonthPhases = state.monthPlans.mapValues(\.phase)

            sectionBuilder.updateRowsAndRebuild(for: changedMonths)
        }

        onChange?(.execution(changedMonths))
    }

    private func handleRuntimeExecutionLifecycleChange() {
        dependencies.localIndexBuildCoordinator.handleExecutionLifecycleChange()
        guard !dependencies.appRuntimeFlags.isExecuting else {
            onChange?(.structural)
            return
        }
        connectionController.reconcilePeerConnection()
        guard !executionCoordinator.isActive, !wasExecutionActive else { return }
        applyDefaultDataSourceIfNeeded()
        refreshScheduler.resumeIfPossible()
        onChange?(.structural)
    }

    private func handleConnectionChange() {
        peerDeviceService.refreshAdvertising()
        let stateDesc: String
        switch connectionState {
        case .connected: stateDesc = "connected"
        case .connecting: stateDesc = "connecting"
        case .disconnected: stateDesc = "disconnected"
        case .peer: stateDesc = "peer"
        }
        homeLog.info("[HomeSync] handleConnectionChange: state=\(stateDesc)")
        pushProfilesToReachabilityService()
        if let peer = connectionController.peerConnection {
            remoteSnapshotRouter.use(peer.catalog.source)
            if !peer.isConnected { remoteMonthData = .unavailable }
            else if !peer.isReady, remoteMonthData == .peer(id: ObjectIdentifier(peer), current: true) {
                remoteMonthData = .peer(id: ObjectIdentifier(peer), current: false)
            }
        } else { remoteSnapshotRouter.use(nil) }

        if !connectionState.isConnecting { applyDefaultDataSourceIfNeeded() }

        if case .disconnected = connectionState, executionCoordinator.isActive {
            executionCoordinator.failForMissingConnection()
        }

        if connectionController.peerConnection != nil {
            if !executionCoordinator.isActive { scheduleRefresh([.syncRemote, .notifyConnection]) }
            onChange?(.connection)
            return
        }
        selectionController.clear()

        switch connectionState {
        case .connecting:
            // Don't sync remote during connecting — reloadRemoteIndex is still rebuilding
            // the shared snapshotCache. A sync here with hasActiveConnection=false would clear
            // the remote engine and record a stale revision, causing the subsequent .connected
            // refresh to get an empty delta.
            remoteMonthData = .unavailable
            scheduleRefresh([.notifyConnection])
        case .connected, .disconnected, .peer:
            // Pure remote sync; bg-backup fingerprint/remote pickup is owned by the foreground-activation handler.
            scheduleRefresh([.syncRemote, .notifyConnection])
        }
    }

    // MARK: - Data Refresh

    private func applyDefaultDataSourceIfNeeded() {
        guard !isExecutionActive, !isMaintenanceBlocked, !isAdoptingPeer,
              let source = defaultSourceTracker.changedSource(profile: dependencies.appSession.activeProfile) else { return }
        for album in source.albums {
            albumDisplayCache[album.id] = LocalAlbumDescriptor(localIdentifier: album.id, title: album.name, assetCount: 0, thumbnailAssetIdentifier: nil)
        }
        scopeNormalizer.albumNames = albumDisplayCache.mapValues(\.title)
        // A changed default supersedes normalization queued for the previous source.
        _ = scopeController.resumeFromDeferred()
        let result = scopeNormalizer.normalize(source.scope)
        let validationChanged = applySourceValidation(result.alert, shouldAlert: true)
        let changed = scopeController.setActive(result.scope, isExecuting: false)
        if changed == .applied || validationChanged {
            selectionController.clear()
            scheduleRefresh([.reloadLocal, .notifyStructural])
        }
    }

    private func syncRemoteDataIfNeeded() async -> HomeRefreshScheduler.RemoteRefreshResult {
        guard !connectionState.isConnecting else { return .init() }
        let previousMonthData = remoteMonthData
        if let peer = connectionController.peerConnection {
            let snapshot = peer.catalog.snapshot()
            let hasPeerMonths = peer.isConnected && snapshot.monthSummaries != nil
            var changedMonths = await dataManager.syncRemoteSnapshotOnProcessingQueue(
                state: snapshot, hasActiveConnection: hasPeerMonths,
                peerCatalog: peer.catalog)
            if connectionController.peerConnection === peer {
                changedMonths.formUnion(sectionBuilder.setUploadSummaries([:]))
                if !peer.isConnected || !hasPeerMonths { remoteMonthData = .unavailable }
                else {
                    let current = peer.isReady && snapshot.isAuthoritative && snapshot.revision == peer.catalog.currentRevision()
                    remoteMonthData = .peer(id: ObjectIdentifier(peer), current: current)
                }
            }
            return .init(changedMonths: changedMonths, readinessChanged: remoteMonthData != previousMonthData)
        }
        let start = CFAbsoluteTimeGetCurrent()
        let sessionGeneration = dependencies.appSession.snapshot.generation
        let active = connectionState.isConnected
        let activeProfileIdentity = connectionState.activeProfile?.runtimeConnectionIdentity
        let profileKey = connectionState.activeProfile.map(RemoteIndexSyncService.remoteProfileKey)
        let revision = dataManager.remoteSnapshotRevisionForQuery(hasActiveConnection: active, profileKey: profileKey)
        let snapshotState = dependencies.backupCoordinator.currentRemoteSnapshotState(
            since: revision
        )
        let uploadSummaries = uploadMonthSummaries
        var changedMonths = await dataManager.syncRemoteSnapshotOnProcessingQueue(state: snapshotState, hasActiveConnection: active)
        // Only mark ready if this sync still matches the live connection — a switch may have landed
        // mid-await, and a stale prior-connection sync must not lift the overlay over the new remote.
        if connectionController.peerConnection == nil,
           dependencies.appSession.snapshot.generation == sessionGeneration,
           connectionState.isConnected == active, connectionState.activeProfile?.runtimeConnectionIdentity == activeProfileIdentity {
            let ownsSnapshot = active && snapshotState.profileKey == profileKey
            changedMonths.formUnion(sectionBuilder.setUploadSummaries(ownsSnapshot ? uploadSummaries : [:]))
            remoteMonthData = ownsSnapshot && snapshotState.isAuthoritative
                && !dependencies.backupCoordinator.remoteSnapshotRequiresReconciliation
                ? .storage(generation: sessionGeneration) : .unavailable
        }
        let elapsed = CFAbsoluteTimeGetCurrent() - start
        homeLog.info("[HomeSync] syncRemoteDataIfNeeded: revision=\(revision.map { String($0) } ?? "nil"), connected=\(active), deltaMonths=\(snapshotState.monthDeltas.count), \(String(format: "%.3f", elapsed))s")
        return .init(changedMonths: changedMonths, readinessChanged: remoteMonthData != previousMonthData)
    }

    @discardableResult
    private func refreshLocalPhotoAccessState() -> Bool {
        photoAccessGate.refresh()
    }

    @discardableResult
    private func normalizeLocalLibraryScopeIfNeeded(shouldAlert: Bool) -> Bool {
        guard !isExecutionActive else {
            // Re-run scope normalization after the frozen execution window closes.
            scopeController.requestPostExecutionRenormalization()
            return false
        }

        if scopeController.pendingScope != nil {
            return applyDeferredScopeNormalizationIfNeeded(shouldAlert: shouldAlert)
        }

        let result = scopeNormalizer.normalize(scopeController.activeScope)
        let changed = scopeController.setActiveFromNormalize(result.scope)
        let validationChanged = applySourceValidation(result.alert, shouldAlert: shouldAlert)
        if changed {
            selectionController.clear()
        }
        return changed || validationChanged
    }

    @discardableResult
    private func applyDeferredScopeNormalizationIfNeeded(shouldAlert: Bool) -> Bool {
        guard let pendingScope = scopeController.resumeFromDeferred() else { return false }
        let normalized = scopeNormalizer.normalize(pendingScope)
        let changed = scopeController.setActiveFromNormalize(normalized.scope)
        let validationChanged = applySourceValidation(normalized.alert, shouldAlert: shouldAlert)
        if changed {
            selectionController.clear()
        }
        return changed || validationChanged
    }

    private func applySourceValidation(_ error: LocalDataSourceError?, shouldAlert: Bool) -> Bool {
        let changed = localDataSourceError != error
        localDataSourceError = error
        if error != nil { selectionController.clear() }
        if shouldAlert, let error { scopeNormalizer.emitAlertIfNotDebounced(error) }
        return changed
    }

    private var isLocalIndexReloadBlocked: Bool {
        isExecutionActive || isMaintenanceBlocked
    }

    private func scheduleRefresh(_ work: HomeRefreshScheduler.Work) {
        refreshScheduler.enqueue(work)
        if work.contains(.reloadLocal) { onChange?(.structural) }
    }
}
