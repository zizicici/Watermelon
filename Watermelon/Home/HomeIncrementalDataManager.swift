import Foundation
@preconcurrency import Photos

struct HomeLocalIndexReadError: LocalizedError {
    var errorDescription: String? { String(localized: "home.localIndex.error.title") }
}

struct HomeRemoteMonthUnavailable: LocalizedError {
    var errorDescription: String? { String(localized: "home.overlay.scanningIndex") }
}

struct HomeRemoteMonthQuery: Sendable {
    let profileKey: String
    var allowsLastConfirmed = false
}

@MainActor
final class HomeIncrementalDataManager: NSObject, PHPhotoLibraryChangeObserver {
    struct Hooks {
        let remoteMonthSnapshot: @Sendable (LibraryMonthKey) -> RemoteLibraryMonthSnapshot?
        let currentScope: @MainActor () -> HomeLocalLibraryScope
    }

    private nonisolated let processingWorker: HomeDataProcessingWorker
    let fileSizeCoordinator: HomeFileSizeScanCoordinator
    nonisolated let browserLocalSeedChanges = ChangeSignal<Void>()
    nonisolated var peerLibraryChanges: ChangeSignal<Void> { processingWorker.peerLibraryChanges }
    private let hooks: Hooks
    private var sizeChangeObserver: UUID?

    private var isObservingPhotoLibrary = false
    private var cachedMonthGroupingTimeZone: MonthGroupingTimeZonePreference = .frozenCurrent()
    private(set) var needsLocalIndexReload = true

    var onReloadNeeded: (() -> Void)?
    var onMonthsChanged: ((Set<LibraryMonthKey>) -> Void)?
    var onFingerprintValidationNeeded: ((Set<String>) -> Void)?

    init(
        photoLibraryService: PhotoLibraryService,
        contentHashIndexRepository: ContentHashIndexRepository,
        hooks: Hooks,
        fetchLocalLibrary: (@Sendable (PhotoLibraryQuery) -> HomeDataProcessingWorker.LocalLibraryInput?)? = nil
    ) {
        let worker = HomeDataProcessingWorker(
            photoLibraryService: photoLibraryService,
            contentHashIndexRepository: contentHashIndexRepository,
            remoteMonthSnapshot: hooks.remoteMonthSnapshot,
            fetchLocalLibrary: fetchLocalLibrary
        )
        self.processingWorker = worker
        self.fileSizeCoordinator = HomeFileSizeScanCoordinator(
            worker: worker,
            contentHashIndexRepository: contentHashIndexRepository
        )
        self.hooks = hooks
        super.init()
        sizeChangeObserver = fileSizeCoordinator.persistedSizeChanges.addObserver { worker.peerLibrarySizesChanged($0) }
    }

    deinit {
        if let sizeChangeObserver { fileSizeCoordinator.persistedSizeChanges.removeObserver(sizeChangeObserver) }
    }

    func setAppActive(_ active: Bool) {
        processingWorker.setAppActive(active)
        fileSizeCoordinator.setActive(active)
    }

    func remoteSnapshotRevisionForQuery(hasActiveConnection: Bool, profileKey: String?) -> UInt64? {
        processingWorker.remoteSnapshotRevisionForQuery(hasActiveConnection: hasActiveConnection, profileKey: profileKey)
    }

    func monthGroupingTimeZoneForLocalIndex() -> MonthGroupingTimeZonePreference {
        cachedMonthGroupingTimeZone
    }

    func fetchAssetsForPeerTransfer(localIdentifiers: Set<String>) async -> [PHAsset] {
        await processingWorker.fetchAssetsForPeerTransfer(localIdentifiers: localIdentifiers)
    }

    func allAccessibleAssetIDs() async -> Set<String> {
        await processingWorker.allAccessibleAssetIDs()
    }

    func beginPeerImportIndexCheck() async -> HomeDataProcessingWorker.PeerImportIndexInput? {
        registerPhotoLibraryObserverIfNeeded()
        return await processingWorker.beginPeerImportIndexCheck()
    }

    func finishPeerImportIndexCheck(_ input: HomeDataProcessingWorker.PeerImportIndexInput, prepared: Bool) async {
        await processingWorker.finishPeerImportIndexCheck(input, prepared: prepared)
    }

    func peerLibraryAssets(since revision: UUID?, publication: PeerImportPublication) async throws -> PeerLibraryLocalService.AssetUpdate {
        registerPhotoLibraryObserverIfNeeded()
        return try await processingWorker.peerLibraryAssets(since: revision, publication: publication)
    }

    func peerDownloadMatches(_ handles: [String], in view: PeerLibraryCatalog.View) async throws -> Set<String> {
        try await processingWorker.peerDownloadMatches(handles, in: view)
    }

    func peerUploadMatches(_ identifiers: [String], in view: PeerLibraryCatalog.View) async throws -> Set<String> {
        try await processingWorker.peerUploadMatches(identifiers, in: view)
    }

    nonisolated func resetPeerLibrary() {
        processingWorker.resetPeerLibrary()
    }

    nonisolated func localIdentifierForCurrentBytes(_ fingerprint: Data, month: LibraryMonthKey,
                                                  timeZone: MonthGroupingTimeZonePreference) -> String? {
        processingWorker.localIdentifierForCurrentBytes(fingerprint, month: month, timeZone: timeZone)
    }

    func localIdentifiersByMonth(for fingerprints: Set<Data>, timeZone: MonthGroupingTimeZonePreference) async -> [LibraryMonthKey: [Data: String]] {
        await processingWorker.localIdentifiersByMonth(for: fingerprints, timeZone: timeZone)
    }

    func browserLocalSeed(expectedScope: HomeLocalLibraryScope) async -> HomeBrowserLocalSeed? {
        let result = await processingWorker.refreshLocalIndex(
            forAssetIDs: [], expectedScope: expectedScope, allowFullReload: false
        )
        applyRefreshResult(result)
        if !result.changedMonths.isEmpty { onMonthsChanged?(result.changedMonths) }
        return await processingWorker.browserLocalSeed(expectedScope: expectedScope)
    }

    func browserFileSizes(for identifiers: Set<String>) async -> [String: Int64] {
        await processingWorker.browserFileSizes(for: identifiers)
    }

    func reloadLocalIndex() async {
        let result = await processingWorker.reloadLocalIndex(scope: hooks.currentScope())
        applyLoadResult(result)
    }

    @discardableResult
    func refreshLocalIndex(forAssetIDs assetIDs: Set<String>, allowFullReload: Bool = true) async -> Set<LibraryMonthKey> {
        let result = await processingWorker.refreshLocalIndex(
            forAssetIDs: assetIDs,
            expectedScope: hooks.currentScope(),
            allowFullReload: allowFullReload
        )
        applyRefreshResult(result)
        return result.changedMonths
    }

    private func applyRefreshResult(_ result: HomeLocalIndexRefreshResult) {
        switch result {
        case .requiresReload:
            needsLocalIndexReload = true
            onReloadNeeded?()
        case .failed:
            localIndexReadFailed()
        case .reloaded(let load):
            applyLoadResult(load)
        case .incremental(let changedMonths, let membershipChangedMonths):
            if !changedMonths.isEmpty { notifyBrowserLocalSeedChanged() }
            fileSizeCoordinator.enqueueRescan(for: membershipChangedMonths)
        }
    }

    @discardableResult
    func syncRemoteSnapshotOnProcessingQueue(
        state: RemoteLibrarySnapshotState,
        hasActiveConnection: Bool,
        peerCatalog: PeerLibraryCatalog? = nil
    ) async -> Set<LibraryMonthKey> {
        await processingWorker.syncRemoteSnapshot(
            state: state,
            hasActiveConnection: hasActiveConnection,
            peerCatalog: peerCatalog
        )
    }

    func monthRow(for month: LibraryMonthKey) -> HomeMonthRow {
        processingWorker.monthRow(for: month)
    }

    func allMonthRows() -> [LibraryMonthKey: HomeMonthRow] {
        processingWorker.allMonthRows()
    }

    func localAssetIDs(for month: LibraryMonthKey) -> Set<String> {
        processingWorker.localAssetIDs(for: month, expectedScope: hooks.currentScope())
    }

    func remoteOnlyItems(for month: LibraryMonthKey, query: HomeRemoteMonthQuery) async throws -> [RemoteAlbumItem] {
        let scope = hooks.currentScope()
        let months = await refreshLocalIndex(forAssetIDs: [])
        if !months.isEmpty { onMonthsChanged?(months) }
        guard !needsLocalIndexReload, hooks.currentScope() == scope else { throw HomeLocalIndexReadError() }
        try Task.checkCancellation()
        return try await processingWorker.remoteOnlyItems(for: month, expectedScope: scope, query: query)
    }

    nonisolated func photoLibraryDidChange(_ changeInstance: PHChange) {
        processingWorker.handlePhotoLibraryChange(changeInstance) { [weak self] result in
            MainActor.assumeIsolated {
                guard let self else { return }
                if result.readFailed { self.localIndexReadFailed() }
                else { self.notifyBrowserLocalSeedChanged() }
                if result.requiresReload {
                    self.needsLocalIndexReload = true
                    self.onReloadNeeded?()
                }
                if !result.changedMonths.isEmpty {
                    self.fileSizeCoordinator.enqueueRescan(for: result.changedMonths)
                    self.onMonthsChanged?(result.changedMonths)
                }
                if !result.fingerprintValidationAssetIDs.isEmpty {
                    self.onFingerprintValidationNeeded?(result.fingerprintValidationAssetIDs)
                }
            }
        }
    }

    private func applyLoadResult(_ result: HomeDataLoadResult) {
        guard !result.readFailed else {
            localIndexReadFailed()
            return
        }
        needsLocalIndexReload = false
        if let monthGroupingTimeZone = result.monthGroupingTimeZone {
            cachedMonthGroupingTimeZone = monthGroupingTimeZone
        }
        if result.isAuthorized {
            registerPhotoLibraryObserverIfNeeded()
            fileSizeCoordinator.startFullScan()
        } else {
            processingWorker.resetPeerLibrary(photoAccessLost: true)
            unregisterPhotoLibraryObserverIfNeeded()
            fileSizeCoordinator.reset()
        }
        if !result.fingerprintValidationAssetIDs.isEmpty {
            onFingerprintValidationNeeded?(result.fingerprintValidationAssetIDs)
        }
        notifyBrowserLocalSeedChanged()
    }

    private func localIndexReadFailed() {
        needsLocalIndexReload = true
        fileSizeCoordinator.reset()
        notifyBrowserLocalSeedChanged()
    }

    private func notifyBrowserLocalSeedChanged() {
        browserLocalSeedChanges.publish()
    }

    private func registerPhotoLibraryObserverIfNeeded() {
        guard !isObservingPhotoLibrary else { return }
        PHPhotoLibrary.shared().register(self)
        isObservingPhotoLibrary = true
    }

    private func unregisterPhotoLibraryObserverIfNeeded() {
        guard isObservingPhotoLibrary else { return }
        PHPhotoLibrary.shared().unregisterChangeObserver(self)
        isObservingPhotoLibrary = false
    }
}

#if DEBUG
extension HomeIncrementalDataManager {
    var _testIsObservingPhotoLibrary: Bool { isObservingPhotoLibrary }
}
#endif
