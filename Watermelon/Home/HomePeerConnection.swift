import Combine
import UIKit

@MainActor
final class HomePeerConnection {
    private static let clientCatalogRefreshInterval: Duration = .seconds(1)

    let model: PeerDiscoveryModel
    let transfer: PeerTransferController
    let id: String
    private let peerName: String
    var name: String { profile?.name ?? peerName }
    var profile: ServerProfileRecord?
    let catalog: PeerLibraryCatalog
    let library: PeerLibraryController
    var isReady: Bool { model.connected && catalog.isCurrent }
    private(set) var libraryError: String?
    var monthGroupingTimeZone: () -> MonthGroupingTimeZonePreference = { .frozenCurrent() }
    var onStateChanged: (() -> Void)?
    var onCatalogChanged: (() -> Void)?
    var onClose: (() -> Void)?
    private var observations = Set<AnyCancellable>()
    private var reconnectTask: Task<Void, Error>?
    private var automaticReconnectSuppressed = false
    @MainActor private final class CatalogRefresh {
        let task: Task<Void, Error>
        var waiters: [UUID: CheckedContinuation<Void, Error>] = [:]
        var automaticRequested = false
        init(task: Task<Void, Error>) { self.task = task }
    }
    private var refreshTask: CatalogRefresh?
    private var scheduledCatalogRefresh: Task<Void, Never>?
    private var lastCatalogRefreshAt: ContinuousClock.Instant?
    private var connectionGeneration = UUID()
    private var libraryGeneration = UUID()
    private var localService: PeerLibraryLocalService?
    private var sourceObservers: [(ChangeSignal<Void>, UUID)] = []
    private var invalidationTask: Task<Void, Never>?
    private var needsLocalInvalidation = false
    private var notificationTask: Task<Void, Never>?
    private var needsLibraryNotification = false
    private var closed = false
    var isClosed: Bool { closed }
    private(set) var isRequestingDownload = false
    private var downloadProgress: ((Int) -> Void)?
    private var pendingDownload: (sessionID: UUID, id: UUID, handles: [String], offset: Int, completed: Int)?
    private var comparedRemoteSession: UUID?
    private var exportActivityBytes: PeerTransferController.ByteProgress?
    private var exportActivityItems = 0
    private(set) var isUploading = false
    var isConnected: Bool { !closed && model.connected }

    func requireTransferSession() async throws -> UUID {
        try await ensureConnected()
        guard let sessionID = transfer.sessionID else { throw PeerTransferError.disconnected }
        return sessionID
    }

    func validateTransferSession(_ sessionID: UUID) throws {
        try Task.checkCancellation()
        guard isConnected, transfer.available, transfer.sessionID == sessionID else { throw PeerTransferError.disconnected }
    }

    func prepareRemoteComparison(in sessionID: UUID) async throws {
        try validateTransferSession(sessionID)
        if comparedRemoteSession == sessionID {
            try await refreshCatalogIfNeeded()
        } else {
            try await library.prepareComparison()
            try validateTransferSession(sessionID)
            try await refreshCatalog()
            try validateTransferSession(sessionID)
            comparedRemoteSession = sessionID
        }
    }

    func prepareRemoteDownload(_ handles: [String], in sessionID: UUID) async throws -> PeerLibraryCatalog.View {
        try validateTransferSession(sessionID)
        try await refreshCatalogIfNeeded()
        guard let view = catalog.currentView() else { throw PeerLibraryError.stale }
        let pending = handles.filter { view.asset(for: $0)?.indexState == .pending }
        if !pending.isEmpty {
            try await library.prepareComparison(handles: pending)
            try validateTransferSession(sessionID)
            try await refreshCatalog()
        }
        try validateTransferSession(sessionID)
        guard let refreshed = catalog.currentView(),
              handles.allSatisfy({ refreshed.asset(for: $0)?.indexState == .ready }) else {
            throw PeerLibraryError.stale
        }
        return refreshed
    }

    func upload(identifiers: [String], allowNetworkAccess: Bool, in sessionID: UUID) async throws {
        try validateTransferSession(sessionID)
        guard !isUploading else { throw PeerTransferError.busy }
        isUploading = true
        if isConnected, !catalog.isCurrent { onStateChanged?() }
        defer {
            isUploading = false
            if isConnected, !catalog.isCurrent { onStateChanged?() }
        }
        do {
            do { try await transfer.runOutgoing(identifiers: identifiers, allowNetworkAccess: allowNetworkAccess) }
            catch PeerTransferError.selectionChanged {
                try validateTransferSession(sessionID)
                try await transfer.discardOutgoing()
                try validateTransferSession(sessionID)
                try await transfer.runOutgoing(identifiers: identifiers, allowNetworkAccess: allowNetworkAccess)
            }
        } catch { await transfer.awaitDrain(); throw error }
    }

    func download(handles: [String], in sessionID: UUID, planID: UUID = UUID(), onProgress: ((Int) -> Void)? = nil) async throws {
        guard !isRequestingDownload else { throw PeerLibraryError.busy }
        isRequestingDownload = true
        defer { isRequestingDownload = false; downloadProgress = nil }
        try validateTransferSession(sessionID)
        if pendingDownload?.sessionID != sessionID || pendingDownload?.id != planID || pendingDownload?.handles != handles {
            pendingDownload = (sessionID, planID, handles, 0, 0)
        }
        let startOffset = pendingDownload?.offset ?? 0
        downloadProgress = onProgress
        onProgress?(pendingDownload?.completed ?? startOffset)
        exportActivityBytes = nil
        exportActivityItems = 0
        do {
            for offset in stride(from: startOffset, to: handles.count, by: PeerLibraryProtocol.maximumMutationHandles) {
                try validateTransferSession(sessionID)
                try await library.requestExport(Array(handles[offset..<min(handles.count, offset + PeerLibraryProtocol.maximumMutationHandles)]),
                    plan: .init(id: planID, offset: offset))
                let completed = min(handles.count, offset + PeerLibraryProtocol.maximumMutationHandles)
                pendingDownload?.offset = completed
                reportDownloadProgress(completed)
            }
            pendingDownload = nil
        } catch {
            await transfer.awaitDrain()
            throw error
        }
    }

    func receive(_ event: PeerTransferController.IncomingEvent) {
        guard isRequestingDownload else { return }
        switch event {
        case .started:
            exportActivityBytes = nil
            exportActivityItems = 0
            library.recordExportActivity()
        case .progress(let snapshot), .completed(let snapshot):
            if let bytes = snapshot.byteProgress {
                if bytes.attemptID != exportActivityBytes?.attemptID || bytes.transferredBytes > (exportActivityBytes?.transferredBytes ?? 0) {
                    if bytes.transferredBytes > 0 { library.recordExportActivity() }
                    exportActivityBytes = bytes
                }
            }
            if snapshot.completedItems > exportActivityItems {
                exportActivityItems = snapshot.completedItems
                library.recordExportActivity()
            }
            reportDownloadProgress((pendingDownload?.offset ?? 0) + snapshot.completedItems)
        default: break
        }
    }

    private func reportDownloadProgress(_ count: Int) {
        guard var plan = pendingDownload else { return }
        plan.completed = min(plan.handles.count, max(plan.completed, count))
        pendingDownload = plan
        downloadProgress?(plan.completed)
    }

    func remoteHandles(for items: [MediaBrowserItem]) throws -> [String] {
        guard let view = catalog.view(), catalog.isCurrent else { throw PeerLibraryError.stale }
        var result = Set<String>()
        for item in items {
            if case .remoteLibrary(let owner, let handle) = item.id {
                guard owner == catalog.owner, let asset = view.asset(for: handle) else {
                    throw PeerLibraryError.stale
                }
                if case .remote(let reference, _) = item.backing,
                   reference.libraryAssetRevision != nil, reference.libraryAssetRevision != view.assetRevision(for: handle) {
                    guard let fingerprint = item.fingerprint,
                          asset.fingerprintHex == fingerprint.hexString else {
                        throw PeerLibraryError.stale
                    }
                }
                result.insert(handle)
            } else if let fingerprint = item.fingerprint {
                let matches = view.handles(for: fingerprint, inMonthOf: item.creationDateMs)
                guard !matches.isEmpty else { throw PeerLibraryError.notFound }
                result.formUnion(matches)
            } else { throw PeerLibraryError.notFound }
        }
        return result.sorted()
    }

    struct DeletionPlan {
        fileprivate let handlesByItem: [MediaBrowserItemID: String]
        fileprivate let targets: [String: PeerLibraryProtocol.Asset]
        var count: Int { targets.count }
    }

    func canDelete(_ item: MediaBrowserItem) -> Bool {
        guard let view = catalog.currentView() else { return false }
        return deletionTarget(for: item, in: view) != nil
    }

    private func deletionTarget(for item: MediaBrowserItem, in view: PeerLibraryCatalog.View) -> PeerLibraryProtocol.Asset? {
        switch item.backing {
        case .local(let local, _):
            guard let fingerprint = local.fingerprint else { return nil }
            var match: PeerLibraryProtocol.Asset?
            for handle in view.handles(for: fingerprint) {
                guard let asset = view.asset(for: handle), asset.creationDateMs == item.creationDateMs else { continue }
                guard match == nil else { return nil }
                match = asset
            }
            return match
        case .remote(let reference, _):
            guard let asset = PeerLibraryMediaSource.resolveAsset(for: item, view: view, owner: catalog.owner),
                  asset.creationDateMs == reference.libraryAssetCreationDateMs,
                  asset.modificationDateMs == reference.libraryAssetModificationDateMs else { return nil }
            return asset
        }
    }

    func prepareDeletion(for items: [MediaBrowserItem], localCreationDates: [String: Int64]) async throws -> DeletionPlan {
        try await refreshCatalog()
        guard let view = catalog.currentView() else { throw PeerLibraryError.stale }
        var handlesByItem: [MediaBrowserItemID: String] = [:]
        var targets: [String: PeerLibraryProtocol.Asset] = [:]
        for item in items {
            if case .local(let local, _) = item.backing, localCreationDates[local.identifier] != item.creationDateMs {
                throw PeerLibraryError.stale
            }
            guard let asset = deletionTarget(for: item, in: view) else { throw PeerLibraryError.notFound }
            targets[asset.handle] = asset
            handlesByItem[item.id] = asset.handle
        }
        return DeletionPlan(handlesByItem: handlesByItem, targets: targets)
    }

    func delete(_ plan: DeletionPlan, for items: [MediaBrowserItem], onWaitingForConfirmation: (Bool) -> Void) async throws {
        let handles = Set(items.compactMap { plan.handlesByItem[$0.id] }).sorted()
        guard !handles.isEmpty else { return }
        try await refreshCatalogIfNeeded()
        guard let view = catalog.currentView() else { throw PeerLibraryError.stale }
        let targets = try handles.map { handle in
            guard let asset = plan.targets[handle], view.asset(for: handle) == asset else { throw PeerLibraryError.stale }
            return PeerLibraryProtocol.DeleteTarget(handle: handle, creationDateMs: asset.creationDateMs,
                modificationDateMs: asset.modificationDateMs)
        }
        do {
            onWaitingForConfirmation(true)
            defer { onWaitingForConfirmation(false) }
            try await library.delete(targets)
        }
        try await refreshCatalog()
    }

    init(model: PeerDiscoveryModel, peer: PeerDeviceAuthenticatedPeer, name: String, servingOnly: Bool = false) {
        self.model = model
        self.transfer = model.transfer!
        self.library = model.library!
        self.id = peer.id
        self.peerName = name
        catalog = PeerLibraryCatalog(peerID: peer.id)
        model.handoffToHome()
        model.onConnected = nil
        model.acceptPeer = nil
        model.shouldAcceptIncoming = { [weak self] in
            self?.closed == false && UIApplication.shared.applicationState == .active
        }
        library.onInvalidated = { [weak self] in
            if !servingOnly { self?.requestCatalogRefresh() }
        }
        model.$connected.combineLatest(model.$connecting, model.$running)
            .removeDuplicates { $0.0 == $1.0 && $0.1 == $1.1 && $0.2 == $1.2 }
            .dropFirst()
            .sink { [weak self] _ in
                Task { @MainActor [weak self] in
                    guard let self, !self.closed else { return }
                    if !self.model.connected {
                        self.connectionGeneration = UUID()
                        self.scheduledCatalogRefresh?.cancel()
                        self.scheduledCatalogRefresh = nil
                        self.catalog.invalidate()
                    }
                    self.onStateChanged?()
                    guard !servingOnly else { return }
                    if self.model.connected {
                        self.automaticReconnectSuppressed = false
                        try? await self.refreshCatalog()
                    }
                    if !self.automaticReconnectSuppressed, self.model.running && !self.model.connected && !self.model.connecting,
                       UIApplication.shared.applicationState == .active {
                        try? await self.ensureConnected()
                    }
                }
            }.store(in: &observations)
        NotificationCenter.default.publisher(for: UIApplication.didEnterBackgroundNotification)
            .sink { [weak self] _ in self?.model.enteredBackground() }.store(in: &observations)
        NotificationCenter.default.publisher(for: UIApplication.willEnterForegroundNotification)
            .sink { [weak self] _ in self?.model.enteredForeground() }.store(in: &observations)
    }

    func serve(_ service: PeerLibraryLocalService, changes: [ChangeSignal<Void>]) {
        guard !closed else { return }
        localService = service
        library.provider = service.provider
        notifyLibraryChanged()
        for signal in changes {
            let observer = signal.addCoalescedMainActorObserver { [weak self] in self?.localLibraryChanged() }
            sourceObservers.append((signal, observer))
        }
    }

    func localLibraryChanged() {
        guard !closed else { return }
        needsLocalInvalidation = true
        guard invalidationTask == nil else { return }
        invalidationTask = Task { @MainActor [weak self] in
            guard let self else { return }
            defer { self.invalidationTask = nil }
            while self.needsLocalInvalidation, !self.closed, !Task.isCancelled {
                self.needsLocalInvalidation = false
                await self.localService?.invalidate()
                self.notifyLibraryChanged()
            }
        }
    }

    private func notifyLibraryChanged() {
        guard !closed, library.available else { return }
        needsLibraryNotification = true
        guard notificationTask == nil else { return }
        notificationTask = Task { @MainActor [weak self] in
            guard let self else { return }
            defer { self.notificationTask = nil }
            while !self.closed, !Task.isCancelled, self.library.available, self.needsLibraryNotification {
                self.needsLibraryNotification = false
                try? await self.library.invalidate()
            }
        }
    }

    func refreshCatalogIfNeeded() async throws {
        try Task.checkCancellation()
        guard !closed, model.connected else { throw PeerLibraryError.disconnected }
        if catalog.isCurrent, catalog.view()?.monthGroupingTimeZone == monthGroupingTimeZone() { return }
        try await refreshCatalog()
    }

    func requestCatalogRefresh() {
        guard isConnected else { return }
        libraryGeneration = UUID()
        catalog.invalidate()
        scheduleCatalogRefresh()
    }

    func refreshCatalog() async throws {
        while true {
            try Task.checkCancellation()
            guard !closed, model.connected else { throw PeerLibraryError.disconnected }
            let refresh = refreshTask ?? startCatalogRefresh()
            let waiterID = UUID()
            do {
                try await withTaskCancellationHandler {
                    try await withCheckedThrowingContinuation { continuation in
                        refresh.waiters[waiterID] = continuation
                        if Task.isCancelled {
                            Task { await self.cancelCatalogRefreshWaiter(waiterID, refresh: refresh) }
                        }
                    }
                } onCancel: {
                    Task { @MainActor in await self.cancelCatalogRefreshWaiter(waiterID, refresh: refresh) }
                }
                try Task.checkCancellation()
                if catalog.isCurrent { return }
            } catch is CancellationError where !Task.isCancelled && refresh.task.isCancelled {
                continue
            }
        }
    }

    private func scheduleCatalogRefresh() {
        guard !closed, model.connected else { return }
        if let refreshTask {
            refreshTask.automaticRequested = true
            return
        }
        guard scheduledCatalogRefresh == nil else { return }
        let now = ContinuousClock.now
        if let lastCatalogRefreshAt, now - lastCatalogRefreshAt < Self.clientCatalogRefreshInterval {
            let deadline = lastCatalogRefreshAt + Self.clientCatalogRefreshInterval
            scheduledCatalogRefresh = Task { [weak self] in
                do { try await ContinuousClock().sleep(until: deadline) } catch { return }
                guard !Task.isCancelled, let self else { return }
                self.scheduledCatalogRefresh = nil
                self.scheduleCatalogRefresh()
            }
        } else {
            startCatalogRefresh().automaticRequested = true
        }
    }

    private func startCatalogRefresh() -> CatalogRefresh {
        scheduledCatalogRefresh?.cancel()
        scheduledCatalogRefresh = nil
        lastCatalogRefreshAt = .now
        let hadError = libraryError != nil
        var attemptedGeneration = libraryGeneration
        let task = Task { @MainActor in
            try Task.checkCancellation()
            guard self.library.available else { throw PeerLibraryError.disconnected }
            let connection = self.connectionGeneration
            var staleAttempts = 0
            while true {
                let generation = self.libraryGeneration
                attemptedGeneration = generation
                do {
                    let cached = self.catalog.view()
                    let timeZone = self.monthGroupingTimeZone()
                    let since = cached.flatMap { $0.monthGroupingTimeZone == timeZone ? $0.wireRevision : nil }
                    var request = PeerLibraryProtocol.ListRequest(sinceRevision: since)
                    var assets: [PeerLibraryProtocol.Asset] = []
                    var handles = Set<String>()
                    var removed = Set<String>()
                    var cursors = Set<String>()
                    var revision = ""
                    var baseRevision: String?
                    repeat {
                        try Task.checkCancellation()
                        let page = try await self.library.list(request)
                        try Task.checkCancellation()
                        guard !self.closed, self.model.connected, connection == self.connectionGeneration else {
                            throw PeerLibraryError.disconnected
                        }
                        revision = page.revision
                        if request.cursor == nil { baseRevision = page.baseRevision }
                        guard baseRevision == page.baseRevision else { throw PeerLibraryError.invalidResponse }
                        if request.cursor == nil, let cached, cached.wireRevision == revision {
                            if cached.monthGroupingTimeZone == timeZone, timeZone == self.monthGroupingTimeZone() {
                                if generation == self.libraryGeneration { self.catalog.confirmUnchanged() }
                                self.libraryError = nil
                                return
                            }
                            assets = Array(cached.assets)
                            break
                        }
                        for asset in page.assets {
                            guard handles.insert(asset.handle).inserted else { throw PeerLibraryError.invalidResponse }
                            assets.append(asset)
                        }
                        for handle in page.removedHandles ?? [] {
                            guard handles.insert(handle).inserted else { throw PeerLibraryError.invalidResponse }
                            removed.insert(handle)
                        }
                        guard handles.count <= PeerTransferProtocol.maximumSelectedItems else { throw PeerLibraryError.tooLarge }
                        if let cursor = page.nextCursor {
                            guard cursors.insert(cursor).inserted else { throw PeerLibraryError.invalidResponse }
                        }
                        request = .init(cursor: page.nextCursor, expectedRevision: revision, sinceRevision: since)
                    } while request.cursor != nil
                    let view = try await self.catalog.prepareView(revision: revision, assets: assets, timeZone: timeZone,
                        updating: baseRevision == nil ? nil : cached, removed: removed)
                    try Task.checkCancellation()
                    guard !self.closed, self.model.connected, connection == self.connectionGeneration else {
                        throw PeerLibraryError.disconnected
                    }
                    guard timeZone == self.monthGroupingTimeZone() else { continue }
                    // A complete listing can update the display while a newer revision is pending.
                    self.catalog.replace(with: view, isCurrent: generation == self.libraryGeneration)
                    self.libraryError = nil
                    return
                } catch PeerLibraryError.stale {
                    if generation != self.libraryGeneration { staleAttempts = 0 }
                    else {
                        staleAttempts += 1
                        guard staleAttempts < 3 else { throw PeerLibraryError.stale }
                    }
                }
            }
        }
        let refresh = CatalogRefresh(task: task)
        refreshTask = refresh
        libraryError = nil
        if hadError { onStateChanged?() }
        Task { @MainActor in
            let result = await task.result
            if self.refreshTask === refresh {
                self.refreshTask = nil
                if case .failure(let error) = result, !(error is CancellationError), self.model.connected {
                    self.libraryError = error.localizedDescription
                }
                let needsRefresh = task.isCancelled ? refresh.automaticRequested : attemptedGeneration != self.libraryGeneration
                if needsRefresh { self.scheduleCatalogRefresh() }
                if self.libraryError != nil { self.onStateChanged?() }
                self.onCatalogChanged?()
            }
            let waiters = Array(refresh.waiters.values)
            refresh.waiters.removeAll()
            for waiter in waiters { waiter.resume(with: result) }
        }
        return refresh
    }

    private func cancelCatalogRefreshWaiter(_ id: UUID, refresh: CatalogRefresh) async {
        guard let waiter = refresh.waiters.removeValue(forKey: id) else { return }
        if refresh.waiters.isEmpty, !refresh.automaticRequested {
            refresh.task.cancel()
            _ = await refresh.task.result
        }
        waiter.resume(throwing: CancellationError())
    }

    func ensureConnected() async throws {
        try Task.checkCancellation()
        guard !closed else { throw PeerTransferError.disconnected }
        if model.connected && !transfer.available { throw PeerTransferError.incompatible }
        if model.connected && transfer.available { automaticReconnectSuppressed = false; return }
        if let reconnectTask { return try await awaitReconnection(reconnectTask) }
        automaticReconnectSuppressed = true
        let task = Task { @MainActor [weak self] in
            guard let self else { throw PeerTransferError.disconnected }
            do {
                for attempt in 0...1 {
                    try Task.checkCancellation()
                    guard !self.closed else { throw PeerTransferError.disconnected }
                    await self.model.reconnectFromHome(rediscover: attempt > 0)
                    var failure: Error?
                    var deadline = Date().addingTimeInterval(30)
                    var allowedTimeForApproval = false
                    var allowedTimeForPairingCode = false
                    while Date() < deadline {
                        if !allowedTimeForApproval, self.model.awaitingApproval {
                            allowedTimeForApproval = true
                            deadline = max(deadline, Date().addingTimeInterval(PeerDeviceSession.approvalTimeout + 3))
                        }
                        if !allowedTimeForPairingCode, self.model.awaitingPairingCode {
                            allowedTimeForPairingCode = true
                            deadline = max(deadline, Date().addingTimeInterval(PeerDeviceSession.pairingTimeout + 3))
                        }
                        try Task.checkCancellation()
                        guard !self.closed else { throw PeerTransferError.disconnected }
                        if self.model.connected && self.transfer.available { return }
                        if self.model.connected { throw PeerTransferError.incompatible }
                        if let error = self.model.failure { failure = error; break }
                        if !self.model.running { throw PeerTransferError.disconnected }
                        try await Task.sleep(for: .milliseconds(100))
                    }
                    guard let failure else { throw PeerTransferError.timedOut }
                    guard attempt == 0, self.model.mode == .nearby,
                          PeerDeviceConnectionRetryPolicy.shouldRetry(failure) else { throw failure }
                    await self.model.awaitDrain()
                    try Task.checkCancellation()
                    guard !self.closed else { throw PeerTransferError.disconnected }
                    try await Task.sleep(for: .milliseconds(500))
                }
            } catch {
                if Task.isCancelled {
                    if !self.model.connected { self.model.stop(); await self.model.awaitDrain() }
                    throw CancellationError()
                }
                throw error
            }
        }
        reconnectTask = task
        defer { reconnectTask = nil }
        try await awaitReconnection(task)
    }

    private func awaitReconnection(_ task: Task<Void, Error>) async throws {
        try await withTaskCancellationHandler {
            try await task.value
            try Task.checkCancellation()
        } onCancel: { task.cancel() }
    }

    func close() {
        guard !closed else { return }
        closed = true
        let onClose = self.onClose
        self.onClose = nil
        onClose?()
        invalidationTask?.cancel()
        notificationTask?.cancel()
        needsLibraryNotification = false
        scheduledCatalogRefresh?.cancel()
        scheduledCatalogRefresh = nil
        reconnectTask?.cancel()
        reconnectTask = nil
        refreshTask?.task.cancel()
        refreshTask = nil
        for (signal, observer) in sourceObservers { signal.removeObserver(observer) }
        sourceObservers.removeAll()
        observations.removeAll()
        catalog.invalidate()
        model.stop()
    }
}
