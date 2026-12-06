import Foundation
import MoreKit
import Combine

struct HomeExecutionLogSnapshot {
    let statusText: String
    let transferMetrics: HomeExecutionTransferMetrics
    let entries: [ExecutionLogEntry]
}

struct HomeExecutionTransferMetrics: Equatable {
    let progressFraction: Double?
    let speedBytesPerSecond: Double?
    let remainingTimeSeconds: TimeInterval?

    static let inactive = HomeExecutionTransferMetrics(
        progressFraction: nil,
        speedBytesPerSecond: nil,
        remainingTimeSeconds: nil
    )
}

struct HomeExecutionTransferTracker {
    private struct ResourceKey: Hashable {
        let kind: BackupTransferKind
        let assetLocalIdentifier: String
        let resourceDisplayName: String
        let resourcePosition: Int
        let totalResources: Int
    }

    private struct ResourceProgress {
        var committedBytes: Int64 = 0
        var lastAttemptBytes: Int64 = 0
    }

    private struct Sample {
        let timestamp: CFAbsoluteTime
        let bytes: Int64
    }

    private struct RateSnapshot {
        let bytesPerSecond: Double
        let timestamp: CFAbsoluteTime
    }

    private var totalBytes: Int64?
    private var progressByKey: [ResourceKey: ResourceProgress] = [:]
    private var bytesByAttempt: [UUID: Int64] = [:]
    private var actualTransferredBytes: Int64 = 0
    private var samples: [Sample] = []
    private var lastProgressAt: CFAbsoluteTime?
    private var smoothedRateBytesPerSecond: Double?
    private var smoothedRateSampleTimestamp: CFAbsoluteTime?

    private static let sampleWindow: CFAbsoluteTime = 10
    private static let minimumRateInterval: CFAbsoluteTime = 1
    private static let recentProgressWindow: CFAbsoluteTime = 10
    private static let rateSmoothingTimeConstant: CFAbsoluteTime = 6

    mutating func updateTotalBytes(_ totalBytes: Int64?) {
        self.totalBytes = totalBytes
    }

    mutating func clear() {
        totalBytes = nil
        progressByKey.removeAll(keepingCapacity: false)
        bytesByAttempt.removeAll(keepingCapacity: false)
        actualTransferredBytes = 0
        samples.removeAll(keepingCapacity: false)
        lastProgressAt = nil
        smoothedRateBytesPerSecond = nil
        smoothedRateSampleTimestamp = nil
    }

    mutating func record(_ state: BackupTransferState, now: CFAbsoluteTime) -> HomeExecutionTransferMetrics {
        let key = ResourceKey(
            kind: state.kind,
            assetLocalIdentifier: state.assetLocalIdentifier,
            resourceDisplayName: state.resourceDisplayName,
            resourcePosition: state.resourcePosition,
            totalResources: state.totalResources
        )
        let resolvedBytes = resolvedTransferredBytes(for: state)
        if let resolvedBytes {
            var progress = progressByKey[key] ?? ResourceProgress()
            let actualDelta: Int64
            if state.countsTowardTransferSpeed {
                actualDelta = resolvedBytes >= progress.lastAttemptBytes
                    ? resolvedBytes - progress.lastAttemptBytes
                    : resolvedBytes
            } else {
                actualDelta = 0
            }
            progress.lastAttemptBytes = resolvedBytes

            var committedBytes = max(progress.committedBytes, resolvedBytes)
            if state.resourceFraction >= 1, let total = state.resourceTotalBytes {
                committedBytes = max(committedBytes, total)
            }
            progress.committedBytes = committedBytes
            progressByKey[key] = progress

            recordActualDelta(actualDelta, now: now)
        }
        return snapshot(now: now)
    }

    mutating func recordTransferredBytes(_ bytes: Int64, attemptID: UUID, now: CFAbsoluteTime) -> HomeExecutionTransferMetrics {
        let previous = bytesByAttempt[attemptID] ?? 0
        let current = max(previous, bytes)
        bytesByAttempt[attemptID] = current
        recordActualDelta(current - previous, now: now)
        return snapshot(now: now)
    }

    private mutating func recordActualDelta(_ bytes: Int64, now: CFAbsoluteTime) {
        guard bytes > 0 else { return }
        let (total, overflow) = actualTransferredBytes.addingReportingOverflow(bytes)
        actualTransferredBytes = overflow ? .max : total
        lastProgressAt = now
        appendSample(now: now)
    }

    mutating func snapshot(now: CFAbsoluteTime) -> HomeExecutionTransferMetrics {
        trimSamples(referenceTime: samples.last?.timestamp ?? now)
        let progressFraction = currentProgressFraction()
        guard let lastProgressAt, now - lastProgressAt <= Self.recentProgressWindow else {
            smoothedRateBytesPerSecond = nil
            smoothedRateSampleTimestamp = nil
            return HomeExecutionTransferMetrics(
                progressFraction: progressFraction,
                speedBytesPerSecond: nil,
                remainingTimeSeconds: nil
            )
        }
        guard let rateSnapshot = currentRate(), rateSnapshot.bytesPerSecond > 0 else {
            return HomeExecutionTransferMetrics(
                progressFraction: progressFraction,
                speedBytesPerSecond: nil,
                remainingTimeSeconds: nil
            )
        }
        let rate = smoothedRate(for: rateSnapshot)

        let remainingTimeSeconds: TimeInterval?
        if let totalBytes {
            let remainingBytes = max(0, totalBytes - currentAggregateBytes())
            remainingTimeSeconds = Double(remainingBytes) / rate
        } else {
            remainingTimeSeconds = nil
        }
        return HomeExecutionTransferMetrics(
            progressFraction: progressFraction,
            speedBytesPerSecond: rate,
            remainingTimeSeconds: remainingTimeSeconds
        )
    }

    private func resolvedTransferredBytes(for state: BackupTransferState) -> Int64? {
        if let resourceBytesTransferred = state.resourceBytesTransferred {
            if let total = state.resourceTotalBytes, total > 0 {
                return min(max(resourceBytesTransferred, 0), total)
            }
            return max(resourceBytesTransferred, 0)
        }
        guard let total = state.resourceTotalBytes, total > 0 else { return nil }
        let fraction = Double(state.resourceFraction)
        guard fraction.isFinite else { return nil }
        if fraction <= 0 { return 0 }
        if fraction >= 1 { return total }
        return Int64(exactly: (Double(total) * fraction).rounded())
    }

    private func currentAggregateBytes() -> Int64 {
        progressByKey.values.reduce(Int64(0)) { total, progress in
            let (nextTotal, overflowed) = total.addingReportingOverflow(progress.committedBytes)
            return overflowed ? .max : nextTotal
        }
    }

    private func currentProgressFraction() -> Double? {
        guard let totalBytes, totalBytes > 0 else { return nil }
        return min(max(Double(currentAggregateBytes()) / Double(totalBytes), 0), 1)
    }

    private mutating func appendSample(now: CFAbsoluteTime) {
        samples.append(Sample(timestamp: now, bytes: actualTransferredBytes))
        trimSamples(referenceTime: now)
    }

    private mutating func trimSamples(referenceTime: CFAbsoluteTime) {
        samples.removeAll { referenceTime - $0.timestamp > Self.sampleWindow }
    }

    private func currentRate() -> RateSnapshot? {
        guard let last = samples.last else { return nil }
        guard let baseline = samples.dropLast().first(where: { last.timestamp - $0.timestamp >= Self.minimumRateInterval }) else {
            return nil
        }
        let elapsed = last.timestamp - baseline.timestamp
        guard elapsed >= Self.minimumRateInterval else { return nil }
        let delta = last.bytes - baseline.bytes
        guard delta > 0 else { return nil }
        return RateSnapshot(bytesPerSecond: Double(delta) / elapsed, timestamp: last.timestamp)
    }

    private mutating func smoothedRate(for rate: RateSnapshot) -> Double {
        guard let previousRate = smoothedRateBytesPerSecond,
              let previousTimestamp = smoothedRateSampleTimestamp else {
            smoothedRateBytesPerSecond = rate.bytesPerSecond
            smoothedRateSampleTimestamp = rate.timestamp
            return rate.bytesPerSecond
        }
        guard rate.timestamp > previousTimestamp else {
            return previousRate
        }
        let elapsed = rate.timestamp - previousTimestamp
        let alpha = min(max(1 - exp(-elapsed / Self.rateSmoothingTimeConstant), 0), 1)
        let nextRate = previousRate + (rate.bytesPerSecond - previousRate) * alpha
        smoothedRateBytesPerSecond = nextRate
        smoothedRateSampleTimestamp = rate.timestamp
        return nextRate
    }
}

struct HomeDownloadRunProgress {
    private var restoredFingerprintsByMonth: [LibraryMonthKey: Set<Data>] = [:]
    private var skippedItemsByMonth: [LibraryMonthKey: [Data: String]] = [:]

    mutating func recordRestored(_ fingerprint: Data, in month: LibraryMonthKey) {
        restoredFingerprintsByMonth[month, default: []].insert(fingerprint)
    }

    mutating func recordSkipped(_ fingerprint: Data, displayName: String, in month: LibraryMonthKey) {
        skippedItemsByMonth[month, default: [:]][fingerprint] = displayName
    }

    func skippedItems(in month: LibraryMonthKey) -> [Data: String] {
        skippedItemsByMonth[month] ?? [:]
    }

    func pendingItems(_ items: [RemoteAlbumItem], in month: LibraryMonthKey) -> [RemoteAlbumItem] {
        let restored = restoredFingerprintsByMonth[month] ?? []
        let skipped = skippedItemsByMonth[month] ?? [:]
        return items.filter { !restored.contains($0.assetFingerprint) && skipped[$0.assetFingerprint] == nil }
    }
}

@MainActor
final class HomeExecutionCoordinator {
    var onUploadMonthSummary: ((LibraryMonthKey, BackupUploadMonthSummary?) -> Void)?

    private struct ExecutionSettingsSnapshot {
        let uploadWorkerCountOverride: Int?
        let iCloudPhotoBackupMode: ICloudPhotoBackupMode
        let monthGroupingTimeZone: MonthGroupingTimeZonePreference

        static func fromCurrentSettings(
            profile: ServerProfileRecord?,
            monthGroupingTimeZone: MonthGroupingTimeZonePreference
        ) -> ExecutionSettingsSnapshot {
            ExecutionSettingsSnapshot(
                uploadWorkerCountOverride: profile.map {
                    BackupWorkerCountResolver.workerCountOverride(for: $0)
                } ?? BackupWorkerCountMode.getValue().workerCountOverride,
                iCloudPhotoBackupMode: ICloudPhotoBackupMode.getValue(),
                monthGroupingTimeZone: monthGroupingTimeZone
            )
        }

        func makeUploadRunConfiguration() -> BackupRunConfigurationOverride {
            BackupRunConfigurationOverride(
                workerCountOverride: uploadWorkerCountOverride,
                iCloudPhotoBackupMode: iCloudPhotoBackupMode,
                monthGroupingTimeZone: monthGroupingTimeZone,
                reportsUploadMonthSummaries: true
            )
        }
    }

    // MARK: - Public State

    var phase: ExecutionPhase? { session.phase }
    var needsUserDecision: Bool { pendingSkipDecision != nil }
    var playsCompletionChime: Bool { !peerPassive }
    var isActive: Bool { session.isActive }
    var isRunning: Bool {
        switch session.phase {
        case .some(.uploading), .some(.uploadPaused), .some(.downloading), .some(.downloadPaused):
            return true
        case .some(.completed), .some(.failed), nil:
            return false
        }
    }
    var currentState: HomeExecutionState? {
        session.currentState(
            controlState: currentControlState,
            statusText: currentStatusText
        )
    }
    var currentLogSnapshot: HomeExecutionLogSnapshot {
        HomeExecutionLogSnapshot(
            statusText: currentStatusText,
            transferMetrics: currentTransferMetrics,
            entries: logEntries
        )
    }

    // MARK: - Callbacks

    var onStateChanged: (@MainActor () -> Void)?
    var onAlert: (@MainActor (String, String) -> Void)?
    var onSkipDecisionRequest: (@MainActor (_ month: LibraryMonthKey, _ failure: RestoreItemFailure) async -> Bool)?

    // MARK: - Data Access (provided by Store)

    struct DataAccess {
        let localAssetIDs: (LibraryMonthKey) -> Set<String>
        let localMonthGroupingTimeZone: () -> MonthGroupingTimeZonePreference
        let remoteOnlyItems: (LibraryMonthKey, HomeRemoteMonthQuery) async throws -> [RemoteAlbumItem]
        let syncRemoteData: () async -> Set<LibraryMonthKey>
        let refreshLocalIndex: (Set<String>) async -> Set<LibraryMonthKey>
        var allLocalAssetIDs: () async -> Set<String> = { [] }
        var beginPeerImportIndexCheck: (() async -> HomeDataProcessingWorker.PeerImportIndexInput?)? = nil
        var finishPeerImportIndexCheck: (HomeDataProcessingWorker.PeerImportIndexInput, Bool) async -> Void = { _, _ in }
        var peerDownloadMatches: ([String], PeerLibraryCatalog.View) async throws -> Set<String> = { _, _ in [] }
        var peerUploadMatches: ([String], PeerLibraryCatalog.View) async throws -> Set<String> = { _, _ in [] }
        var assetMonths: (Set<String>) async -> [LibraryMonthKey: Set<String>] = { _ in [:] }
    }

    // MARK: - Dependencies

    private let dependencies: DependencyContainer
    private nonisolated let appRuntimeFlags: AppRuntimeFlags
    private let dataAccess: DataAccess
    private let localHashIndexBuildService: any LocalHashIndexBuilding
    // How this run's download phase treats incomplete remote records (chosen upfront in the UI). Default skip.
    private var incompleteDownloadPolicy: IncompleteDownloadPolicy = .skip

    // MARK: - Runtime

    private enum PeerExecution: Sendable {
        case home(HomePeerConnection)
        case incoming(HomePeerConnection, jobID: UUID)
        case exporting(HomePeerConnection, identifiers: [String], plan: PeerLibraryProtocol.ExportPlan)

        var connection: HomePeerConnection {
            switch self {
            case .home(let peer), .incoming(let peer, _), .exporting(let peer, _, _): peer
            }
        }

        var isIncoming: Bool { if case .incoming = self { true } else { false } }
        var isPassive: Bool { if case .home = self { false } else { true } }
        var incomingJobID: UUID? { if case .incoming(_, let id) = self { id } else { nil } }
        var exportIdentifiers: [String]? { if case .exporting(_, let ids, _) = self { ids } else { nil } }
        var exportPlan: PeerLibraryProtocol.ExportPlan? { if case .exporting(_, _, let plan) = self { plan } else { nil } }
    }

    private struct PeerControlOperation: Sendable {
        let peer: HomePeerConnection
        let claim: AppRuntimeFlags.ExecutionClaim
        let generation: UUID
    }

    private var session = HomeExecutionSession()
    private var peerExecution: PeerExecution?
    private var peerDestination: HomePeerConnection? { peerExecution?.connection }
    private var peerIncoming: Bool { peerExecution?.isIncoming == true }
    private var peerPassive: Bool { peerExecution?.isPassive == true }
    private var peerObservation: AnyCancellable?
    private var peerUploadMonth: LibraryMonthKey?
    private struct PeerUploadPlan {
        let month: LibraryMonthKey
        let identifiers: [String]
        let alreadyPresent: Int
        var total: Int { identifiers.count + alreadyPresent }
    }
    private var peerComparisonSession: UUID?
    private var peerUploadPlan: PeerUploadPlan?
    private struct PeerDownloadPlan { let id = UUID(); let handles: [String]; let total: Int; let alreadyPresent: Int }
    private var peerDownloadPlans: [LibraryMonthKey: PeerDownloadPlan] = [:]
    private var peerServiceTask: Task<Void, Error>?
    private struct PeerAdmission {
        let id = UUID()
        let peer: HomePeerConnection
        let sessionID: UUID
        let jobID: UUID
        let task: Task<Bool, Never>
    }
    private var peerAdmissionTask: PeerAdmission?
    private var peerControlGeneration = UUID()
    private var peerResumeTask: Task<Void, Never>?
    private let dataRefresher: HomeExecutionDataRefresher
    private var executionClaim: AppRuntimeFlags.ExecutionClaim?
    private struct ExecutionTaskHandle {
        let id: UUID
        let task: Task<Void, Never>
    }
    private enum ExecutionWorkStage {
        case preflight
        case upload
        case download
    }
    private var executionTask: ExecutionTaskHandle?
    private var executionWorkStage: (id: UUID, stage: ExecutionWorkStage)?
    private var hardCancellationTask: Task<Void, Never>?
    private var exitSettlementTask: Task<Void, Never>?
    private var executionTerminationBridge: HomeExecutionTerminationBridge?
    private var transientControlState: ExecutionControlState?
    private var backupSessionController: BackupSessionController?
    private var backupBridge: BackupSessionAsyncBridge?
    private var downloadHelper: DownloadWorkflowHelper?
    private let downloadMonthGate = DownloadMonthGate()
    private var executionSettingsSnapshot: ExecutionSettingsSnapshot?
    private var currentStatusText = String(localized: "home.execution.notStarted")
    private var transferTracker = HomeExecutionTransferTracker()
    private var peerTransferProgress: Double?
    private var peerExecutionProgress = PeerExecutionProgress()
    private var currentTransferMetrics = HomeExecutionTransferMetrics.inactive
    private var transferMetricsRefreshTask: Task<Void, Never>?
    private var estimatedUploadTotalBytes: Int64?
    private var estimatedDownloadTotalBytes: Int64?
    private var downloadEstimateTask: Task<Void, Never>?
    private var transferPlanGeneration: UInt64 = 0
    private var transferMetricsActive = false
    private var logEntries: [ExecutionLogEntry] = []
    private var logObservers: [UUID: @MainActor (HomeExecutionLogSnapshot) -> Void] = [:]
    private var stateObservers: [UUID: @MainActor () -> Void] = [:]
    private var backupEventObserverID: UUID?
    private var downloadRunProgress = HomeDownloadRunProgress()
    private var pendingSkipDecision: (id: UUID, month: LibraryMonthKey, failure: RestoreItemFailure)?
    private var skipDecisionTask: Task<Void, Never>?
    private(set) var currentSessionLogURL: URL?
    private var sessionLogStreamContinuation: AsyncStream<ExecutionLogEntry>.Continuation?
    private var sessionLogDrainTask: Task<Void, Never>?
    private var memoryWatermarkTask: Task<Void, Never>?
    private var lastLogNotifyTime: CFAbsoluteTime = 0
    private var pendingLogNotifyTask: Task<Void, Never>?

    private static let logNotifyCoalesceInterval: CFAbsoluteTime = 0.5
    // Bound the live buffer; the full run log is durable on disk.
    nonisolated static let maxLiveLogEntries = 4000
    nonisolated static let liveLogTrimChunk = 1000
    private static let localIndexPreflightWorkerCount = 2
    private static let localIndexICloudPreflightWorkerCount = 1
    // Ride out a transient iCloud-fetch wobble in the network-allowed second pass so one blip doesn't fail an
    // otherwise-complete index; a sustained outage still settles incomplete after these attempts.
    private static let maxICloudPreflightAttempts = 3
    private static let iCloudPreflightRetryBackoffNanos: UInt64 = 3_000_000_000

    init(
        dependencies: DependencyContainer,
        dataAccess: DataAccess,
        localHashIndexBuildService: (any LocalHashIndexBuilding)? = nil
    ) {
        self.dependencies = dependencies
        self.appRuntimeFlags = dependencies.appRuntimeFlags
        self.dataAccess = dataAccess
        self.localHashIndexBuildService = localHashIndexBuildService
            ?? dependencies.localHashIndexBuildService
        self.dataRefresher = HomeExecutionDataRefresher(
            syncRemoteData: dataAccess.syncRemoteData,
            refreshLocalIndex: dataAccess.refreshLocalIndex
        )
        self.dataRefresher.onStateChanged = { @MainActor [weak self] in
            self?.notifyStateChanged()
        }
    }

    deinit {
        skipDecisionTask?.cancel()
        peerResumeTask?.cancel()
        let pendingExecutionClaim = executionClaim
        let pendingExecutionTask = executionTask
        let pendingCancellationTask = hardCancellationTask
        let controller = backupSessionController
        let pendingPeerExecution = peerExecution
        let flags = appRuntimeFlags
        pendingExecutionTask?.task.cancel()
        Task { @MainActor in
            let cancellationTask = pendingCancellationTask ?? controller?.cancelBackupImmediately()
            if let pendingExecutionTask {
                _ = await pendingExecutionTask.task.value
            }
            if let cancellationTask {
                _ = await cancellationTask.value
            }
            if let peer = pendingPeerExecution?.connection { await peer.transfer.pauseOutgoing() }
            if let pendingExecutionClaim {
                flags.exitExecution(pendingExecutionClaim)
            }
        }
    }

    @discardableResult
    func addLogObserver(_ observer: @escaping @MainActor (HomeExecutionLogSnapshot) -> Void) -> UUID {
        let id = UUID()
        logObservers[id] = observer
        observer(currentLogSnapshot)
        return id
    }

    func removeLogObserver(_ id: UUID) {
        logObservers[id] = nil
    }

    func acceptIncomingPeer(_ peer: HomePeerConnection, offer: PeerTransferController.Offer) async -> Bool {
        guard let sessionID = peer.transfer.sessionID else { return false }
        await exitSettlementTask?.value
        guard !Task.isCancelled, peer.transfer.sessionID == sessionID else { return false }
        if let previous = peerAdmissionTask {
            guard previous.peer === peer, previous.sessionID == sessionID, previous.jobID == offer.id,
                  previous.task.isCancelled else { return false }
            _ = await previous.task.value
            if peerAdmissionTask?.id == previous.id { peerAdmissionTask = nil }
        }
        guard !Task.isCancelled, peer.transfer.sessionID == sessionID, peerAdmissionTask == nil else { return false }
        let task = Task { @MainActor [weak self] in
            await self?.prepareIncomingPeer(peer, offer: offer) ?? false
        }
        let admission = PeerAdmission(peer: peer, sessionID: sessionID, jobID: offer.id, task: task)
        peerAdmissionTask = admission
        defer { if peerAdmissionTask?.id == admission.id { peerAdmissionTask = nil } }
        return await withTaskCancellationHandler { await task.value } onCancel: { task.cancel() }
    }

    private func prepareIncomingPeer(_ peer: HomePeerConnection, offer: PeerTransferController.Offer) async -> Bool {
        let reusesClaim = peerDestination === peer && peerPassive && session.isActive && executionClaim != nil && peerServiceTask == nil
        guard reusesClaim || (executionClaim == nil && !isActive && exitSettlementTask == nil) else { return false }
        if !reusesClaim {
            guard let claim = appRuntimeFlags.tryEnterExecution() else { return false }
            executionClaim = claim
        }
        let admissionClaim = executionClaim
        let hasPhotoAccess = await peer.transfer.photoAccess()
        guard hasPhotoAccess, !Task.isCancelled, peer.model.connected else {
            if !reusesClaim, let admissionClaim, executionClaim == admissionClaim {
                executionClaim = nil
                appRuntimeFlags.exitExecution(admissionClaim)
            }
            if !hasPhotoAccess, !Task.isCancelled {
                onAlert?(String(localized: "common.error"), PeerTransferError.photoAccess.localizedDescription)
            }
            return false
        }
        let resumesJob = peerExecution?.incomingJobID == offer.id
        resetPeerControl()
        peerExecution = .incoming(peer, jobID: offer.id)
        peerObservation = nil
        if !resumesJob || executionSettingsSnapshot == nil {
            executionSettingsSnapshot = ExecutionSettingsSnapshot.fromCurrentSettings(
                profile: nil, monthGroupingTimeZone: dataAccess.localMonthGroupingTimeZone())
        }
        if resumesJob { peerExecutionProgress.beginRemainingSegment() }
        else { peerExecutionProgress = .init(weights: [.transfer: 1]) }
        session.enter(backup: [], download: [], complement: [], localAssetIDs: { _ in [] })
        resetTransferMetricsForExecution(expectsUpload: false, downloadMonths: [])
        startTransferMetricsRefreshLoop()
        if !resumesJob || sessionLogStreamContinuation == nil {
            logEntries.removeAll(keepingCapacity: true)
            startSessionLogWriter(kind: .manual)
        }
        setStatusText(String(localized: "peer.transfer.receiving"), notifyState: false)
        appendInfoLog(String(localized: "peer.transfer.receiving"))
        notifyStateChanged()
        let termination = HomeExecutionTerminationBridge()
        executionTerminationBridge = termination
        guard let control = beginPeerControl(state: .starting) else { return false }
        defer {
            finishPeerControl(control)
            if Task.isCancelled || termination.shouldDrain { _ = session.pause() }
            notifyStateChanged()
        }
        do {
            try await preparePeerComparison()
            return !Task.isCancelled && !termination.shouldDrain
        } catch {
            if !Task.isCancelled && !termination.shouldDrain {
                setErrorStatus(error.localizedDescription, log: error.localizedDescription)
                onAlert?(String(localized: "common.error"), error.localizedDescription)
            }
            return false
        }
    }

    func preparePeerComparison(handles: Set<String>? = nil) async throws {
        let input: HomeDataProcessingWorker.PeerImportIndexInput?
        let assetIDs: Set<String>
        if let handles {
            input = nil
            assetIDs = handles
        } else if let begin = dataAccess.beginPeerImportIndexCheck {
            guard let tracked = await begin() else { throw PeerLibraryError.denied }
            input = tracked
            assetIDs = tracked.assetIDs
        } else {
            input = nil
            assetIDs = await dataAccess.allLocalAssetIDs()
        }
        do {
            try await LocalDownloadIndexPreflight.run(assetIDs: assetIDs, buildService: localHashIndexBuildService,
                iCloudPhotoBackupMode: activeExecutionSettingsSnapshot().iCloudPhotoBackupMode,
                iCloudAttempts: Self.maxICloudPreflightAttempts)
        } catch {
            if let input { await dataAccess.finishPeerImportIndexCheck(input, false) }
            throw error
        }
        if let input { await dataAccess.finishPeerImportIndexCheck(input, true) }
    }

    func endServing(_ peer: HomePeerConnection) {
        if peerDestination === peer {
            exit()
        } else if let admission = peerAdmissionTask, admission.peer === peer {
            admission.task.cancel()
        }
    }

    func handleIncomingPeerEvent(_ event: PeerTransferController.IncomingEvent, from peer: HomePeerConnection? = nil) {
        guard let peerDestination, peer == nil || peer === peerDestination, session.isActive else { return }
        if case .stopped = event {
            exit()
            return
        }
        if !peerIncoming {
            if case .progress(let snapshot) = event, peerDestination.isRequestingDownload {
                updatePeerTransferMetrics(snapshot)
                setStatusText(snapshot.status)
                notifyStateChanged()
            }
            return
        }
        if case .failed = session.phase { return }
        if session.phase == .completed { return }
        switch event {
        case .started:
            setStatusText(String(localized: "peer.transfer.receiving"))
        case .progress(let snapshot):
            updatePeerTransferMetrics(snapshot)
            setStatusText(snapshot.status)
        case .completed(let snapshot):
            resetPeerControl()
            session.finishExecution()
            deactivateTransferMetrics(notify: false)
            currentTransferMetrics = .init(progressFraction: 1, speedBytesPerSecond: nil, remainingTimeSeconds: nil)
            setStatusText(snapshot.status)
            appendInfoLog(snapshot.status)
        case .paused(let snapshot):
            resetPeerControl()
            _ = session.pause()
            deactivateTransferMetrics(notify: false)
            setStatusText(snapshot.status)
        case .stopped:
            return
        case .failed(let error):
            resetPeerControl()
            _ = session.failExecution(reason: error.localizedDescription)
            deactivateTransferMetrics(notify: false)
            setErrorStatus(error.localizedDescription, log: error.localizedDescription)
            onAlert?(String(localized: "common.error"), error.localizedDescription)
        }
        notifyStateChanged()
    }

    private func handlePeerProgress(_ snapshot: PeerTransferController.ProgressSnapshot) {
        guard peerDestination != nil, !peerIncoming, session.isActive, snapshot.direction == .outgoing else { return }
        let groups: [LibraryMonthKey: Set<String>]
        if let month = peerUploadMonth { groups = [month: session.uploadAssetIDsByMonth[month] ?? []] }
        else if peerServiceTask != nil { groups = session.uploadAssetIDsByMonth }
        else { return }
        var counts = session.processedCountByMonth
        var started = Set<LibraryMonthKey>()
        var remaining = snapshot.completedItems
        var remainingSent = snapshot.sentItemPosition
        for month in groups.keys.sorted() {
            let total = groups[month]?.count ?? 0
            let alreadyPresent = peerUploadPlan?.month == month ? peerUploadPlan?.alreadyPresent ?? 0 : 0
            let pending = total - alreadyPresent
            let transferred = min(max(0, remaining), pending)
            let count = alreadyPresent + transferred
            counts[month] = count
            let sent = min(Double(pending), remainingSent)
            if total > 0 && (sent > 0 || started.isEmpty) {
                started.insert(month)
                session.recordPeerUpload(fraction: (Double(alreadyPresent) + sent) / Double(total), for: month)
            }
            remainingSent -= sent
            remaining -= transferred
            if !peerPassive { peerExecutionProgress.record(.upload(month), completed: count, total: total) }
        }
        let progress = BackupSessionAsyncBridge.UploadProgress(newlyStartedMonths: started, newlyCompletedMonths: [],
            newlyLocalUploadDoneMonths: [], newlyICloudUploadStartedMonths: [], processedCountByMonth: counts)
        session.handleUploadProgress(progress)
        updatePeerTransferMetrics(snapshot)
        if transientControlState == nil, !snapshot.status.isEmpty {
            setStatusText(snapshot.status, notifyState: false)
        }
        notifyStateChanged()
    }

    // MARK: - Enter / Exit

    @discardableResult
    func enter(backup: [LibraryMonthKey], download: [LibraryMonthKey], complement: [LibraryMonthKey], incompletePolicy: IncompleteDownloadPolicy = .skip,
               peer: HomePeerConnection? = nil) -> Bool {
        guard executionClaim == nil, exitSettlementTask == nil else { return false }
        guard let executionClaim = dependencies.appRuntimeFlags.tryEnterExecution() else { return false }
        self.executionClaim = executionClaim
        resetPeerControl()
        peerExecution = peer.map(PeerExecution.home)
        peerExecutionProgress = makePeerProgress(peer, backup: backup, download: download, complement: complement)
        peerComparisonSession = nil
        peerUploadPlan = nil
        peerDownloadPlans.removeAll()
        incompleteDownloadPolicy = incompletePolicy
        executionTask = nil
        executionWorkStage = nil
        hardCancellationTask = nil
        exitSettlementTask = nil
        executionTerminationBridge = nil
        downloadRunProgress = HomeDownloadRunProgress()
        clearPendingSkipDecision()
        executionSettingsSnapshot = ExecutionSettingsSnapshot.fromCurrentSettings(
            profile: dependencies.appSession.activeProfile,
            monthGroupingTimeZone: dataAccess.localMonthGroupingTimeZone()
        )
        dataRefresher.reset()
        logEntries.removeAll(keepingCapacity: true)
        resetTransferMetricsForExecution(
            expectsUpload: !(backup + complement).isEmpty,
            downloadMonths: download + complement
        )
        startTransferMetricsRefreshLoop()
        startSessionLogWriter(kind: .manual)
        session.enter(backup: backup, download: download, complement: complement, localAssetIDs: dataAccess.localAssetIDs)
        if let peer {
            peerObservation = peer.transfer.$snapshot.dropFirst().sink { [weak self] snapshot in self?.handlePeerProgress(snapshot) }
        }
        setStatusText(String(localized: "home.execution.log.preparingExecution"), notifyState: false)
        appendInfoLog(String(format: String(localized: "home.execution.log.startExecution"), backup.count, download.count, complement.count))
        for line in AppExitMetricsMonitor.consumeSummaryLines() {
            appendDebugLog(line)
        }
        startMemoryWatermarkLoop()
        if peer == nil {
            let controller = BackupSessionController(dependencies: dependencies)
            backupSessionController = controller
            backupEventObserverID = controller.addEventObserver { [weak self] event in
                self?.handleBackupEvent(event)
            }
            backupBridge = BackupSessionAsyncBridge(backupSessionController: controller)
            downloadHelper = DownloadWorkflowHelper(dependencies: dependencies)
        } else {
            backupSessionController = nil
            backupBridge = nil
            downloadHelper = nil
        }
        notifyStateChanged()
        startExecution()
        return true
    }

    func exit() {
        if exitSettlementTask != nil { return }
        resetPeerControl()
        let peer = peerDestination
        let admission = peerAdmissionTask?.task
        let service = peerServiceTask
        let interruption = peer?.transfer.interruptTransfer(.stop)
        service?.cancel()
        admission?.cancel()
        let discardPeerOutbox = !peerIncoming
        peerExecution = nil
        peerObservation = nil
        peerComparisonSession = nil
        peerUploadPlan = nil
        peerDownloadPlans.removeAll()
        peerUploadMonth = nil
        if peer != nil || admission != nil {
            // Library request handlers can themselves be waiting for this settlement.
            hardCancellationTask = Task {
                if let peer {
                    await interruption?.value
                    await peer.transfer.awaitDrain()
                }
                _ = try? await service?.value
                _ = await admission?.value
                if discardPeerOutbox { try? await peer?.transfer.discardOutgoing() }
            }
        }
        let executionClaim = self.executionClaim
        self.executionClaim = nil
        let flags = dependencies.appRuntimeFlags
        let activeExecutionCancellation = executionTask?.task
        activeExecutionCancellation?.cancel()
        let activeUploadCancellation = hardCancellationTask ?? backupBridge?.hardCancel()
        executionTask = nil
        executionWorkStage = nil
        executionTerminationBridge?.request(.stop)
        executionTerminationBridge = nil
        downloadRunProgress = HomeDownloadRunProgress()
        clearPendingSkipDecision()
        executionSettingsSnapshot = nil
        dataRefresher.cancel()
        if let backupEventObserverID {
            backupSessionController?.removeEventObserver(backupEventObserverID)
            self.backupEventObserverID = nil
        }
        session.reset()
        setStatusText(String(localized: "home.execution.notStarted"), notifyState: false)
        logEntries.removeAll(keepingCapacity: true)
        deactivateTransferMetrics()
        finalizeSessionLogWriter()
        notifyLogObservers()
        if activeExecutionCancellation != nil || activeUploadCancellation != nil {
            hardCancellationTask = activeUploadCancellation
            exitSettlementTask = Task { @MainActor [weak self, flags] in
                if let activeExecutionCancellation {
                    _ = await activeExecutionCancellation.value
                }
                if let activeUploadCancellation {
                    _ = await activeUploadCancellation.value
                }
                if let self {
                    self.hardCancellationTask = nil
                    self.exitSettlementTask = nil
                }
                if let executionClaim {
                    flags.exitExecution(executionClaim)
                }
                self?.notifyStateChanged()
            }
        } else {
            if let executionClaim {
                flags.exitExecution(executionClaim)
            }
            notifyStateChanged()
        }
    }

    func consumePendingDataChangedMonths() -> Set<LibraryMonthKey> {
        dataRefresher.consumePendingChangedMonths()
    }

    func pause() {
        if let peer = peerDestination {
            guard session.pause() != nil else { return }
            guard let control = beginPeerControl(state: .pausing) else { return }
            deactivateTransferMetrics(notify: false)
            executionTerminationBridge?.request(.pause)
            executionTask?.task.cancel()
            let task = executionTask?.task
            let admission = peerAdmissionTask?.task
            let service = peerServiceTask
            service?.cancel()
            admission?.cancel()
            setStatusText(String(localized: "home.execution.log.pausing"))
            Task { @MainActor [weak self] in
                await peer.transfer.pauseOutgoing()
                await task?.value
                _ = try? await service?.value
                _ = await admission?.value
                await peer.model.awaitDrain()
                guard let self, self.isCurrentPeerControl(control),
                      self.session.phase == .uploadPaused || self.session.phase == .downloadPaused else { return }
                self.finishPeerControl(control)
                self.setStatusText(String(localized: "home.execution.paused"))
                self.notifyStateChanged()
            }
            notifyStateChanged()
            return
        }
        let uploadRunSnapshot = backupSessionController?.snapshot()
        let shouldPauseBeforeUploadStart =
            uploadRunSnapshot?.state == .idle &&
            uploadRunSnapshot?.controlPhase == .idle

        switch session.pause() {
        case .upload:
            deactivateTransferMetrics()
            appendInfoLog(String(localized: "home.execution.log.requestPause"))
            setStatusText(String(localized: "home.execution.log.pausing"))
            backupBridge?.markAssetIDsPendingForResume(session.assetIDsAwaitingInlineComplementResume())
            dataRefresher.cancel()
            executionTerminationBridge?.request(.pause)
            if shouldPauseBeforeUploadStart {
                let taskToAwait = executionTask
                executionTask?.task.cancel()
                transientControlState = .pausing
                notifyStateChanged()
                settleUploadPause(after: taskToAwait)
                return
            }

            transientControlState = .pausing
            backupBridge?.requestPause()
            notifyStateChanged()
        case .download:
            deactivateTransferMetrics()
            appendInfoLog(String(localized: "home.execution.log.requestPause"))
            setStatusText(String(localized: "home.execution.log.pausing"))
            let taskToAwait = executionTask
            transientControlState = .pausing
            executionTerminationBridge?.request(.pause)
            dataRefresher.cancel()
            notifyStateChanged()
            settleDownloadPause(after: taskToAwait)
        case nil:
            break
        }
    }

    func resume() {
        guard currentControlState == .idle else { return }
        guard session.resume() != nil else { return }
        if peerPassive {
            guard let control = beginPeerControl() else { return }
            peerResumeTask = Task { @MainActor [weak self] in
                defer {
                    if let self, self.isCurrentPeerControl(control) { self.peerResumeTask = nil }
                }
                do { try await control.peer.ensureConnected() }
                catch {
                    guard let self, !Task.isCancelled, self.isCurrentPeerControl(control) else { return }
                    self.failForMissingConnection(message: error.localizedDescription)
                }
            }
            setStatusText(String(localized: "peer.transfer.waiting"))
            notifyStateChanged()
            return
        }
        if peerDestination != nil { peerExecutionProgress.beginRemainingSegment() }
        resetTransferMetricsForExecution(
            expectsUpload: session.shouldRunUploadPhase,
            downloadMonths: plannedDownloadMonthsForTransferMetrics()
        )
        startTransferMetricsRefreshLoop()
        startMemoryWatermarkLoop()
        appendInfoLog(String(localized: "home.execution.log.resuming"))
        setStatusText(String(localized: "home.execution.log.resumingStatus"))
        notifyStateChanged()
        startExecution()
    }

    func stop() {
        if peerDestination != nil { exit(); return }
        switch session.phase {
        case .uploading:
            deactivateTransferMetrics()
            appendWarningLog(String(localized: "home.execution.log.requestStop"))
            setStatusText(String(localized: "home.execution.log.stopping"))
            let taskToAwait = executionTask
            let uploadSnapshot = backupSessionController?.snapshot()
            if uploadSnapshot?.state == .idle || isExecutionInPreflight(taskToAwait) {
                taskToAwait?.task.cancel()
            }
            transientControlState = .stopping
            executionTerminationBridge?.request(.stop)
            dataRefresher.cancel()
            notifyStateChanged()
            backupBridge?.requestStop()
            settleStop(after: taskToAwait)
        case .uploadPaused:
            if transientControlState == .pausing {
                deactivateTransferMetrics()
                appendWarningLog(String(localized: "home.execution.log.requestStop"))
                setStatusText(String(localized: "home.execution.log.stopping"))
                let taskToAwait = executionTask
                if isExecutionInPreflight(taskToAwait) {
                    taskToAwait?.task.cancel()
                }
                transientControlState = .stopping
                executionTerminationBridge?.request(.stop)
                notifyStateChanged()
                backupBridge?.requestStop()
                settleStop(after: taskToAwait)
                return
            }
            appendWarningLog(String(localized: "home.execution.log.stopped"))
            exit()
        case .downloading:
            deactivateTransferMetrics()
            appendWarningLog(String(localized: "home.execution.log.requestStop"))
            setStatusText(String(localized: "home.execution.log.stopping"))
            let taskToAwait = executionTask
            if isExecutionInPreflight(taskToAwait) {
                taskToAwait?.task.cancel()
            }
            transientControlState = .stopping
            executionTerminationBridge?.request(.stop)
            dataRefresher.cancel()
            notifyStateChanged()
            settleStop(after: taskToAwait)
        case .downloadPaused:
            if transientControlState == .pausing {
                deactivateTransferMetrics()
                appendWarningLog(String(localized: "home.execution.log.requestStop"))
                setStatusText(String(localized: "home.execution.log.stopping"))
                let taskToAwait = executionTask
                if isExecutionInPreflight(taskToAwait) {
                    taskToAwait?.task.cancel()
                }
                transientControlState = .stopping
                executionTerminationBridge?.request(.stop)
                dataRefresher.cancel()
                notifyStateChanged()
                settleStop(after: taskToAwait)
                return
            }
            appendWarningLog(String(localized: "home.execution.log.stopped"))
            exit()
        case .completed, .failed:
            exit()
        default:
            break
        }
    }

    private func resetPeerControl() {
        peerControlGeneration = UUID()
        peerResumeTask?.cancel()
        peerResumeTask = nil
        transientControlState = nil
    }

    private func beginPeerControl(state: ExecutionControlState? = nil) -> PeerControlOperation? {
        guard let peer = peerDestination, let claim = executionClaim else { return nil }
        resetPeerControl()
        transientControlState = state
        return PeerControlOperation(peer: peer, claim: claim, generation: peerControlGeneration)
    }

    private func isCurrentPeerControl(_ control: PeerControlOperation) -> Bool {
        peerDestination === control.peer && executionClaim == control.claim && peerControlGeneration == control.generation
    }

    private func finishPeerControl(_ control: PeerControlOperation) {
        guard isCurrentPeerControl(control) else { return }
        resetPeerControl()
    }

    func failForMissingConnection(message: String? = nil) {
        guard let phase = session.phase else { return }
        switch phase {
        case .completed, .failed:
            return
        default:
            break
        }

        resetPeerControl()
        executionTask?.task.cancel()
        clearPendingSkipDecision()
        dataRefresher.cancel()
        deactivateTransferMetrics()
        hardCancellationTask = backupBridge?.hardCancel() ?? hardCancellationTask

        let alert = session.failForMissingConnection(message: message)
        setErrorStatus(alert.message, log: String(format: String(localized: "home.execution.log.executionFailed"), alert.message))
        notifyStateChanged()
        onAlert?(alert.title, alert.message)
    }

    // MARK: - Execution Task

    private func startExecution() {
        let terminationBridge = HomeExecutionTerminationBridge()
        let executionID = UUID()
        executionTerminationBridge = terminationBridge
        let task = Task { @MainActor [weak self] in
            guard let self else { return }
            guard !Task.isCancelled, !terminationBridge.shouldDrain else { return }
            self.setExecutionWorkStage(.preflight, for: executionID)

            if self.peerDestination == nil, self.session.needsLocalIndexPreflight,
               self.shouldRunLocalIndexPreflight() {
                self.transientControlState = .starting
                self.notifyStateChanged()

                let prepared = await self.prepareLocalIndexIfNeeded(terminationControl: terminationBridge.control)
                guard !Task.isCancelled, !terminationBridge.shouldDrain else { return }
                guard prepared else { return }

                if self.transientControlState == .starting {
                    self.transientControlState = nil
                }
                self.notifyStateChanged()
            }

            if let peer = self.peerDestination {
                await self.runPeerExecution(peer, termination: terminationBridge, executionID: executionID)
                return
            }

            if self.session.shouldRunUploadPhase {
                guard !Task.isCancelled else { return }
                self.setExecutionWorkStage(.upload, for: executionID)
                guard let backupBridge = self.backupBridge else { return }
                let scope = self.session.consumePendingUploadScope()
                let runConfigurationOverride = self.activeExecutionSettingsSnapshot()
                    .makeUploadRunConfiguration()
                let result = await backupBridge.runUpload(
                    scope: scope,
                    runConfigurationOverride: runConfigurationOverride,
                    onMonthUploaded: self.makeUploadMonthFinalizer(),
                    pendingAssetIDsOnPause: { [weak self] in
                        self?.session.assetIDsAwaitingInlineComplementResume() ?? []
                    }
                ) { [weak self] progress in
                    self?.handleUploadProgress(progress)
                }
                guard !Task.isCancelled else { return }
                guard await self.handleUploadResult(result, terminationBridge: terminationBridge) else { return }
                guard !Task.isCancelled else { return }
            }

            self.setExecutionWorkStage(.preflight, for: executionID)
            await self.runDownloadPhase(
                terminationControl: terminationBridge.control,
                executionID: executionID
            )
        }
        executionTask = ExecutionTaskHandle(id: executionID, task: task)
        executionWorkStage = (executionID, .preflight)
    }

    func exportPeerAssets(_ identifiers: [String], to peer: HomePeerConnection,
                          plan: PeerLibraryProtocol.ExportPlan) async throws {
        guard let transferSession = peer.transfer.sessionID else { throw PeerTransferError.disconnected }
        try peer.validateTransferSession(transferSession)
        let reusesClaim = peerDestination === peer && peerPassive && executionClaim != nil && !peer.transfer.working
        let continuesPlan = reusesClaim && peerExecution?.exportPlan?.id == plan.id
        let resumesBatch = continuesPlan && peerExecution?.exportPlan == plan && peerExecution?.exportIdentifiers == identifiers
        guard peerServiceTask == nil, exitSettlementTask == nil,
              reusesClaim || (!isActive && executionClaim == nil) else { throw PeerLibraryError.busy }
        if !reusesClaim {
            guard let claim = appRuntimeFlags.tryEnterExecution() else { throw PeerLibraryError.busy }
            executionClaim = claim
        }
        if !continuesPlan || executionSettingsSnapshot == nil {
            executionSettingsSnapshot = ExecutionSettingsSnapshot.fromCurrentSettings(profile: nil,
                monthGroupingTimeZone: dataAccess.localMonthGroupingTimeZone())
        }
        resetPeerControl()
        peerExecution = .exporting(peer, identifiers: identifiers, plan: plan)
        let task = Task { @MainActor [self] in
            if !resumesBatch { try await peer.transfer.discardOutgoing() }
            let groups = await dataAccess.assetMonths(Set(identifiers))
            try Task.checkCancellation()
            guard groups.values.reduce(0, { $0 + $1.count }) == Set(identifiers).count else { throw PeerLibraryError.notFound }
            if resumesBatch { peerExecutionProgress.beginRemainingSegment() }
            else { peerExecutionProgress = .init(weights: [.transfer: 1]) }
            session.enter(backup: groups.keys.sorted(), download: [], complement: [], localAssetIDs: { groups[$0] ?? [] })
            resetTransferMetricsForExecution(expectsUpload: true, downloadMonths: [])
            startTransferMetricsRefreshLoop()
            peerObservation = peer.transfer.$snapshot.dropFirst().sink { [weak self] in self?.handlePeerProgress($0) }
            if !continuesPlan || sessionLogStreamContinuation == nil {
                logEntries.removeAll(keepingCapacity: true)
                startSessionLogWriter(kind: .manual)
            }
            notifyStateChanged()
            executionTerminationBridge = HomeExecutionTerminationBridge()
            let ordered = groups.keys.sorted().flatMap { (groups[$0] ?? []).sorted() }
            try await peer.upload(identifiers: ordered,
                allowNetworkAccess: activeExecutionSettingsSnapshot().iCloudPhotoBackupMode.allowsNetworkAccess, in: transferSession)
            try Task.checkCancellation()
            for month in groups.keys { session.completeComplementMonthUpload(month) }
            session.finishExecution()
            deactivateTransferMetrics(notify: false)
            refreshTerminalStatus()
            notifyStateChanged()
        }
        peerServiceTask = task
        defer { peerServiceTask = nil; peerUploadMonth = nil }
        do {
            try await withTaskCancellationHandler { try await task.value } onCancel: { task.cancel() }
        } catch {
            await peer.transfer.awaitDrain()
            if peerDestination === peer {
                deactivateTransferMetrics(notify: false)
                if !session.isActive, let claim = executionClaim {
                    executionClaim = nil
                    peerExecution = nil
                    appRuntimeFlags.exitExecution(claim)
                    throw error
                }
                if task.isCancelled || Task.isCancelled || error is CancellationError || !peer.isConnected { _ = session.pause() }
                else { _ = session.failExecution(reason: error.localizedDescription) }
                refreshTerminalStatus()
                notifyStateChanged()
            }
            throw error
        }
    }

    func performPeerLibraryOperation(_ peer: HomePeerConnection,
                                    operation: @MainActor () async throws -> Void) async throws {
        try Task.checkCancellation()
        try await settlePassivePeerExecution(peer)
        try Task.checkCancellation()
        guard let _ = try await appRuntimeFlags.withExecutionLease({
            try Task.checkCancellation()
            try await operation()
        }) else { throw PeerLibraryError.busy }
    }

    func settlePassivePeerExecution(_ peer: HomePeerConnection) async throws {
        if peerDestination === peer && peerPassive && peerServiceTask == nil && !peer.transfer.working {
            exit()
            await exitSettlementTask?.value
        }
        guard !isActive else { throw PeerLibraryError.busy }
    }

    private func runPeerExecution(_ peer: HomePeerConnection, termination: HomeExecutionTerminationBridge,
                                  executionID: UUID) async {
        do {
            let transferSession = try await peer.requireTransferSession()
            if peerComparisonSession != transferSession {
                transientControlState = .starting
                setStatusText(String(localized: "home.execution.log.indexStatus"))
                defer {
                    if transientControlState == .starting {
                        transientControlState = nil
                        notifyStateChanged()
                    }
                }
                let backup = session.backupMonths, download = session.downloadMonths, complement = session.complementMonths
                let selected = session.uploadAssetIDsByMonth
                let liveIDs = Set(await dataAccess.assetMonths(session.uploadScopeAssetIDs).values.joined())
                if peerComparisonSession != nil {
                    session.enter(backup: backup, download: download, complement: complement,
                        localAssetIDs: { (selected[$0] ?? []).intersection(liveIDs) })
                    peerUploadPlan = nil
                    peerDownloadPlans.removeAll()
                    peerExecutionProgress = makePeerProgress(peer, backup: backup, download: download, complement: complement)
                    resetTransferMetricsForExecution(expectsUpload: session.shouldRunUploadPhase,
                        downloadMonths: plannedDownloadMonthsForTransferMetrics())
                }
                if !download.isEmpty || !complement.isEmpty {
                    try await preparePeerComparison()
                } else {
                    try await preparePeerComparison(handles: liveIDs)
                }
                if !backup.isEmpty || !complement.isEmpty {
                    try await peer.prepareRemoteComparison(in: transferSession)
                } else {
                    try await peer.refreshCatalog()
                }
                try peer.validateTransferSession(transferSession)
                session.markLocalIndexPreflightCompleted()
                peerComparisonSession = transferSession
            }
            let uploadMonths = (session.backupMonths + session.complementMonths).sorted()
            for month in uploadMonths where session.monthPlans[month]?.isTerminal != true {
                try Task.checkCancellation()
                let phase = session.monthPlans[month]?.phase
                if phase != .uploadDone && phase != .downloading && phase != .downloadPaused {
                    setExecutionWorkStage(.upload, for: executionID)
                    try await uploadPeerMonth(month, peer: peer, in: transferSession)
                }
                if session.monthPlans[month]?.needsDownload == true {
                    setExecutionWorkStage(.download, for: executionID)
                    try await downloadPeerMonth(month, peer: peer, in: transferSession)
                }
            }
            if session.shouldRunUploadPhase {
                _ = session.handleUploadResult(.completed(failedCountByMonth: [:]))
            }
            let remaining = session.remainingDownloadMonths()
            if !remaining.isEmpty { session.beginDownloadPhase() }
            for month in remaining {
                try Task.checkCancellation()
                setExecutionWorkStage(.download, for: executionID)
                try await downloadPeerMonth(month, peer: peer, in: transferSession)
            }
            try Task.checkCancellation()
            guard !termination.shouldDrain else { return }
            session.finishExecution()
            if !session.backupMonths.isEmpty { peer.requestCatalogRefresh() }
            appendInfoLog(String(localized: "home.execution.log.allTasksComplete"))
            deactivateTransferMetrics(notify: false)
            refreshTerminalStatus(notifyState: false)
            notifyStateChanged()
        } catch {
            await peer.transfer.awaitDrain()
            guard !Task.isCancelled, !termination.shouldDrain else { return }
            deactivateTransferMetrics(notify: false)
            let pauseStatus: String?
            if case .stagingRetryFailed? = error as? PeerTransferError {
                pauseStatus = error.localizedDescription
            } else if !peer.isConnected || error is CancellationError {
                pauseStatus = String(localized: "home.execution.paused")
            } else {
                pauseStatus = nil
            }
            if let pauseStatus {
                _ = session.pause()
                appendWarningLog(error.localizedDescription)
                setStatusText(pauseStatus)
            } else {
                _ = session.failExecution(reason: error.localizedDescription)
                setErrorStatus(error.localizedDescription, log: error.localizedDescription)
                onAlert?(String(localized: "common.error"), error.localizedDescription)
            }
            notifyStateChanged()
        }
    }

    private func uploadPeerMonth(_ month: LibraryMonthKey, peer: HomePeerConnection, in transferSession: UUID) async throws {
        try peer.validateTransferSession(transferSession)
        let plan: PeerUploadPlan
        if let existing = peerUploadPlan, existing.month == month { plan = existing }
        else {
            let identifiers = (session.uploadAssetIDsByMonth[month] ?? []).sorted()
            let alreadyPresent = try await peerUploadMatches(identifiers, peer: peer)
            let pending = identifiers.filter { !alreadyPresent.contains($0) }
            plan = PeerUploadPlan(month: month, identifiers: pending, alreadyPresent: identifiers.count - pending.count)
            peerUploadPlan = plan
        }
        if !plan.identifiers.isEmpty {
            peerUploadMonth = month
            defer { peerUploadMonth = nil }
            try await peer.upload(identifiers: plan.identifiers,
                allowNetworkAccess: activeExecutionSettingsSnapshot().iCloudPhotoBackupMode.allowsNetworkAccess, in: transferSession)
        }
        try Task.checkCancellation()
        var counts = session.processedCountByMonth
        counts[month] = plan.total
        session.handleUploadProgress(.init(newlyStartedMonths: [], newlyCompletedMonths: [month],
            newlyLocalUploadDoneMonths: [], newlyICloudUploadStartedMonths: [], processedCountByMonth: counts))
        peerUploadPlan = nil
        peerExecutionProgress.finish(.upload(month))
        refreshPeerProgress()
        notifyStateChanged()
        if !plan.identifiers.isEmpty, session.monthPlans[month]?.needsDownload == true {
            try await peer.refreshCatalog()
        }
        try Task.checkCancellation()
    }

    private func peerUploadMatches(_ identifiers: [String], peer: HomePeerConnection) async throws -> Set<String> {
        guard !identifiers.isEmpty else { return [] }
        while true {
            try await peer.refreshCatalogIfNeeded()
            guard let view = peer.catalog.currentView() else { throw PeerLibraryError.stale }
            let matches = try await dataAccess.peerUploadMatches(identifiers, view)
            try Task.checkCancellation()
            if peer.catalog.currentView()?.snapshot.revision == view.snapshot.revision { return matches }
        }
    }

    private func downloadPeerMonth(_ month: LibraryMonthKey, peer: HomePeerConnection, in transferSession: UUID) async throws {
        try peer.validateTransferSession(transferSession)
        session.beginDownloadMonth(month)
        setStatusText(String(localized: "home.execution.downloading"))
        notifyStateChanged()
        let plan: PeerDownloadPlan
        if let existing = peerDownloadPlans[month] { plan = existing }
        else {
            try await peer.refreshCatalogIfNeeded()
            guard let view = peer.catalog.currentView() else { throw PeerLibraryError.stale }
            let handles = view.assets(in: month).map(\.handle)
            let comparison = try await peer.prepareRemoteDownload(handles, in: transferSession)
            let matches = try await dataAccess.peerDownloadMatches(handles, comparison)
            try peer.validateTransferSession(transferSession)
            let pending = handles.filter { !matches.contains($0) }
            plan = PeerDownloadPlan(handles: pending, total: handles.count, alreadyPresent: matches.count)
            peerDownloadPlans[month] = plan
        }
        session.updateDownloadProgress(month, completed: plan.alreadyPresent, total: plan.total)
        peerExecutionProgress.record(.download(month), completed: plan.alreadyPresent, total: plan.total)
        refreshPeerProgress()
        if !plan.handles.isEmpty {
            try await peer.download(handles: plan.handles, in: transferSession, planID: plan.id) { [weak self] completed in
                guard let self, self.peerDestination === peer else { return }
                self.session.updateDownloadProgress(month, completed: plan.alreadyPresent + completed, total: plan.total)
                self.peerExecutionProgress.record(.download(month), completed: plan.alreadyPresent + completed, total: plan.total)
                self.refreshPeerProgress()
                self.notifyStateChanged()
            }
        }
        try Task.checkCancellation()
        await dataRefresher.refreshLocalIndexAndNotify([])
        try Task.checkCancellation()
        session.completeDownloadMonth(month)
        peerDownloadPlans[month] = nil
        peerExecutionProgress.finish(.download(month))
        refreshPeerProgress()
        notifyStateChanged()
    }

    // MARK: - Upload Phase

    private func handleUploadProgress(_ progress: BackupSessionAsyncBridge.UploadProgress) {
        session.handleUploadProgress(progress)
        if transientControlState == nil, let text = phaseStatusText() {
            setStatusText(text, notifyState: false)
        }
        notifyStateChanged()
    }

    @discardableResult
    private func handleUploadResult(
        _ result: BackupSessionAsyncBridge.UploadResult,
        terminationBridge: HomeExecutionTerminationBridge
    ) async -> Bool {
        if case .failed = session.phase {
            if transientControlState == .pausing {
                transientControlState = nil
            }
            notifyStateChanged()
            return false
        }
        let outcome = terminationBridge.resolveUploadResult(result, session: &session)
        if transientControlState == .pausing {
            transientControlState = nil
        }
        switch outcome {
        case .continueToDownload:
            if transientControlState == .stopping || terminationBridge.shouldDrain {
                return false
            }
            appendInfoLog(String(localized: "home.execution.log.uploadPhaseCompleteStartDownload"))
            setStatusText(String(localized: "home.execution.preparingDownload"))
            _ = await dataRefresher.syncRemoteDataAndWait()
            guard !Task.isCancelled else { return false }
            notifyStateChanged()
            return true
        case .paused:
            deactivateTransferMetrics(notify: false)
            appendWarningLog(String(localized: "home.execution.log.executionPaused"))
            setStatusText(String(localized: "home.execution.paused"), notifyState: false)
            notifyStateChanged()
            // Inline complement failures settle with the upload run.
            presentPendingSkipDecisionIfAny()
            return false
        case .failed(let alert):
            deactivateTransferMetrics(notify: false)
            setErrorStatus(alert.message, log: String(format: String(localized: "home.execution.log.uploadPhaseFailed"), alert.message))
            notifyStateChanged()
            onAlert?(alert.title, alert.message)
            return false
        case .exit:
            appendWarningLog(String(localized: "home.execution.log.stopped"))
            exitAfterExecutionTaskSettles()
            return false
        case .finished:
            appendInfoLog(String(localized: "home.execution.log.executionPhaseDoneSyncing"))
            _ = await dataRefresher.syncRemoteDataAndWait()
            guard !Task.isCancelled else { return false }
            appendInfoLog(String(localized: "home.execution.log.allTasksComplete"))
            deactivateTransferMetrics(notify: false)
            refreshTerminalStatus(notifyState: false)
            notifyStateChanged()
            return false
        }
    }

    // MARK: - Download Phase

    private func runDownloadPhase(
        terminationControl: ExecutionTerminationControl,
        executionID: UUID
    ) async {
        if terminationControl.shouldDrain { return }
        let remaining = session.remainingDownloadMonths()
        guard !remaining.isEmpty else {
            session.finishExecution()
            appendInfoLog(String(localized: "home.execution.log.allTasksComplete"))
            deactivateTransferMetrics(notify: false)
            refreshTerminalStatus(notifyState: false)
            notifyStateChanged()
            return
        }

        guard let context = makeDownloadContext() else {
            let alert = session.failForMissingConnection()
            deactivateTransferMetrics(notify: false)
            setErrorStatus(alert.message, log: String(format: String(localized: "home.execution.log.executionFailed"), alert.message))
            notifyStateChanged()
            onAlert?(alert.title, alert.message)
            return
        }

        session.beginDownloadPhase()
        appendInfoLog(String(format: String(localized: "home.execution.log.startDownloadPhase"), remaining.count))
        setStatusText(phaseStatusText() ?? String(localized: "home.execution.downloading"), notifyState: false)
        if estimatedDownloadTotalBytes == nil {
            updateEstimatedDownloadTotalBytes(await estimatedDownloadBytes(for: plannedDownloadMonthsForTransferMetrics(), profile: context.profile))
        }
        notifyStateChanged()

        let completed: Bool
        do {
            completed = try await dependencies.backupCoordinator.withDownloadVerificationPlan(
                profile: context.profile,
                password: context.password,
                workerCountOverride: activeExecutionSettingsSnapshot().uploadWorkerCountOverride,
                terminationControl: terminationControl
            ) { verifier in
                await self.runDownloadMonths(
                    remaining,
                    context: context,
                    terminationControl: terminationControl,
                    executionID: executionID,
                    usesExistingTransferPlan: true,
                    verifyMonth: { month in try await verifier.verify(month: month) }
                )
            }
        } catch {
            if RemoteFaultLite.classify(error) == .cancelled { return }
            completed = await runDownloadMonths(
                remaining,
                context: context,
                terminationControl: terminationControl,
                executionID: executionID,
                usesExistingTransferPlan: true
            )
        }

        if completed, !Task.isCancelled, !terminationControl.shouldDrain {
            session.finishExecution()
            appendInfoLog(String(localized: "home.execution.log.allTasksComplete"))
            deactivateTransferMetrics(notify: false)
            refreshTerminalStatus(notifyState: false)
            notifyStateChanged()
        }
    }

    private func runDownloadMonths(
        _ months: [LibraryMonthKey],
        context: DownloadWorkflowHelper.Context,
        terminationControl: ExecutionTerminationControl,
        executionID: UUID,
        usesExistingTransferPlan: Bool = false,
        verifyMonth: ((LibraryMonthKey) async throws -> Void)? = nil
    ) async -> Bool {
        for month in months {
            if Task.isCancelled || terminationControl.shouldDrain { return false }
            let shouldContinue = await runDownloadMonth(
                month,
                context: context,
                terminationControl: terminationControl,
                executionID: executionID,
                phaseLabel: session.phaseLabel(for: month),
                usesExistingTransferPlan: usesExistingTransferPlan,
                verifyMonth: verifyMonth
            )
            if !shouldContinue { return false }
            if terminationControl.shouldDrain { return false }
        }
        return true
    }

    private func estimatedDownloadBytes(for months: [LibraryMonthKey], profile: ServerProfileRecord) async -> Int64? {
        let query = HomeRemoteMonthQuery(profileKey: RemoteIndexSyncService.remoteProfileKey(profile))
        var totalBytes: Int64 = 0
        for month in months {
            guard !Task.isCancelled else { return nil }
            guard let remoteItems = try? await dataAccess.remoteOnlyItems(month, query) else { return nil }
            let items = downloadRunProgress.pendingItems(remoteItems, in: month)
            totalBytes += DownloadWorkflowHelper.estimatedDownloadBytes(for: items, incompletePolicy: incompleteDownloadPolicy) ?? 0
        }
        return totalBytes
    }

    private func runDownloadMonth(
        _ month: LibraryMonthKey,
        context: DownloadWorkflowHelper.Context,
        terminationControl: ExecutionTerminationControl,
        executionID: UUID,
        phaseLabel: String,
        usesExistingTransferPlan: Bool = false,
        verifyMonth: ((LibraryMonthKey) async throws -> Void)? = nil
    ) async -> Bool {
        do {
            try await downloadMonthGate.acquire(shouldDrain: { terminationControl.shouldDrain })
        } catch {
            return false
        }
        defer { downloadMonthGate.release() }
        if Task.isCancelled || terminationControl.shouldDrain { return false }
        session.beginDownloadMonth(month)
        appendInfoLog(String(format: String(localized: "home.execution.log.startDownloadMonth"), phaseLabel, month.displayText))
        let complementLabelOverride: String? = session.complementMonths.contains(month)
            ? String(localized: "home.execution.complementing")
            : nil
        let monthStatus = phaseStatusText(phaseLabelOverride: complementLabelOverride)
            ?? fallbackPhaseLabel()
        setStatusText(monthStatus, notifyState: false)
        notifyStateChanged()

        let assetIDs = dataAccess.localAssetIDs(month)
        let result = await downloadRemoteMonth(
            month,
            assetIDs: assetIDs,
            context: context,
            terminationControl: terminationControl,
            executionID: executionID,
            usesExistingTransferPlan: usesExistingTransferPlan,
            verifyMonth: verifyMonth
        )
        switch applyDownloadResult(result, month: month, phaseLabel: phaseLabel) {
        case .success, .failed:
            return true
        case .fatal, .cancelled:
            return false
        }
    }

    private func notifyStateChanged() {
        onStateChanged?()
        for observer in stateObservers.values {
            observer()
        }
    }

    @discardableResult
    func addStateObserver(_ observer: @escaping @MainActor () -> Void) -> UUID {
        let id = UUID()
        stateObservers[id] = observer
        return id
    }

    func removeStateObserver(_ id: UUID) {
        stateObservers[id] = nil
    }

    private func shouldRunLocalIndexPreflight() -> Bool {
        if peerDestination != nil { return true }
        if session.requiresCompleteLocalIndexBeforeExecution { return true }
        return activeExecutionSettingsSnapshot().iCloudPhotoBackupMode != .disable
    }

    private func prepareLocalIndexIfNeeded(
        terminationControl: ExecutionTerminationControl,
        assetIDs suppliedAssetIDs: Set<String>? = nil,
        requiresComplete suppliedRequirement: Bool? = nil
    ) async -> Bool {

        let settings = activeExecutionSettingsSnapshot()
        let assetIDs = suppliedAssetIDs ?? assetIDsForLocalHashIndexPreflight()
        let requiresComplete = suppliedRequirement ?? session.requiresCompleteLocalIndexBeforeExecution
        guard !assetIDs.isEmpty else {
            session.markLocalIndexPreflightCompleted()
            return true
        }

        do {
            let progressHandler = makePreflightProgressHandler()
            appendInfoLog(String(format: String(localized: "home.execution.log.startIndex"), assetIDs.count))
            setStatusText(String(localized: "home.execution.log.indexStatus"))
            let initialResult = try await localHashIndexBuildService.buildIndex(
                for: assetIDs,
                workerCount: Self.localIndexPreflightWorkerCount,
                allowNetworkAccess: false,
                progressHandler: progressHandler,
                tickHandler: nil
            )
            guard !Task.isCancelled, !terminationControl.shouldDrain else { return false }

            if !initialResult.readyAssetIDs.isEmpty {
                appendDebugLog(String(format: String(localized: "home.execution.log.indexWriteback"), initialResult.readyAssetIDs.count))
                await dataRefresher.refreshLocalIndexAndNotify(initialResult.readyAssetIDs)
                guard !Task.isCancelled, !terminationControl.shouldDrain else { return false }
                appendDebugLog(String(format: String(localized: "home.execution.log.indexRefreshDone"), initialResult.readyAssetIDs.count))
            }

            let result: LocalHashIndexBuildResult
            if requiresComplete,
               !initialResult.unavailableAssetIDs.isEmpty,
               settings.iCloudPhotoBackupMode == .enable {
                appendWarningLog(String(format: String(localized: "home.execution.log.icloudFound"), initialResult.unavailableAssetIDs.count))
                var iCloudResult = try await localHashIndexBuildService.buildIndex(
                    for: initialResult.unavailableAssetIDs,
                    workerCount: Self.localIndexICloudPreflightWorkerCount,
                    allowNetworkAccess: true,
                    progressHandler: progressHandler,
                    tickHandler: nil
                )
                guard !Task.isCancelled, !terminationControl.shouldDrain else { return false }

                if !iCloudResult.readyAssetIDs.isEmpty {
                    appendDebugLog(String(format: String(localized: "home.execution.log.icloudWriteback"), iCloudResult.readyAssetIDs.count))
                    await dataRefresher.refreshLocalIndexAndNotify(iCloudResult.readyAssetIDs)
                    guard !Task.isCancelled, !terminationControl.shouldDrain else { return false }
                    appendDebugLog(String(format: String(localized: "home.execution.log.icloudRefreshDone"), iCloudResult.readyAssetIDs.count))
                }

                // Ride out a transient iCloud-fetch wobble: retry the still-unavailable set within a bounded
                // number of passes so one blip doesn't fail an otherwise-complete index.
                var iCloudAttempt = 1
                while !iCloudResult.unavailableAssetIDs.isEmpty, iCloudAttempt < Self.maxICloudPreflightAttempts {
                    guard !Task.isCancelled, !terminationControl.shouldDrain else { return false }
                    try? await Task.sleep(nanoseconds: Self.iCloudPreflightRetryBackoffNanos)
                    guard !Task.isCancelled, !terminationControl.shouldDrain else { return false }
                    let retry = try await localHashIndexBuildService.buildIndex(
                        for: iCloudResult.unavailableAssetIDs,
                        workerCount: Self.localIndexICloudPreflightWorkerCount,
                        allowNetworkAccess: true,
                        progressHandler: progressHandler,
                        tickHandler: nil
                    )
                    guard !Task.isCancelled, !terminationControl.shouldDrain else { return false }
                    if !retry.readyAssetIDs.isEmpty {
                        await dataRefresher.refreshLocalIndexAndNotify(retry.readyAssetIDs)
                        guard !Task.isCancelled, !terminationControl.shouldDrain else { return false }
                    }
                    iCloudResult = mergedLocalIndexBuildResult(initial: iCloudResult, iCloudRecovery: retry)
                    iCloudAttempt += 1
                }

                result = mergedLocalIndexBuildResult(
                    initial: initialResult,
                    iCloudRecovery: iCloudResult
                )
            } else {
                result = initialResult
            }

            session.markLocalIndexPreflightCompleted()
            appendLog(
                String(format: String(localized: "home.execution.log.indexComplete"), result.readyAssetIDs.count, result.unavailableAssetIDs.count, result.failedAssetIDs.count),
                level: result.incompleteAssetIDs.isEmpty ? .info : .warning
            )

            if requiresComplete,
               !result.incompleteAssetIDs.isEmpty {
                let message = makeLocalIndexIncompleteMessage(
                    from: result,
                    iCloudPhotoBackupMode: settings.iCloudPhotoBackupMode
                )
                let alert = session.failExecution(reason: message)
                transientControlState = nil
                deactivateTransferMetrics(notify: false)
                setErrorStatus(message, log: String(format: String(localized: "home.execution.log.executionFailed"), message))
                notifyStateChanged()
                onAlert?(alert.title, alert.message)
                return false
            }

            setStatusText(session.shouldRunUploadPhase ? String(localized: "home.execution.preparingUpload") : String(localized: "home.execution.preparingDownload"), notifyState: false)
            return true
        } catch is CancellationError {
            return false
        } catch {
            if Task.isCancelled || terminationControl.shouldDrain {
                return false
            }
            let errorMessage = UserFacingErrorLocalizer.message(
                for: error,
                profile: dependencies.appSession.activeProfile
            )
            let message = String(format: String(localized: "home.execution.log.indexFailed"), errorMessage)
            let alert = session.failExecution(reason: message)
            transientControlState = nil
            deactivateTransferMetrics(notify: false)
            setErrorStatus(message, log: String(format: String(localized: "home.execution.log.executionFailed"), message))
            notifyStateChanged()
            onAlert?(alert.title, alert.message)
            return false
        }
    }

    private func activeExecutionSettingsSnapshot() -> ExecutionSettingsSnapshot {
        if let executionSettingsSnapshot {
            return executionSettingsSnapshot
        }

        let snapshot = ExecutionSettingsSnapshot.fromCurrentSettings(
            profile: dependencies.appSession.activeProfile,
            monthGroupingTimeZone: dataAccess.localMonthGroupingTimeZone()
        )
        executionSettingsSnapshot = snapshot
        return snapshot
    }

    /// Upload months read frozen IDs (the work plan is fixed at session.enter; PHChange
    /// additions mid-run shouldn't expand it). Pure-download months read live IDs so
    /// assets uploaded earlier in the same run are recognized and not re-downloaded.
    private func assetIDsForLocalHashIndexPreflight() -> Set<String> {
        var assetIDs = session.uploadScopeAssetIDs
        let uploadMonths = Set(session.backupMonths).union(session.complementMonths)
        for month in session.monthPlans.keys where !uploadMonths.contains(month) {
            assetIDs.formUnion(dataAccess.localAssetIDs(month))
        }
        return assetIDs
    }

    private func makeLocalIndexIncompleteMessage(
        from result: LocalHashIndexBuildResult,
        iCloudPhotoBackupMode: ICloudPhotoBackupMode
    ) -> String {
        LocalIndexIncompleteError(
            result: result,
            iCloudPhotoBackupMode: iCloudPhotoBackupMode
        ).localizedDescription
    }

    private func mergedLocalIndexBuildResult(
        initial: LocalHashIndexBuildResult,
        iCloudRecovery: LocalHashIndexBuildResult
    ) -> LocalHashIndexBuildResult {
        LocalHashIndexBuildResult(
            requestedAssetIDs: initial.requestedAssetIDs,
            readyAssetIDs: initial.readyAssetIDs.union(iCloudRecovery.readyAssetIDs),
            unavailableAssetIDs: iCloudRecovery.unavailableAssetIDs,
            failedAssetIDs: initial.failedAssetIDs.union(iCloudRecovery.failedAssetIDs),
            missingAssetIDs: initial.missingAssetIDs.union(iCloudRecovery.missingAssetIDs)
        )
    }

    private func makeUploadMonthFinalizer() -> BackupMonthFinalizer? {
        guard session.hasComplementMonths else { return nil }
        let context = makeDownloadContext()
        return { [weak self] month, uploadContext in
            guard let self else { return .cancelled }
            return await self.finalizeUploadedMonth(month, context: context, uploadContext: uploadContext)
        }
    }

    private func makeDownloadContext() -> DownloadWorkflowHelper.Context? {
        guard let profile = dependencies.appSession.activeProfile,
              let password = profile.resolvedSessionCredential(from: dependencies.appSession) else {
            return nil
        }
        return DownloadWorkflowHelper.Context(profile: profile, password: password)
    }

    private func finalizeUploadedMonth(
        _ month: LibraryMonthKey,
        context: DownloadWorkflowHelper.Context?,
        uploadContext: BackupMonthUploadContext
    ) async -> BackupMonthFinalizationResult {
        guard session.monthPlans[month]?.needsUpload == true,
              session.monthPlans[month]?.needsDownload == true,
              session.monthPlans[month]?.isTerminal != true else {
            return .success
        }
        guard !Task.isCancelled, uploadContext.terminationControl?.shouldDrain != true else {
            markComplementMonthPendingForResume(month)
            return .cancelled
        }

        let phaseLabel = session.phaseLabel(for: month)
        session.completeComplementMonthUpload(month)
        notifyStateChanged()
        do {
            try await downloadMonthGate.acquire(shouldDrain: { uploadContext.terminationControl?.shouldDrain == true })
        } catch {
            markComplementMonthPendingForResume(month)
            return .cancelled
        }
        defer { downloadMonthGate.release() }
        guard session.monthPlans[month]?.isTerminal != true else { return .cancelled }
        guard !Task.isCancelled, uploadContext.terminationControl?.shouldDrain != true else {
            markComplementMonthPendingForResume(month)
            return .cancelled
        }
        session.beginDownloadMonth(month)
        appendInfoLog(String(format: String(localized: "home.execution.log.uploadDoneStartPhase"), phaseLabel, month.displayText))
        let complementLabel = String(localized: "home.execution.complementing")
        let monthStatus = phaseStatusText(phaseLabelOverride: complementLabel) ?? complementLabel
        setStatusText(monthStatus, notifyState: false)
        notifyStateChanged()

        guard let context else {
            let message = String(localized: "home.execution.notConnected")
            session.failDownloadMonth(month, reason: message)
            setErrorStatus(message, log: String(format: String(localized: "home.execution.log.downloadFailed"), phaseLabel, month.displayText, message))
            notifyStateChanged()
            onAlert?(String(format: String(localized: "home.execution.log.phaseFailed"), phaseLabel), String(format: String(localized: "home.execution.log.phaseFailedDetail"), month.displayText, message))
            return .failed(message)
        }

        let assetIDs = dataAccess.localAssetIDs(month)
        let result = await downloadRemoteMonth(
            month,
            assetIDs: assetIDs,
            context: context,
            terminationControl: uploadContext.terminationControl,
            uploadContext: uploadContext
        )
        let finalization = applyDownloadResult(result, month: month, phaseLabel: phaseLabel)
        if case .cancelled = finalization {
            markComplementMonthPendingForResume(month)
        }
        return finalization
    }

    private func markComplementMonthPendingForResume(_ month: LibraryMonthKey) {
        backupBridge?.markAssetIDsPendingForResume(session.uploadAssetIDsByMonth[month] ?? [])
    }

    private func handleRestoreItemFailure(
        month: LibraryMonthKey,
        failure: RestoreItemFailure
    ) {
        appendWarningLog(String(format: String(localized: "home.execution.log.downloadItemFailed"), month.displayText, failure.displayName, failure.reason))
        print("[HomeExecutionCoordinator] download item failed, pausing for skip decision: month=\(month.displayText), item=\(failure.displayName), reason=\(failure.reason)")
        // Preserve a user-initiated stop through settlement.
        guard transientControlState != .stopping else { return }
        // Concurrent failures must not replace the pending decision.
        guard pendingSkipDecision == nil else { return }
        pendingSkipDecision = (UUID(), month, failure)
        pause()
    }

    private func clearPendingSkipDecision() {
        skipDecisionTask?.cancel()
        skipDecisionTask = nil
        pendingSkipDecision = nil
    }

    private func presentPendingSkipDecisionIfAny() {
        guard let pending = pendingSkipDecision,
              skipDecisionTask == nil else { return }
        let request = onSkipDecisionRequest
        skipDecisionTask = Task { @MainActor [weak self] in
            let skip = await request?(pending.month, pending.failure) ?? false
            guard !Task.isCancelled else { return }
            self?.resolvePendingSkipDecision(skip: skip, id: pending.id)
        }
    }

    private func resolvePendingSkipDecision(skip: Bool, id: UUID) {
        guard let pending = pendingSkipDecision,
              pending.id == id else { return }
        skipDecisionTask = nil
        pendingSkipDecision = nil
        guard skip else {
            stop()
            return
        }
        downloadRunProgress.recordSkipped(pending.failure.identity, displayName: pending.failure.displayName, in: pending.month)
        appendInfoLog(String(format: String(localized: "home.execution.log.downloadItemSkipped"), pending.failure.displayName))
        resume()
    }

    func downloadRemoteMonth(
        _ month: LibraryMonthKey,
        assetIDs: Set<String>,
        context: DownloadWorkflowHelper.Context,
        terminationControl: ExecutionTerminationControl?,
        executionID: UUID? = nil,
        uploadContext: BackupMonthUploadContext? = nil,
        usesExistingTransferPlan: Bool = false,
        verifyMonth: ((LibraryMonthKey) async throws -> Void)? = nil
    ) async -> DownloadMonthResult {
        if let executionID {
            setExecutionWorkStage(.preflight, for: executionID)
        }
        appendInfoLog(String(format: String(localized: "home.execution.log.syncRemoteIndex"), month.displayText))
        _ = await dataRefresher.syncRemoteDataAndWait()
        if Task.isCancelled || terminationControl?.shouldDrain == true { return .cancelled }
        if !assetIDs.isEmpty {
            appendDebugLog(String(format: String(localized: "home.execution.log.refreshLocalIndex"), month.displayText))
            await dataRefresher.refreshLocalIndexAndNotify(assetIDs)
            if Task.isCancelled || terminationControl?.shouldDrain == true { return .cancelled }
        }

        var query = HomeRemoteMonthQuery(profileKey: RemoteIndexSyncService.remoteProfileKey(context.profile))
        do {
            if let verifyMonth {
                try await verifyMonth(month)
            } else {
                // In-run finalizer (uploadContext present, Lite) reuses the run's outer write lease.
                try await dependencies.backupCoordinator.verifyMonth(
                    profile: context.profile,
                    password: context.password,
                    month: month,
                    reusing: uploadContext
                )
            }
        } catch {
            if RemoteFaultLite.classify(error) == .cancelled { return .cancelled }
            let message = context.profile.userFacingStorageErrorMessage(error)
            print("[HomeExecutionCoordinator] month verify FAILED: \(month.displayText), reason=\(message)")
            print("[HomeExecutionCoordinator] verify error detail: \(RestoreService.diagnosticDescription(of: error))")
            appendWarningLog(String.localizedStringWithFormat(
                String(localized: "manifest.log.reconcileFailed"),
                month.displayText,
                message
            ))
            if let liteError = error as? LiteRepoError, liteError.isUploadFailFast {
                return .fatal(message, liteError)
            }
            if !Self.shouldContinueDownloadAfterVerifyFailure(error) {
                return .failed(message)
            }
            query.allowsLastConfirmed = true
        }
        if Task.isCancelled || terminationControl?.shouldDrain == true { return .cancelled }

        let remoteItems: [RemoteAlbumItem]
        do {
            remoteItems = downloadRunProgress.pendingItems(try await dataAccess.remoteOnlyItems(month, query), in: month)
        } catch {
            if error is CancellationError || Task.isCancelled || terminationControl?.shouldDrain == true {
                return .cancelled
            }
            return .failed(error.localizedDescription)
        }
        appendDebugLog(String(format: String(localized: "home.execution.log.pendingDownload"), month.displayText, remoteItems.count))
        guard let downloadHelper else { return .cancelled }
        if !usesExistingTransferPlan, estimatedDownloadTotalBytes == nil {
            let plannedMonths = plannedDownloadMonthsForTransferMetrics()
            if plannedMonths.isEmpty {
                updateEstimatedDownloadTotalBytes(DownloadWorkflowHelper.estimatedDownloadBytes(for: remoteItems) ?? 0)
            } else {
                updateEstimatedDownloadTotalBytes(await estimatedDownloadBytes(for: plannedMonths, profile: context.profile))
            }
        }
        if let executionID {
            setExecutionWorkStage(.download, for: executionID)
        }
        let result = await downloadHelper.downloadItems(
            remoteItems,
            context: context,
            incompletePolicy: incompleteDownloadPolicy,
            shouldDrain: { terminationControl?.shouldDrain == true },
            onTransferState: { [weak self] state in
                self?.updateTransferMetrics(state)
            },
            onItemFailed: { [weak self] failure in
                await self?.handleRestoreItemFailure(month: month, failure: failure)
            }
        ) { [weak self] restoredItem in
            guard let self else { return }
            self.downloadRunProgress.recordRestored(restoredItem.identity, in: month)
        }
        return result
    }

    nonisolated static func shouldContinueDownloadAfterVerifyFailure(_ error: Error) -> Bool {
        // A retryable underlying fault does not make a proven-invalid manifest safe to restore.
        if let failure = MonthManifestStore.VerificationFailure(error) {
            return failure == .downloadFailed && RemoteFaultLite.classify(error) != .cancelled
        }
        if MonthManifestStore.isConfirmedInvalidManifest(error) { return false }
        if let liteError = error as? LiteRepoError {
            return liteError.shouldContinueDownloadVerify
        }
        return RemoteFaultLite.classify(error) == .retryable
    }

    @discardableResult
    private func applyDownloadResult(
        _ result: DownloadMonthResult,
        month: LibraryMonthKey,
        phaseLabel: String
    ) -> BackupMonthFinalizationResult {
        switch result {
        case .success(_, let skippedIncompleteCount):
            // A prompt-driven skip resumes through a fresh download result.
            let skippedItems = downloadRunProgress.skippedItems(in: month)
            let skippedFailureCount = skippedItems.count
            if skippedIncompleteCount > 0 || skippedFailureCount > 0 {
                // Mark month failed so finishExecution reports partial; skip the alert — informational, not a crash.
                var reasons: [String] = []
                if skippedIncompleteCount > 0 {
                    reasons.append(String.localizedStringWithFormat(
                        String(localized: "restore.log.skippedIncomplete"),
                        month.displayText,
                        skippedIncompleteCount
                    ))
                }
                if skippedFailureCount > 0 {
                    reasons.append(String.localizedStringWithFormat(
                        String(localized: "restore.log.skippedFailedItems"),
                        month.displayText,
                        skippedFailureCount
                    ))
                    if !skippedItems.isEmpty {
                        reasons.append(skippedItems.values.sorted().joined(separator: ", "))
                    }
                }
                let reason = reasons.joined(separator: "\n")
                session.failDownloadMonth(month, reason: reason)
                appendWarningLog(reason)
                refreshTerminalStatus(notifyState: false)
                notifyStateChanged()
                return .success
            }
            session.completeDownloadMonth(month)
            appendInfoLog(String(format: String(localized: "home.execution.log.downloadDone"), phaseLabel, month.displayText))
            refreshTerminalStatus(notifyState: false)
            notifyStateChanged()
            return .success
        case .failed(let message):
            session.failDownloadMonth(month, reason: message)
            setErrorStatus(message, log: String(format: String(localized: "home.execution.log.downloadFailed"), phaseLabel, month.displayText, message))
            notifyStateChanged()
            onAlert?(String(format: String(localized: "home.execution.log.phaseFailed"), phaseLabel), String(format: String(localized: "home.execution.log.phaseFailedDetail"), month.displayText, message))
            return .failed(message)
        case .fatal(let message, let error):
            deactivateTransferMetrics(notify: false)
            _ = session.failExecution(reason: message)
            // Don't clear `transientControlState` here: settleStop's guard is `isActive` (true for `.failed`),
            // so a source-side clear would strand its auto-exit. The pause settles resolve a terminal-during-
            // settle themselves (settleDownloadPause), which keeps both pause and stop correct.
            setErrorStatus(message, log: String(format: String(localized: "home.execution.log.downloadFailed"), phaseLabel, month.displayText, message))
            notifyStateChanged()
            onAlert?(String(format: String(localized: "home.execution.log.phaseFailed"), phaseLabel), String(format: String(localized: "home.execution.log.phaseFailedDetail"), month.displayText, message))
            return .fatal(message, error)
        case .cancelled:
            return .cancelled
        }
    }

    private func handleBackupEvent(_ event: BackupEvent) {
        switch event {
        case .preparationProgress, .stageChanged:
            break
        case .log(let message, let level):
            appendLog(message, level: level)
        case .monthChanged(let change):
            let month = LibraryMonthKey(year: change.year, month: change.month)
            switch change.action {
            case .started, .iCloudUploadStarted:
                appendInfoLog(String(format: String(localized: "home.execution.log.uploadStartMonth"), month.displayText))
            case .completed:
                onUploadMonthSummary?(month, nil)
                appendInfoLog(String(format: String(localized: "home.execution.log.uploadDoneMonth"), month.displayText))
            case .localUploadCompleted:
                onUploadMonthSummary?(month, nil)
                appendInfoLog(String(format: String(localized: "home.execution.log.localUploadDoneMonth"), month.displayText))
            case .uploadFailed:
                onUploadMonthSummary?(month, nil)
            }
        case .started(let totalAssets, let totalBytes):
            updateEstimatedUploadTotalBytes(totalBytes)
            setStatusText(phaseStatusText() ?? String(localized: "home.execution.uploading"))
            appendInfoLog(String(format: String(localized: "home.execution.log.uploadPhaseStart"), totalAssets))
        case .finished(let result):
            appendLog(
                String(format: String(localized: "home.execution.log.uploadPhaseDone"), result.succeeded, result.failed, result.skipped),
                level: result.failed > 0 ? .warning : .info
            )
        case .progress(let progress):
            if let summary = progress.uploadMonthSummary {
                onUploadMonthSummary?(summary.month, summary)
            }
            appendLog(progress.effectiveLogMessage, level: progress.logLevel)
        case .transferState(let state):
            updateTransferMetrics(state)
        }
    }

    private func resetTransferMetricsForExecution(
        expectsUpload: Bool,
        downloadMonths: [LibraryMonthKey]
    ) {
        cancelDownloadEstimateTask()
        transferPlanGeneration &+= 1
        transferMetricsActive = true
        estimatedUploadTotalBytes = expectsUpload ? nil : 0
        estimatedDownloadTotalBytes = downloadMonths.isEmpty ? 0 : nil
        transferTracker.clear()
        peerTransferProgress = nil
        currentTransferMetrics = .inactive
        notifyLogObservers()
        if peerDestination == nil {
            scheduleDownloadEstimate(for: downloadMonths, generation: transferPlanGeneration)
        }
    }

    private func plannedDownloadMonthsForTransferMetrics() -> [LibraryMonthKey] {
        session.remainingDownloadMonths()
    }

    private func scheduleDownloadEstimate(for months: [LibraryMonthKey], generation: UInt64) {
        guard !months.isEmpty, let profile = dependencies.appSession.activeProfile else {
            refreshExecutionTransferTotal()
            return
        }
        downloadEstimateTask = Task { @MainActor [weak self] in
            guard let self else { return }
            let totalBytes = await self.estimatedDownloadBytes(for: months, profile: profile)
            guard !Task.isCancelled else { return }
            guard self.transferMetricsActive, self.transferPlanGeneration == generation else { return }
            self.estimatedDownloadTotalBytes = totalBytes
            self.refreshExecutionTransferTotal()
        }
    }

    private func cancelDownloadEstimateTask() {
        downloadEstimateTask?.cancel()
        downloadEstimateTask = nil
    }

    private func refreshExecutionTransferTotal() {
        guard transferMetricsActive else { return }
        let totalBytes = Self.resolvedTransferTotalBytes(
            uploadBytes: estimatedUploadTotalBytes,
            downloadBytes: estimatedDownloadTotalBytes
        )
        transferTracker.updateTotalBytes(totalBytes)
        refreshTransferMetrics()
    }

    nonisolated static func resolvedTransferTotalBytes(
        uploadBytes: Int64?,
        downloadBytes: Int64?
    ) -> Int64? {
        guard let uploadBytes, let downloadBytes else { return nil }
        let (totalBytes, overflowed) = uploadBytes.addingReportingOverflow(downloadBytes)
        guard !overflowed else { return nil }
        return totalBytes > 0 ? totalBytes : nil
    }

    private func updateEstimatedUploadTotalBytes(_ totalBytes: Int64?) {
        guard transferMetricsActive else { return }
        estimatedUploadTotalBytes = totalBytes
        refreshExecutionTransferTotal()
    }

    private func updateEstimatedDownloadTotalBytes(_ totalBytes: Int64?) {
        guard transferMetricsActive else { return }
        estimatedDownloadTotalBytes = totalBytes
        refreshExecutionTransferTotal()
    }

    private func clearTransferMetrics(notify: Bool = true) {
        estimatedUploadTotalBytes = nil
        estimatedDownloadTotalBytes = nil
        transferTracker.clear()
        peerTransferProgress = nil
        currentTransferMetrics = .inactive
        if notify {
            notifyLogObservers()
        }
    }

    private func deactivateTransferMetrics(notify: Bool = true) {
        transferPlanGeneration &+= 1
        transferMetricsActive = false
        clearTransferMetrics(notify: notify)
        cancelDownloadEstimateTask()
        stopTransferMetricsRefreshLoop()
        stopMemoryWatermarkLoop()
    }

    private func updateTransferMetrics(_ state: BackupTransferState) {
        guard transferMetricsActive else { return }
        let next = transferTracker.record(state, now: CFAbsoluteTimeGetCurrent())
        guard next != currentTransferMetrics else { return }
        currentTransferMetrics = next
        notifyLogObservers()
    }

    private func makePeerProgress(_ peer: HomePeerConnection?, backup: [LibraryMonthKey],
                                  download: [LibraryMonthKey], complement: [LibraryMonthKey]) -> PeerExecutionProgress {
        guard let peer else { return .init() }
        var weights: [PeerExecutionProgress.Stage: Int] = [:]
        for month in backup + complement { weights[.upload(month)] = dataAccess.localAssetIDs(month).count }
        let catalog = peer.catalog.view()
        for month in download + complement { weights[.download(month)] = catalog?.assetCount(in: month) ?? 0 }
        return .init(weights: weights)
    }

    private func refreshPeerProgress() {
        guard transferMetricsActive, peerDestination != nil else { return }
        peerTransferProgress = peerExecutionProgress.remainingFraction
        refreshTransferMetrics()
    }

    private func updatePeerTransferMetrics(_ snapshot: PeerTransferController.ProgressSnapshot) {
        guard transferMetricsActive else { return }
        if peerPassive {
            peerExecutionProgress.record(.transfer, completed: snapshot.completedItems, total: snapshot.totalItems)
        }
        peerTransferProgress = peerExecutionProgress.remainingFraction
        if let bytes = snapshot.byteProgress {
            _ = transferTracker.recordTransferredBytes(bytes.transferredBytes, attemptID: bytes.attemptID,
                                                       now: CFAbsoluteTimeGetCurrent())
        }
        refreshTransferMetrics()
    }

    private func startTransferMetricsRefreshLoop() {
        stopTransferMetricsRefreshLoop()
        transferMetricsRefreshTask = Task { @MainActor [weak self] in
            while !Task.isCancelled {
                do {
                    try await Task.sleep(nanoseconds: 1_000_000_000)
                } catch {
                    return
                }
                guard !Task.isCancelled else { return }
                self?.refreshTransferMetrics()
            }
        }
    }

    private func stopTransferMetricsRefreshLoop() {
        transferMetricsRefreshTask?.cancel()
        transferMetricsRefreshTask = nil
    }

    private func refreshTransferMetrics() {
        guard transferMetricsActive else { return }
        let measured = transferTracker.snapshot(now: CFAbsoluteTimeGetCurrent())
        let next = peerDestination == nil ? measured : HomeExecutionTransferMetrics(
            progressFraction: peerTransferProgress, speedBytesPerSecond: measured.speedBytesPerSecond, remainingTimeSeconds: nil)
        guard next != currentTransferMetrics else { return }
        currentTransferMetrics = next
        notifyLogObservers()
    }

    private func appendLog(
        _ message: String,
        level: ExecutionLogLevel = .info
    ) {
        let entry = ExecutionLogEntry(timestamp: Date(), message: message, level: level)
        logEntries.append(entry)
        Self.trimLiveLogEntries(&logEntries)
        sessionLogStreamContinuation?.yield(entry)
        notifyLogObservers()
    }

    // Chunked drop keeps the per-asset append amortized O(1).
    nonisolated static func trimLiveLogEntries(_ entries: inout [ExecutionLogEntry]) {
        guard entries.count > maxLiveLogEntries + liveLogTrimChunk else { return }
        entries.removeFirst(entries.count - maxLiveLogEntries)
    }

    private func startSessionLogWriter(kind: ExecutionLogKind) {
        sessionLogStreamContinuation?.finish()
        sessionLogStreamContinuation = nil
        sessionLogDrainTask = nil

        let writer = ExecutionLogFileStore.beginSession(kind: kind)
        currentSessionLogURL = writer.fileURL
        let (stream, continuation) = AsyncStream.makeStream(of: ExecutionLogEntry.self)
        sessionLogStreamContinuation = continuation
        sessionLogDrainTask = Task.detached {
            for await entry in stream {
                await writer.appendLog(entry.message, level: entry.level, at: entry.timestamp)
            }
            await writer.finalize()
        }
    }

    private func finalizeSessionLogWriter() {
        sessionLogStreamContinuation?.finish()
        sessionLogStreamContinuation = nil
        sessionLogDrainTask = nil
    }

    private func startMemoryWatermarkLoop() {
        stopMemoryWatermarkLoop()
        appendDebugLog(MemoryDiagnostics.watermarkLine())
        memoryWatermarkTask = Task { @MainActor [weak self] in
            while !Task.isCancelled {
                do {
                    try await Task.sleep(nanoseconds: MemoryDiagnostics.watermarkIntervalNanos)
                } catch {
                    return
                }
                guard let self, !Task.isCancelled else { return }
                self.appendDebugLog(MemoryDiagnostics.watermarkLine())
            }
        }
    }

    private func stopMemoryWatermarkLoop() {
        memoryWatermarkTask?.cancel()
        memoryWatermarkTask = nil
    }

    private func appendDebugLog(_ message: String) {
        appendLog(message, level: .debug)
    }

    private func appendInfoLog(_ message: String) {
        appendLog(message, level: .info)
    }

    private func appendWarningLog(_ message: String) {
        appendLog(message, level: .warning)
    }

    private func appendErrorLog(_ message: String) {
        appendLog(message, level: .error)
    }

    private func setErrorStatus(_ statusText: String, log logMessage: String) {
        appendErrorLog(logMessage)
        setStatusText(statusText, notifyState: false)
    }

    private func setStatusText(_ text: String, notifyState: Bool = true) {
        guard currentStatusText != text else { return }
        currentStatusText = text
        notifyLogObservers()
        if notifyState {
            onStateChanged?()
        }
    }

    private func refreshTerminalStatus(notifyState: Bool = true) {
        let text: String
        switch session.phase {
        case .completed:
            text = String(localized: "home.execution.completed")
        case .failed(let message):
            text = message
        case .uploadPaused, .downloadPaused:
            text = String(localized: "home.execution.paused")
        case .uploading, .downloading:
            text = phaseStatusText() ?? fallbackPhaseLabel()
        case nil:
            text = String(localized: "home.execution.notStarted")
        }
        setStatusText(text, notifyState: notifyState)
    }

    private func phaseStatusText(phaseLabelOverride: String? = nil) -> String? {
        guard let counter = session.phaseProgressCounter, counter.current > 0 else { return nil }
        let label: String
        if let phaseLabelOverride {
            label = phaseLabelOverride
        } else {
            switch session.phase {
            case .uploading, .uploadPaused:
                label = String(localized: "home.execution.uploading")
            case .downloading, .downloadPaused:
                label = String(localized: "home.execution.downloading")
            default:
                return nil
            }
        }
        return "\(label) \(counter.current)/\(counter.total)"
    }

    private func fallbackPhaseLabel() -> String {
        switch session.phase {
        case .uploading, .uploadPaused:
            return String(localized: "home.execution.uploading")
        case .downloading, .downloadPaused:
            return String(localized: "home.execution.downloading")
        default:
            return ""
        }
    }

    private func makePreflightProgressHandler() -> LocalHashIndexProgressHandler {
        { [weak self] message, level in
            guard let coordinator = self else { return }
            await MainActor.run {
                coordinator.appendLog(message, level: level)
            }
        }
    }

    private func notifyLogObservers() {
        let now = CFAbsoluteTimeGetCurrent()
        let elapsed = now - lastLogNotifyTime
        if elapsed >= Self.logNotifyCoalesceInterval {
            pendingLogNotifyTask?.cancel()
            pendingLogNotifyTask = nil
            lastLogNotifyTime = now
            deliverLogSnapshot()
            return
        }
        if pendingLogNotifyTask != nil { return }
        let remaining = Self.logNotifyCoalesceInterval - elapsed
        pendingLogNotifyTask = Task { @MainActor [weak self] in
            try? await Task.sleep(nanoseconds: UInt64(remaining * 1_000_000_000))
            guard !Task.isCancelled, let self else { return }
            self.pendingLogNotifyTask = nil
            self.lastLogNotifyTime = CFAbsoluteTimeGetCurrent()
            self.deliverLogSnapshot()
        }
    }

    private func deliverLogSnapshot() {
        let snapshot = currentLogSnapshot
        logObservers.values.forEach { $0(snapshot) }
    }

    private var currentControlState: ExecutionControlState {
        if let transientControlState {
            return transientControlState
        }
        guard session.isActive else { return .idle }
        switch backupSessionController?.snapshot().controlPhase {
        case .starting:
            return .starting
        case .resuming:
            return .resuming
        case .pausing:
            return .pausing
        case .stopping:
            return .stopping
        case .idle, .none:
            return .idle
        }
    }

    private func setExecutionWorkStage(_ stage: ExecutionWorkStage, for id: UUID) {
        guard executionTask?.id == id else { return }
        executionWorkStage = (id, stage)
    }

    private func isExecutionInPreflight(_ handle: ExecutionTaskHandle?) -> Bool {
        guard let handle,
              executionWorkStage?.id == handle.id else { return false }
        return executionWorkStage?.stage == .preflight
    }

    private func settleDownloadPause(after handle: ExecutionTaskHandle?) {
        guard let handle else {
            resolveDownloadPauseSettlement(expectedExecutionID: nil)
            return
        }

        Task { @MainActor [weak self] in
            _ = await handle.task.value
            self?.resolveDownloadPauseSettlement(expectedExecutionID: handle.id)
        }
    }

    private func resolveDownloadPauseSettlement(expectedExecutionID: UUID?) {
        if let expectedExecutionID {
            guard executionTask?.id == expectedExecutionID else { return }
        }
        guard transientControlState == .pausing else { return }
        executionTask = nil
        executionWorkStage = nil
        if session.phase == .downloadPaused,
           session.finishIfAllMonthsTerminal() {
            transientControlState = nil
            appendInfoLog(String(localized: "home.execution.log.allTasksComplete"))
            deactivateTransferMetrics(notify: false)
            refreshTerminalStatus(notifyState: false)
            notifyStateChanged()
        } else if session.phase == .downloadPaused {
            transientControlState = nil
            setStatusText(String(localized: "home.execution.paused"), notifyState: false)
            appendWarningLog(String(localized: "home.execution.log.executionPaused"))
            notifyStateChanged()
            presentPendingSkipDecisionIfAny()
        } else if sessionReachedTerminalPhase {
            transientControlState = nil
            refreshTerminalStatus(notifyState: false)
            notifyStateChanged()
        }
    }

    private var sessionReachedTerminalPhase: Bool {
        switch session.phase {
        case .some(.completed), .some(.failed):
            return true
        default:
            return false
        }
    }

    private func settleUploadPause(after handle: ExecutionTaskHandle?) {
        guard let handle else {
            transientControlState = nil
            setStatusText(String(localized: "home.execution.paused"), notifyState: false)
            appendWarningLog(String(localized: "home.execution.log.executionPaused"))
            notifyStateChanged()
            return
        }

        Task { @MainActor [weak self] in
            _ = await handle.task.value
            guard let self,
                  self.executionTask?.id == handle.id,
                  self.transientControlState == .pausing,
                  self.session.phase == .uploadPaused else { return }
            self.executionTask = nil
            self.executionWorkStage = nil
            self.transientControlState = nil
            self.setStatusText(String(localized: "home.execution.paused"), notifyState: false)
            self.appendWarningLog(String(localized: "home.execution.log.executionPaused"))
            self.notifyStateChanged()
        }
    }

    private func settleStop(after handle: ExecutionTaskHandle?) {
        guard let handle else {
            appendWarningLog(String(localized: "home.execution.log.stopped"))
            exit()
            return
        }

        Task { @MainActor [weak self] in
            _ = await handle.task.value
            guard let self,
                  self.executionTask?.id == handle.id,
                  self.transientControlState == .stopping,
                  self.session.isActive else { return }
            self.appendWarningLog(String(localized: "home.execution.log.stopped"))
            self.exit()
        }
    }

    private func exitAfterExecutionTaskSettles() {
        let handle = executionTask
        Task { @MainActor [weak self] in
            if let handle {
                _ = await handle.task.value
            }
            guard let self else { return }
            if let handle {
                guard self.executionTask?.id == handle.id else { return }
            }
            self.exit()
        }
    }
}
