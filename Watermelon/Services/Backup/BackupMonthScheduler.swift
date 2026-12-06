import Foundation
import Photos

typealias MonthKey = LibraryMonthKey

enum BackupMonthScheduler {

    static func buildMonthAssetIDsByMonth(
        from assetsResult: PHFetchResult<PHAsset>,
        calendar monthCalendar: Calendar = LibraryMonthKey.currentPreferenceMonthCalendar()
    ) -> [MonthKey: [String]] {
        var assetsByMonth: [MonthKey: [String]] = [:]
        assetsByMonth.reserveCapacity(32)

        for index in 0 ..< assetsResult.count {
            let asset = assetsResult.object(at: index)
            let monthKey = AssetProcessor.monthKey(for: asset.creationDate, calendar: monthCalendar)
            assetsByMonth[monthKey, default: []].append(asset.localIdentifier)
        }
        return assetsByMonth
    }

    static func buildMonthAssetIDsByMonth(
        from assets: [PHAsset],
        calendar monthCalendar: Calendar = LibraryMonthKey.currentPreferenceMonthCalendar()
    ) -> [MonthKey: [String]] {
        var assetsByMonth: [MonthKey: [String]] = [:]
        assetsByMonth.reserveCapacity(32)

        for asset in assets {
            let monthKey = AssetProcessor.monthKey(for: asset.creationDate, calendar: monthCalendar)
            assetsByMonth[monthKey, default: []].append(asset.localIdentifier)
        }
        return assetsByMonth
    }

    static func buildMonthPlans(
        assetLocalIdentifiersByMonth: [MonthKey: [String]],
        estimatedBytesByMonth: [MonthKey: Int64],
        ordering: BackupMonthOrdering = .balanced
    ) -> [MonthWorkItem] {

        var plans: [MonthWorkItem] = []
        plans.reserveCapacity(assetLocalIdentifiersByMonth.count)
        for (month, monthAssetIDs) in assetLocalIdentifiersByMonth {
            plans.append(MonthWorkItem(
                month: month,
                assetLocalIdentifiers: monthAssetIDs,
                estimatedBytes: estimatedBytesByMonth[month] ?? 0
            ))
        }

        switch ordering {
        case .balanced:
            plans.sort { lhs, rhs in
                if lhs.estimatedBytes != rhs.estimatedBytes {
                    return lhs.estimatedBytes > rhs.estimatedBytes
                }
                if lhs.assetLocalIdentifiers.count != rhs.assetLocalIdentifiers.count {
                    return lhs.assetLocalIdentifiers.count > rhs.assetLocalIdentifiers.count
                }
                return lhs.month < rhs.month
            }
        case .newestMonthFirst:
            plans.sort { $0.month > $1.month }
        }

        return plans
    }

    static func resolveWorkerCount(
        profile: ServerProfileRecord,
        monthCount: Int,
        override: Int?
    ) -> Int {
        let lowerBound = 1
        let upperBound = ServerProfileRecord.maximumUploadWorkerCount
        let protocolDefault: Int
        if profile.isBrowserLinkProfile {
            protocolDefault = 2
        } else {
            switch profile.resolvedStorageType {
            case .iosDevice:
                protocolDefault = 1
            case .smb:
                protocolDefault = 2
            case .webdav:
                protocolDefault = 2
            case .externalVolume:
                protocolDefault = 3
            case .s3:
                protocolDefault = 2
            case .sftp:
                protocolDefault = 2
            case .onedrive:
                protocolDefault = 2
            case .dropbox:
                protocolDefault = 2
            case .googleDrive:
                protocolDefault = 2
            }
        }

        let requested = override ?? protocolDefault
        let clampedByPolicy = max(lowerBound, min(upperBound, requested))
        let clampedByWorkload = max(lowerBound, min(clampedByPolicy, max(monthCount, 1)))
        return clampedByWorkload
    }

    static func resolveConnectionPoolSize(
        profile: ServerProfileRecord,
        workerCount: Int,
        override: Int?
    ) -> Int {
        if profile.isBrowserLinkProfile { return max(1, workerCount) }
        switch profile.resolvedStorageType {
        case .iosDevice:
            return 1
        case .smb, .webdav, .s3, .sftp, .onedrive, .dropbox, .googleDrive:
            if override != nil {
                return max(1, workerCount)
            }
            return max(1, min(workerCount, 2))
        case .externalVolume:
            return max(1, workerCount)
        }
    }
}

// MARK: - Month Seed Lookup

struct MonthSeedLookup {
    private let snapshot: RemoteLibrarySnapshot
    private let resourceListingPolicy: MonthManifestStore.Seed.ResourceListingPolicy
    private let resourceRangesByMonth: [MonthKey: [Range<Int>]]
    private let assetRangesByMonth: [MonthKey: [Range<Int>]]
    private let linkRangesByMonth: [MonthKey: [Range<Int>]]

    var isEmpty: Bool {
        resourceRangesByMonth.isEmpty && assetRangesByMonth.isEmpty && linkRangesByMonth.isEmpty
    }

    init(
        snapshot: RemoteLibrarySnapshot,
        resourceListingPolicy: MonthManifestStore.Seed.ResourceListingPolicy = .verifyRemoteDirectory
    ) {
        self.snapshot = snapshot
        self.resourceListingPolicy = resourceListingPolicy
        resourceRangesByMonth = Self.makeRangesByMonth(from: snapshot.resources) { resource in
            MonthKey(year: resource.year, month: resource.month)
        }
        assetRangesByMonth = Self.makeRangesByMonth(from: snapshot.assets) { asset in
            MonthKey(year: asset.year, month: asset.month)
        }
        linkRangesByMonth = Self.makeRangesByMonth(from: snapshot.assetResourceLinks) { link in
            MonthKey(year: link.year, month: link.month)
        }
    }

    func seed(for month: MonthKey) -> MonthManifestStore.Seed? {
        let resources = Self.materialize(from: snapshot.resources, ranges: resourceRangesByMonth[month])
        let assets = Self.materialize(from: snapshot.assets, ranges: assetRangesByMonth[month])
        let links = Self.materialize(from: snapshot.assetResourceLinks, ranges: linkRangesByMonth[month])
        guard !resources.isEmpty || !assets.isEmpty || !links.isEmpty else {
            return nil
        }
        return MonthManifestStore.Seed(
            resources: resources,
            assets: assets,
            assetResourceLinks: links,
            resourceListingPolicy: resourceListingPolicy
        )
    }

    private static func materialize<T>(
        from source: [T],
        ranges: [Range<Int>]?
    ) -> [T] {
        guard let ranges, !ranges.isEmpty else { return [] }
        if ranges.count == 1, let range = ranges.first {
            return Array(source[range])
        }

        var result: [T] = []
        let totalCount = ranges.reduce(into: 0) { partial, range in
            partial += range.count
        }
        result.reserveCapacity(totalCount)
        for range in ranges {
            result.append(contentsOf: source[range])
        }
        return result
    }

    private static func makeRangesByMonth<T>(
        from items: [T],
        month: (T) -> MonthKey
    ) -> [MonthKey: [Range<Int>]] {
        var result: [MonthKey: [Range<Int>]] = [:]
        result.reserveCapacity(32)
        guard !items.isEmpty else { return result }

        var start = 0
        var currentMonth = month(items[0])

        for index in 1 ..< items.count {
            let nextMonth = month(items[index])
            if nextMonth != currentMonth {
                result[currentMonth, default: []].append(start ..< index)
                start = index
                currentMonth = nextMonth
            }
        }
        result[currentMonth, default: []].append(start ..< items.count)
        return result
    }
}

// MARK: - Month Work Types

struct MonthWorkItem: Sendable {
    let month: MonthKey
    let assetLocalIdentifiers: [String]
    let estimatedBytes: Int64
}

struct WorkerRunState: Sendable {
    var paused: Bool = false
    // Only deferred assets from durably finalized months are promoted to the iCloud pass.
    var deferredAssetIDs: Set<String> = []
}

struct AggregatedProgressState: Sendable {
    let state: BackupRunState
    let position: Int
    let timingSummary: String?
}

struct DispatchSlot: Sendable {
    let position: Int
    let total: Int
}

struct BackupMonthProgressCounts: Equatable, Sendable {
    var succeeded = 0
    var skipped = 0
    var failed = 0

    mutating func record(_ status: BackupItemStatus) {
        switch status {
        case .success:
            succeeded += 1
        case .failed:
            failed += 1
        case .skipped:
            skipped += 1
        }
    }
}

actor MonthWorkQueue {
    private let months: [MonthWorkItem]
    private var nextIndex: Int = 0
    private var stopped = false

    init(months: [MonthWorkItem]) {
        self.months = months
    }

    func next() -> MonthWorkItem? {
        guard !stopped else { return nil }
        guard nextIndex < months.count else { return nil }
        let month = months[nextIndex]
        nextIndex += 1
        return month
    }

    func stop() {
        stopped = true
    }

    func isStopped() -> Bool {
        stopped
    }
}

// MARK: - Progress Aggregation

actor ParallelBackupProgressAggregator {
    private var state: BackupRunState
    private var stageTimingWindow = StageTimingWindow()
    private var scheduledCount = 0
    private var deferredDispatchSlotsByAssetID: [String: DispatchSlot] = [:]

    init(total: Int) {
        state = BackupRunState(total: total)
    }

    func allocateDispatchSlot(resumingDeferredAssetID: String? = nil) -> DispatchSlot {
        if let resumingDeferredAssetID,
           let slot = deferredDispatchSlotsByAssetID.removeValue(forKey: resumingDeferredAssetID) {
            return slot
        }
        scheduledCount += 1
        return DispatchSlot(position: max(scheduledCount, 1), total: max(state.total, 1))
    }

    func retainDispatchSlot(_ slot: DispatchSlot, forDeferredAssetID assetID: String) {
        deferredDispatchSlotsByAssetID[assetID] = slot
    }

    func reduceTotalForEmptyAsset() {
        state.total = max(state.total - 1, 0)
    }

    func record(result: AssetProcessResult) -> AggregatedProgressState {
        switch result.status {
        case .success:
            state.succeeded += 1
        case .failed:
            state.failed += 1
        case .skipped:
            state.skipped += 1
        }

        stageTimingWindow.record(result)
        let summary = stageTimingWindow.takeSummaryIfNeeded(
            processed: state.processed,
            total: state.total
        )
        return AggregatedProgressState(
            state: state,
            position: max(state.processed, 1),
            timingSummary: summary
        )
    }

    func recordFailure() -> AggregatedProgressState {
        state.failed += 1
        stageTimingWindow.record(nil)
        let summary = stageTimingWindow.takeSummaryIfNeeded(
            processed: state.processed,
            total: state.total
        )
        return AggregatedProgressState(
            state: state,
            position: max(state.processed, 1),
            timingSummary: summary
        )
    }

    // `dirtiedSkippedCount` = reused-resource `.skipped` assets that also wrote (now-uncommitted) manifest rows;
    // a failed flush leaves them unpublished, so they convert succeeded→failed alongside the successes — keeping
    // the reported failure count aligned with what the month actually un-marks for resume.
    func recordFinalizationFailure(
        _ monthCounts: BackupMonthProgressCounts,
        dirtiedSkippedCount: Int = 0,
        additionalFailureCount: Int = 0
    ) -> AggregatedProgressState {
        let convertedSucceeded = min(max(monthCounts.succeeded, 0), state.succeeded)
        state.succeeded -= convertedSucceeded
        let convertedSkipped = min(max(dirtiedSkippedCount, 0), state.skipped)
        state.skipped -= convertedSkipped
        let converted = convertedSucceeded + convertedSkipped
        let additionalFailures = max(additionalFailureCount, 0)

        if converted > 0 {
            state.failed += converted + additionalFailures
        } else if monthCounts.failed <= 0 {
            if additionalFailures > 0 {
                state.failed += additionalFailures
            } else {
                state.total += 1
                state.failed += 1
            }
        } else {
            state.failed += additionalFailures
        }

        stageTimingWindow.record(nil)
        let summary = stageTimingWindow.takeSummaryIfNeeded(
            processed: state.processed,
            total: state.total
        )
        return AggregatedProgressState(
            state: state,
            position: max(state.processed, 1),
            timingSummary: summary
        )
    }

    func recordMonthSkipped(count: Int) -> AggregatedProgressState {
        guard count > 0 else {
            return AggregatedProgressState(
                state: state,
                position: max(state.processed, 1),
                timingSummary: nil
            )
        }
        state.skipped += count
        stageTimingWindow.recordSkipped(count: count)
        let summary = stageTimingWindow.takeSummaryIfNeeded(
            processed: state.processed,
            total: state.total
        )
        return AggregatedProgressState(
            state: state,
            position: max(state.processed, 1),
            timingSummary: summary
        )
    }

    func markPaused() {
        state.paused = true
    }

    func finalTimingSummary() -> String? {
        stageTimingWindow.takeSummaryIfNeeded(
            processed: state.processed,
            total: state.total,
            force: true
        )
    }

    func snapshot() -> BackupRunState {
        state
    }
}

// MARK: - Stage Timing

struct StageTimingWindow {
    private static let batchSize = 200

    private var processedCount = 0
    private var timedCount = 0
    private var exportHashSeconds: TimeInterval = 0
    private var collisionCheckSeconds: TimeInterval = 0
    private var uploadBodySeconds: TimeInterval = 0
    private var setModificationDateSeconds: TimeInterval = 0
    private var databaseSeconds: TimeInterval = 0
    private var totalFileSizeBytes: Int64 = 0
    private var uploadedFileSizeBytes: Int64 = 0
    private var firstRecordAt: CFAbsoluteTime?
    private var lastRecordAt: CFAbsoluteTime?
    private var firstUploadRecordAt: CFAbsoluteTime?
    private var lastUploadRecordAt: CFAbsoluteTime?

    mutating func recordSkipped(count: Int) {
        guard count > 0 else { return }
        let now = CFAbsoluteTimeGetCurrent()
        if firstRecordAt == nil {
            firstRecordAt = now
        }
        lastRecordAt = now
        processedCount += count
    }

    mutating func record(_ result: AssetProcessResult?) {
        let now = CFAbsoluteTimeGetCurrent()
        if firstRecordAt == nil {
            firstRecordAt = now
        }
        lastRecordAt = now

        processedCount += 1
        guard let result else { return }
        timedCount += 1
        exportHashSeconds += result.timing.exportHashSeconds
        collisionCheckSeconds += result.timing.collisionCheckSeconds
        uploadBodySeconds += result.timing.uploadBodySeconds
        setModificationDateSeconds += result.timing.setModificationDateSeconds
        databaseSeconds += result.timing.databaseSeconds
        totalFileSizeBytes += max(result.totalFileSizeBytes, 0)
        uploadedFileSizeBytes += max(result.uploadedFileSizeBytes, 0)

        if result.uploadedFileSizeBytes > 0 {
            if firstUploadRecordAt == nil {
                firstUploadRecordAt = now
            }
            lastUploadRecordAt = now
        }
    }

    mutating func takeSummaryIfNeeded(
        processed: Int,
        total: Int,
        force: Bool = false
    ) -> String? {
        guard processedCount > 0 else { return nil }
        guard force || processedCount >= Self.batchSize else { return nil }

        let perAssetDivisor = max(Double(timedCount), 1)
        let uploadWallSeconds: TimeInterval = {
            guard let start = firstUploadRecordAt ?? firstRecordAt else { return 0 }
            guard let end = lastUploadRecordAt ?? lastRecordAt else { return 0 }
            return max(end - start, 0)
        }()
        let wallRateBytesPerSecond: Double = {
            guard uploadedFileSizeBytes > 0 else { return 0 }
            guard uploadWallSeconds > 0 else { return 0 }
            return Double(uploadedFileSizeBytes) / uploadWallSeconds
        }()
        let summedBodyRateBytesPerSecond: Double = {
            guard uploadedFileSizeBytes > 0 else { return 0 }
            guard uploadBodySeconds > 0 else { return 0 }
            return Double(uploadedFileSizeBytes) / uploadBodySeconds
        }()
        let format = force && processedCount < Self.batchSize
            ? String(localized: "backup.scheduler.stageTimingFinal")
            : String(localized: "backup.scheduler.stageTimingRecent")
        let summary = String.localizedStringWithFormat(
            format,
            Int64(processedCount),
            Int64(processed),
            Int64(max(total, 1)),
            Self.formatBytes(totalFileSizeBytes),
            Self.formatBytes(uploadedFileSizeBytes),
            Self.formatBytes(Int64(wallRateBytesPerSecond.rounded())),
            Self.formatBytes(Int64(summedBodyRateBytesPerSecond.rounded())),
            uploadWallSeconds,
            exportHashSeconds,
            exportHashSeconds * 1_000 / perAssetDivisor,
            collisionCheckSeconds,
            collisionCheckSeconds * 1_000 / perAssetDivisor,
            uploadBodySeconds,
            uploadBodySeconds * 1_000 / perAssetDivisor,
            setModificationDateSeconds,
            setModificationDateSeconds * 1_000 / perAssetDivisor,
            databaseSeconds,
            databaseSeconds * 1_000 / perAssetDivisor,
            Int64(timedCount)
        )
        reset()
        return summary
    }

    private mutating func reset() {
        processedCount = 0
        timedCount = 0
        exportHashSeconds = 0
        collisionCheckSeconds = 0
        uploadBodySeconds = 0
        setModificationDateSeconds = 0
        databaseSeconds = 0
        totalFileSizeBytes = 0
        uploadedFileSizeBytes = 0
        firstRecordAt = nil
        lastRecordAt = nil
        firstUploadRecordAt = nil
        lastUploadRecordAt = nil
    }

    private static let byteFormatter: ByteCountFormatter = {
        let formatter = ByteCountFormatter()
        formatter.allowedUnits = [.useKB, .useMB, .useGB, .useTB]
        formatter.countStyle = .file
        formatter.includesUnit = true
        formatter.isAdaptive = true
        return formatter
    }()

    static func formatBytes(_ value: Int64) -> String {
        byteFormatter.string(fromByteCount: max(0, value))
    }
}
