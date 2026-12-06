import Foundation

struct HomeRemoteDelta {
    var changedMonths: Set<LibraryMonthKey> = []
    var fingerprintChanges: Set<LibraryMonthKey> = []
}

/// In-memory mirror of remote month manifests, keyed by `RemoteLibrarySnapshotState.revision`.
///
/// **Concurrency contract**: same as `HomeLocalIndexEngine` — callers must
/// serialize access. `@unchecked Sendable` is granted because
/// `HomeDataProcessingWorker` runs all engine calls on its `processingQueue`.
final class HomeRemoteIndexEngine: @unchecked Sendable {
    private var remoteFingerprintsByMonth: [LibraryMonthKey: Set<Data>] = [:]
    private var summaryByMonth: [LibraryMonthKey: HomeMonthSummary] = [:]
    private var profileKey: String?

    private(set) var snapshotRevision: UInt64?

    var allMonths: Set<LibraryMonthKey> {
        Set(summaryByMonth.keys)
    }

    func fingerprints(for month: LibraryMonthKey) -> Set<Data> {
        remoteFingerprintsByMonth[month] ?? []
    }

    func summary(for month: LibraryMonthKey) -> HomeMonthSummary? {
        summaryByMonth[month]
    }

    func apply(
        state: RemoteLibrarySnapshotState,
        hasActiveConnection: Bool
    ) -> HomeRemoteDelta {
        guard hasActiveConnection else {
            profileKey = nil
            let delta = HomeRemoteDelta(changedMonths: allMonths, fingerprintChanges: Set(remoteFingerprintsByMonth.keys))
            summaryByMonth.removeAll()
            remoteFingerprintsByMonth.removeAll()
            snapshotRevision = state.revision
            return delta
        }

        let ownerChanged = profileKey != state.profileKey
        profileKey = state.profileKey
        if !ownerChanged, snapshotRevision == state.revision, !state.isFullSnapshot {
            return .init()
        }

        var removedMonths = state.isFullSnapshot || ownerChanged ? allMonths : []
        var delta = HomeRemoteDelta()

        // Resolve here (on the worker queue, off-main) via the shared resolver, then map onto Home types.
        let summaries = state.monthSummaries ?? RemoteMonthResolver.resolveMany(state.monthDeltas).map {
            RemoteLibraryMonthSummary(month: $0.month, assetCount: $0.assetCount,
                photoCount: $0.photoCount, videoCount: $0.videoCount, totalSizeBytes: $0.totalSizeBytes,
                fingerprints: $0.fingerprints)
        }
        for resolved in summaries {
            let month = resolved.month
            removedMonths.remove(month)
            let summary = resolved.assetCount > 0
                ? HomeMonthSummary(
                    month: month,
                    assetCount: resolved.assetCount,
                    photoCount: resolved.photoCount,
                    videoCount: resolved.videoCount,
                    backedUpCount: nil,
                    totalSizeBytes: resolved.totalSizeBytes,
                    uniqueAssetCount: resolved.uniqueAssetCount
                )
                : nil
            if summaryByMonth[month] != summary {
                summaryByMonth[month] = summary
                delta.changedMonths.insert(month)
            }
            if fingerprints(for: month) != resolved.fingerprints {
                remoteFingerprintsByMonth[month] = resolved.fingerprints.isEmpty ? nil : resolved.fingerprints
                delta.fingerprintChanges.insert(month)
                delta.changedMonths.insert(month)
            }
        }
        for month in removedMonths {
            summaryByMonth[month] = nil
            if remoteFingerprintsByMonth.removeValue(forKey: month) != nil { delta.fingerprintChanges.insert(month) }
        }

        delta.changedMonths.formUnion(removedMonths)
        snapshotRevision = state.revision
        return delta
    }

}
