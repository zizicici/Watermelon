import Foundation

/// In-memory mirror of the local PhotoKit library, indexed by month with a
/// fingerprint cache for backed-up counts.
///
/// **Concurrency contract**: callers must serialize access externally. The
/// `@unchecked Sendable` conformance exists only because `HomeDataProcessingWorker`
/// crosses its `processingQueue` boundary with engine instances; the queue is
/// what actually serializes mutations. Direct concurrent access from multiple
/// threads is unsafe.
final class HomeLocalIndexEngine: @unchecked Sendable {
    struct MonthAggregate {
        let assetCount: Int
        let photoCount: Int
        let videoCount: Int
        var backedUpCount: Int
        let uniqueAssetCount: Int?
    }

    private struct TrackedCollection {
        var assetIDs: Set<String>
    }

    // For All Photos `trackedCollections.count == 1` and every membership count is 1.
    // For album scope an asset may belong to several selected albums; the count gates
    // eviction so a removal from one album doesn't drop the asset from the index.
    private var trackedCollections: [TrackedCollection] = []
    private var assetMembershipCount: [String: Int] = [:]

    private var localAssetIDsByMonth: [LibraryMonthKey: Set<String>] = [:]
    private var assetIDToMonth: [String: LibraryMonthKey] = [:]
    private var mediaKindByAssetID: [String: AlbumMediaKind] = [:]
    private var creationDateMsByAssetID: [String: Int64] = [:]
    // In-memory mirror of `local_assets.assetFingerprint` so recomputeAggregates can
    // compute backed-up counts without hitting the DB.
    private var fingerprintByAssetID: [String: Data] = [:]
    private var monthAggregates: [LibraryMonthKey: MonthAggregate] = [:]
    private(set) var monthFileSizes: [LibraryMonthKey: Int64] = [:]
    private var monthCalendar = LibraryMonthKey.currentPreferenceMonthCalendar()
    private(set) var monthGroupingTimeZone = MonthGroupingTimeZonePreference.frozenCurrent()

    var hasLoadedIndex: Bool {
        !trackedCollections.isEmpty
    }

    var allMonths: Set<LibraryMonthKey> {
        Set(localAssetIDsByMonth.keys)
    }

    func knownAssetIDs(in assetIDs: Set<String>) -> Set<String> {
        var result: Set<String> = []
        result.reserveCapacity(assetIDs.count)
        for id in assetIDs where assetIDToMonth[id] != nil {
            result.insert(id)
        }
        return result
    }

    func localAssetIDs(for month: LibraryMonthKey) -> Set<String> {
        localAssetIDsByMonth[month] ?? []
    }

    func monthForAsset(_ assetID: String) -> LibraryMonthKey? {
        assetIDToMonth[assetID]
    }

    func fingerprints(for assetIDs: Set<String>) -> [String: Data] {
        guard !assetIDs.isEmpty else { return [:] }
        var result: [String: Data] = [:]
        result.reserveCapacity(assetIDs.count)
        for id in assetIDs {
            if let fp = fingerprintByAssetID[id] {
                result[id] = fp
            }
        }
        return result
    }

    func currentBrowserLocalSeed() -> HomeBrowserLocalSeed? {
        var localIDByFingerprint: [Data: String] = [:]
        localIDByFingerprint.reserveCapacity(fingerprintByAssetID.count)
        var assets: [HomeBrowserLocalAsset] = []
        assets.reserveCapacity(assetIDToMonth.count)
        for (assetID, month) in assetIDToMonth {
            guard let kind = mediaKindByAssetID[assetID],
                  let creationDateMs = creationDateMsByAssetID[assetID] else { return nil }
            let fingerprint = fingerprintByAssetID[assetID]
            if let fingerprint, localIDByFingerprint[fingerprint] == nil {
                localIDByFingerprint[fingerprint] = assetID
            }
            assets.append(HomeBrowserLocalAsset(
                localIdentifier: assetID,
                month: month,
                kind: kind,
                creationDateMs: creationDateMs,
                fingerprint: fingerprint
            ))
        }
        return HomeBrowserLocalSeed(
            localIDByFingerprint: localIDByFingerprint,
            assets: assets,
            monthGroupingTimeZone: monthGroupingTimeZone
        )
    }

    func localMonthAssetCounts() -> [(month: LibraryMonthKey, count: Int)] {
        localAssetIDsByMonth
            .map { (month: $0.key, count: $0.value.count) }
            .sorted { $0.month > $1.month }
    }

    func localMonthSummary(for month: LibraryMonthKey) -> HomeMonthSummary? {
        guard let agg = monthAggregates[month] else { return nil }
        return HomeMonthSummary(
            month: month,
            assetCount: agg.assetCount,
            photoCount: agg.photoCount,
            videoCount: agg.videoCount,
            backedUpCount: agg.backedUpCount,
            totalSizeBytes: monthFileSizes[month],
            uniqueAssetCount: agg.uniqueAssetCount
        )
    }

    func setMonthFileSize(_ size: Int64, for month: LibraryMonthKey) {
        monthFileSizes[month] = size
    }

    func reload(
        payload: LibraryInitialPayload,
        fingerprintByAsset: [String: LocalAssetFingerprintRecord],
        remoteFingerprintsForMonth: (LibraryMonthKey) -> Set<Data>
    ) -> Set<LibraryMonthKey> {
        let oldMonths = allMonths
        trackedCollections.removeAll(keepingCapacity: true)
        assetMembershipCount.removeAll(keepingCapacity: true)
        localAssetIDsByMonth.removeAll()
        assetIDToMonth.removeAll()
        mediaKindByAssetID.removeAll()
        creationDateMsByAssetID.removeAll()
        fingerprintByAssetID.removeAll()
        monthAggregates.removeAll(keepingCapacity: true)
        // Wipe sizes on a full reload: prior values may have been computed against a
        // different scope and would mislead the UI until startFileSizeScan repopulates.
        monthFileSizes.removeAll(keepingCapacity: true)

        let assetCountHint = payload.collections.reduce(0) { $0 + $1.count }
        assetIDToMonth.reserveCapacity(assetCountHint)
        mediaKindByAssetID.reserveCapacity(assetCountHint)
        creationDateMsByAssetID.reserveCapacity(assetCountHint)
        fingerprintByAssetID.reserveCapacity(min(fingerprintByAsset.count, assetCountHint))
        assetMembershipCount.reserveCapacity(assetCountHint)
        trackedCollections.reserveCapacity(payload.collections.count)

        monthGroupingTimeZone = MonthGroupingTimeZonePreference.frozenCurrent()
        monthCalendar = LibraryMonthKey.monthCalendar(preference: monthGroupingTimeZone)
        for snapshots in payload.collections {
            var collectionAssetIDs = Set<String>()
            collectionAssetIDs.reserveCapacity(snapshots.count)
            for snapshot in snapshots {
                let assetID = snapshot.localIdentifier
                guard collectionAssetIDs.insert(assetID).inserted else { continue }

                let oldCount = assetMembershipCount[assetID] ?? 0
                assetMembershipCount[assetID] = oldCount + 1
                if oldCount == 0 {
                    let creationDate = LibraryCreationDate.normalized(snapshot.creationDate)
                    let month = LibraryMonthKey.from(date: creationDate.date, calendar: monthCalendar)
                    insertAssetID(
                        assetID,
                        month: month,
                        mediaKind: snapshot.mediaKind,
                        creationDateMs: creationDate.milliseconds
                    )
                    // Orphans (DB entry whose PHAsset no longer exists) are dropped
                    // implicitly by only copying fingerprints for IDs we actually saw.
                    if let record = fingerprintByAsset[assetID],
                       !isStaleFingerprint(record: record, modificationDate: snapshot.modificationDate) {
                        fingerprintByAssetID[assetID] = record.fingerprint
                    }
                }
            }
            trackedCollections.append(TrackedCollection(assetIDs: collectionAssetIDs))
        }

        let newMonths = Set(localAssetIDsByMonth.keys)
        recomputeAggregates(
            for: newMonths,
            remoteFingerprintsForMonth: remoteFingerprintsForMonth
        )
        return oldMonths.union(newMonths)
    }

    func clearIfNeeded() -> Set<LibraryMonthKey> {
        guard hasLoadedIndex || !localAssetIDsByMonth.isEmpty else { return [] }

        let changedMonths = allMonths
        trackedCollections.removeAll()
        assetMembershipCount.removeAll()
        localAssetIDsByMonth.removeAll()
        assetIDToMonth.removeAll()
        mediaKindByAssetID.removeAll()
        creationDateMsByAssetID.removeAll()
        fingerprintByAssetID.removeAll()
        monthAggregates.removeAll()
        monthFileSizes.removeAll()
        return changedMonths
    }

    /// Recompute fingerprint / aggregate for IDs already represented in the index.
    /// Unknown IDs are silently skipped. Returns the months whose aggregates changed.
    func refreshExisting(
        assetIDs: Set<String>,
        fingerprintsForIDs: (Set<String>) -> [String: LocalAssetFingerprintRecord],
        remoteFingerprintsForMonth: (LibraryMonthKey) -> Set<Data>
    ) -> Set<LibraryMonthKey> {
        guard !assetIDs.isEmpty, hasLoadedIndex else { return [] }

        var changedMonths = Set<LibraryMonthKey>()
        var refreshIDs = Set<String>()
        refreshIDs.reserveCapacity(assetIDs.count)
        for id in assetIDs {
            guard let month = monthForAsset(id) else { continue }
            changedMonths.insert(month)
            refreshIDs.insert(id)
        }
        guard !refreshIDs.isEmpty else { return [] }

        refreshFingerprintCache(for: refreshIDs, using: fingerprintsForIDs)
        recomputeAggregates(
            for: changedMonths,
            remoteFingerprintsForMonth: remoteFingerprintsForMonth
        )
        return changedMonths
    }

    func removeAssets(
        _ assetIDs: Set<String>,
        remoteFingerprintsForMonth: (LibraryMonthKey) -> Set<Data>
    ) -> Set<LibraryMonthKey> {
        guard !assetIDs.isEmpty else { return [] }
        var changedMonths = Set<LibraryMonthKey>()
        for id in assetIDs {
            if let month = monthForAsset(id) {
                removeFromIDSets(id, month: month)
                changedMonths.insert(month)
                monthFileSizes[month] = nil
            }
            assetMembershipCount[id] = nil
        }
        for index in trackedCollections.indices {
            trackedCollections[index].assetIDs.subtract(assetIDs)
        }
        recomputeAggregates(for: changedMonths, remoteFingerprintsForMonth: remoteFingerprintsForMonth)
        return changedMonths
    }

    /// Insert assets the engine doesn't yet track. Membership count is left at zero
    /// so the next PHChange's `insertedIndexes` ratifies them via
    /// `applyMembershipDelta` (0→1). Caller is responsible for ensuring such a
    /// PHChange will arrive — typical use is just-downloaded assets whose creation
    /// PHChange is in flight or deferred. Already-tracked IDs in `snapshots` are
    /// skipped so a double call is idempotent.
    func eagerlyInsert(
        _ snapshots: [String: LibraryAssetSnapshot],
        fingerprintsForIDs: (Set<String>) -> [String: LocalAssetFingerprintRecord],
        remoteFingerprintsForMonth: (LibraryMonthKey) -> Set<Data>
    ) -> Set<LibraryMonthKey> {
        guard !snapshots.isEmpty, hasLoadedIndex else { return [] }

        let candidateIDs = Set(snapshots.keys)
        let trackedIDs = knownAssetIDs(in: candidateIDs)
        let insertedIDs = candidateIDs.subtracting(trackedIDs)
        guard !insertedIDs.isEmpty else { return [] }

        var changedMonths = Set<LibraryMonthKey>()
        for id in insertedIDs {
            guard let snapshot = snapshots[id] else { continue }
            let creationDate = LibraryCreationDate.normalized(snapshot.creationDate)
            let month = LibraryMonthKey.from(date: creationDate.date, calendar: monthCalendar)
            insertAssetID(
                id,
                month: month,
                mediaKind: snapshot.mediaKind,
                creationDateMs: creationDate.milliseconds
            )
            changedMonths.insert(month)
            monthFileSizes[month] = nil
        }

        refreshFingerprintCache(for: insertedIDs, using: fingerprintsForIDs)
        recomputeAggregates(
            for: changedMonths,
            remoteFingerprintsForMonth: remoteFingerprintsForMonth
        )
        return changedMonths
    }

    /// Membership is reconciled via `assetMembershipCount` so an asset that lives in
    /// multiple tracked collections is evicted from the month index only when its
    /// last collection drops it.
    func applyChange(
        _ payload: LibraryChangePayload,
        fingerprintsForIDs: (Set<String>) -> [String: LocalAssetFingerprintRecord],
        remoteFingerprintsForMonth: (LibraryMonthKey) -> Set<Data>
    ) -> Set<LibraryMonthKey> {
        guard !trackedCollections.isEmpty else { return [] }

        var changedMonths = Set<LibraryMonthKey>()
        var fingerprintRefreshIDs = Set<String>()

        for change in payload.collectionChanges {
            let index = change.collectionIndex
            guard trackedCollections.indices.contains(index) else { continue }

            let previousAssetIDs = trackedCollections[index].assetIDs
            var nextAssetIDs: Set<String>
            var upsertSnapshots: [String: LibraryAssetSnapshot] = [:]

            switch change {
            case .incremental(_, let removed, let inserted, let changed, let moved):
                nextAssetIDs = previousAssetIDs
                for assetID in removed {
                    nextAssetIDs.remove(assetID)
                }
                for snapshot in inserted + changed + moved {
                    nextAssetIDs.insert(snapshot.localIdentifier)
                    upsertSnapshots[snapshot.localIdentifier] = snapshot
                }
            case .nonIncremental(_, let nextSnapshots):
                nextAssetIDs = Set<String>()
                nextAssetIDs.reserveCapacity(nextSnapshots.count)
                upsertSnapshots.reserveCapacity(nextSnapshots.count)
                for snapshot in nextSnapshots {
                    let assetID = snapshot.localIdentifier
                    if nextAssetIDs.insert(assetID).inserted {
                        upsertSnapshots[assetID] = snapshot
                    }
                }
            }

            trackedCollections[index] = TrackedCollection(assetIDs: nextAssetIDs)

            let removed = previousAssetIDs.subtracting(nextAssetIDs)
            let added = nextAssetIDs.subtracting(previousAssetIDs)
            fingerprintRefreshIDs.formUnion(applyMembershipDelta(
                removedIDs: removed,
                addedIDs: added,
                changedMonths: &changedMonths
            ))
            fingerprintRefreshIDs.formUnion(upsertAssets(
                upsertSnapshots,
                changedMonths: &changedMonths
            ))
        }

        refreshFingerprintCache(
            for: fingerprintRefreshIDs,
            using: fingerprintsForIDs
        )
        recomputeAggregates(
            for: changedMonths,
            remoteFingerprintsForMonth: remoteFingerprintsForMonth
        )
        return changedMonths
    }

    func updateCollections(
        _ collections: [LibraryCollectionUpdate],
        fingerprintsForIDs: (Set<String>) -> [String: LocalAssetFingerprintRecord],
        remoteFingerprintsForMonth: (LibraryMonthKey) -> Set<Data>
    ) -> Set<LibraryMonthKey> {
        let retainedIndices = Set(collections.compactMap { collection -> Int? in
            if case .existing(let index) = collection { return index }
            return nil
        })
        var changedMonths = Set<LibraryMonthKey>()
        for index in trackedCollections.indices where !retainedIndices.contains(index) {
            _ = applyMembershipDelta(removedIDs: trackedCollections[index].assetIDs, addedIDs: [],
                changedMonths: &changedMonths)
        }
        var nextCollections: [TrackedCollection] = []
        var insertedSnapshots: [String: LibraryAssetSnapshot] = [:]
        for collection in collections {
            switch collection {
            case .existing(let index):
                nextCollections.append(trackedCollections[index])
            case .inserted(let snapshots):
                let ids = Set(snapshots.map(\.localIdentifier))
                _ = applyMembershipDelta(removedIDs: [], addedIDs: ids, changedMonths: &changedMonths)
                nextCollections.append(TrackedCollection(assetIDs: ids))
                for snapshot in snapshots { insertedSnapshots[snapshot.localIdentifier] = snapshot }
            }
        }
        trackedCollections = nextCollections
        let refreshIDs = upsertAssets(insertedSnapshots, changedMonths: &changedMonths)
        refreshFingerprintCache(for: refreshIDs, using: fingerprintsForIDs)
        recomputeAggregates(for: changedMonths, remoteFingerprintsForMonth: remoteFingerprintsForMonth)
        return changedMonths
    }

    /// Recompute backed-up count for months whose remote fingerprints changed.
    func refreshBackedUpState(
        affectedMonths: Set<LibraryMonthKey>,
        remoteFingerprintsForMonth: (LibraryMonthKey) -> Set<Data>
    ) -> Set<LibraryMonthKey> {
        guard !affectedMonths.isEmpty else { return [] }
        let knownMonths = affectedMonths.filter { localAssetIDsByMonth[$0] != nil }
        var matched = Set<Data>()
        for month in knownMonths {
            let remote = remoteFingerprintsForMonth(month)
            matched.removeAll(keepingCapacity: true)
            if !remote.isEmpty, let identifiers = localAssetIDsByMonth[month] {
                for id in identifiers {
                    if let fingerprint = fingerprintByAssetID[id], remote.contains(fingerprint) {
                        matched.insert(fingerprint)
                    }
                }
            }
            monthAggregates[month]?.backedUpCount = matched.count
        }
        return knownMonths
    }

    private func applyMembershipDelta(
        removedIDs: Set<String>,
        addedIDs: Set<String>,
        changedMonths: inout Set<LibraryMonthKey>
    ) -> Set<String> {
        var newlyRepresentedIDs = Set<String>()

        for id in removedIDs {
            guard let count = assetMembershipCount[id] else { continue }
            if count <= 1 {
                assetMembershipCount[id] = nil
                if let month = monthForAsset(id) {
                    removeFromIDSets(id, month: month)
                    changedMonths.insert(month)
                }
            } else {
                assetMembershipCount[id] = count - 1
            }
        }

        for id in addedIDs {
            let oldCount = assetMembershipCount[id] ?? 0
            assetMembershipCount[id] = oldCount + 1
            if oldCount == 0 {
                newlyRepresentedIDs.insert(id)
            }
        }

        return newlyRepresentedIDs
    }

    private func upsertAssets(
        _ snapshots: [String: LibraryAssetSnapshot],
        changedMonths: inout Set<LibraryMonthKey>
    ) -> Set<String> {
        var representedIDs = Set<String>()
        representedIDs.reserveCapacity(snapshots.count)

        for (id, snapshot) in snapshots {
            guard (assetMembershipCount[id] ?? 0) > 0 else { continue }

            let creationDate = LibraryCreationDate.normalized(snapshot.creationDate)
            let newMonth = LibraryMonthKey.from(date: creationDate.date, calendar: monthCalendar)
            if let oldMonth = monthForAsset(id), oldMonth != newMonth {
                removeFromIDSets(id, month: oldMonth)
                changedMonths.insert(oldMonth)
            }
            insertAssetID(
                id,
                month: newMonth,
                mediaKind: snapshot.mediaKind,
                creationDateMs: creationDate.milliseconds
            )
            changedMonths.insert(newMonth)
            representedIDs.insert(id)
        }

        return representedIDs
    }

    private func refreshFingerprintCache(
        for ids: Set<String>,
        using fingerprintsForIDs: (Set<String>) -> [String: LocalAssetFingerprintRecord]
    ) {
        guard !ids.isEmpty else { return }
        let fresh = fingerprintsForIDs(ids)
        for id in ids {
            fingerprintByAssetID[id] = fresh[id]?.fingerprint
        }
    }

    private func isStaleFingerprint(record: LocalAssetFingerprintRecord, modificationDate: Date?) -> Bool {
        guard let mtime = modificationDate else { return false }
        return mtime > record.updatedAt
    }

    private func recomputeAggregates(
        for months: Set<LibraryMonthKey>,
        remoteFingerprintsForMonth: (LibraryMonthKey) -> Set<Data>
    ) {
        // Per-month scratch Set reused across iterations to avoid repeated reallocations.
        var seenFingerprints = Set<Data>()
        for month in months {
            guard let ids = localAssetIDsByMonth[month], !ids.isEmpty else {
                monthAggregates[month] = nil
                monthFileSizes[month] = nil
                localAssetIDsByMonth[month] = nil
                continue
            }
            let remoteSet = remoteFingerprintsForMonth(month)
            var photos = 0
            var videos = 0
            var backedUpCount = 0
            var allIndexed = true
            seenFingerprints.removeAll(keepingCapacity: true)
            for id in ids {
                // livePhoto is folded into photoCount to match HomeRemoteIndexEngine's two-
                // bucket taxonomy (HomeMonthSummary has no livePhotoCount field).
                switch mediaKindByAssetID[id] ?? .photo {
                case .video:
                    videos += 1
                case .photo, .livePhoto:
                    photos += 1
                }
                if let fp = fingerprintByAssetID[id] {
                    if seenFingerprints.insert(fp).inserted, remoteSet.contains(fp) {
                        backedUpCount += 1
                    }
                } else { allIndexed = false }
            }
            monthAggregates[month] = MonthAggregate(
                assetCount: ids.count,
                photoCount: photos,
                videoCount: videos,
                backedUpCount: backedUpCount,
                uniqueAssetCount: allIndexed ? seenFingerprints.count : nil
            )
        }
    }

    private func insertAssetID(
        _ id: String,
        month: LibraryMonthKey,
        mediaKind: AlbumMediaKind,
        creationDateMs: Int64
    ) {
        localAssetIDsByMonth[month, default: []].insert(id)
        assetIDToMonth[id] = month
        mediaKindByAssetID[id] = mediaKind
        creationDateMsByAssetID[id] = creationDateMs
    }

    private func removeFromIDSets(_ id: String, month: LibraryMonthKey) {
        if var ids = localAssetIDsByMonth[month] {
            ids.remove(id)
            localAssetIDsByMonth[month] = ids.isEmpty ? nil : ids
        }
        assetIDToMonth[id] = nil
        mediaKindByAssetID[id] = nil
        creationDateMsByAssetID[id] = nil
        fingerprintByAssetID[id] = nil
    }
}
