import Foundation

final class PeerLibraryCatalog: @unchecked Sendable {
    struct MonthPresence: Sendable {
        let monthGroupingTimeZone: MonthGroupingTimeZonePreference
        let fingerprintsByMonth: [LibraryMonthKey: Set<Data>]
        var missingMediaByMonth: [LibraryMonthKey: Set<Data>] = [:]
        var incompleteByMonth: [LibraryMonthKey: Set<Data>] = [:]
    }

    struct View: Sendable {
        fileprivate(set) var wireRevision: String
        fileprivate var locationsByHandle = Index<String, AssetLocation>()
        fileprivate var handlesByFingerprint = Index<Data, [String]>()
        fileprivate var months: [LibraryMonthKey: MonthView] = [:]
        fileprivate(set) var monthPresence: MonthPresence
        fileprivate(set) var snapshot: RemoteLibrarySnapshotState
        fileprivate var assetCount = 0

        var monthGroupingTimeZone: MonthGroupingTimeZonePreference { monthPresence.monthGroupingTimeZone }
        var assets: some Sequence<PeerLibraryProtocol.Asset> { months.values.lazy.flatMap { $0.assets.values } }
        var hasFingerprints: Bool { !handlesByFingerprint.isEmpty }
        var fingerprints: Set<Data> { Set(handlesByFingerprint.keys) }

        func handles(for fingerprint: Data) -> [String] { handlesByFingerprint[fingerprint] ?? [] }
        func containsFingerprint(_ fingerprint: Data) -> Bool { handlesByFingerprint[fingerprint] != nil }

        func asset(for handle: String) -> PeerLibraryProtocol.Asset? {
            locationsByHandle[handle].flatMap { months[$0.month]?.assets[handle] }
        }

        func assetRevision(for handle: String) -> String? { locationsByHandle[handle]?.revision }

        func matchingHandles(for cache: LocalAssetHashCache, creationDateMs: Int64?) -> some Sequence<String> {
            handles(for: cache.assetFingerprint).lazy.filter { handle in
                guard let asset = asset(for: handle), asset.indexState == .ready,
                      asset.resources.count == cache.hashesByRoleSlot.count,
                      PeerTransferImportIdentity.matchesCreationDate(sourceMilliseconds: creationDateMs,
                          actualMilliseconds: asset.creationDateMs) else { return false }
                return asset.resources.allSatisfy { resource in
                    let key = AssetResourceRoleSlot(role: resource.role, slot: resource.slot)
                    guard let hash = cache.hashesByRoleSlot[key], let size = cache.sizesByRoleSlot[key] else { return false }
                    return size == resource.size && hash == PeerLibraryCatalog.digest(resource.hashHex)
                }
            }
        }

        func assetCount(in month: LibraryMonthKey) -> Int { months[month]?.count ?? 0 }

        func assets(in month: LibraryMonthKey) -> [PeerLibraryProtocol.Asset] {
            months[month].map { $0.assets.values.sorted { $0.handle < $1.handle } } ?? []
        }

        var browserMonths: [LibraryMonthKey] { months.keys.sorted(by: >) }

        func browserMonthRevision(_ month: LibraryMonthKey) -> UUID? { months[month]?.browserRevision }

        func browserAssets(in month: LibraryMonthKey) -> some Sequence<PeerLibraryProtocol.Asset> {
            (months[month]?.assets ?? Index()).values
        }

        func handles(for fingerprint: Data, inMonthOf creationDateMs: Int64?) -> [String] {
            let calendar = LibraryMonthKey.monthCalendar(preference: monthGroupingTimeZone)
            let month = PeerLibraryCatalog.month(for: creationDateMs, calendar: calendar)
            return handles(for: fingerprint).filter { locationsByHandle[$0]?.month == month }.sorted()
        }
    }

    fileprivate struct AssetLocation: Sendable {
        let month: LibraryMonthKey
        let revision: String
    }

    // Copy-on-write snapshots only copy buckets touched by a delta.
    fileprivate struct Index<Key: Hashable & Sendable, Value: Sendable>: Sendable {
        private var buckets = Array(repeating: [Key: Value](), count: 64)

        var keys: some Sequence<Key> { buckets.lazy.flatMap { $0.keys } }
        var values: some Sequence<Value> { buckets.lazy.flatMap { $0.values } }
        var isEmpty: Bool { buckets.allSatisfy(\.isEmpty) }

        subscript(key: Key) -> Value? {
            get { buckets[bucket(for: key)][key] }
            _modify {
                let index = bucket(for: key)
                yield &buckets[index][key]
            }
        }

        subscript(key: Key, default defaultValue: @autoclosure () -> Value) -> Value {
            get { buckets[bucket(for: key)][key, default: defaultValue()] }
            _modify {
                let index = bucket(for: key)
                yield &buckets[index][key, default: defaultValue()]
            }
        }

        mutating func remove(_ key: Key) -> Value? {
            let index = bucket(for: key)
            return buckets[index].removeValue(forKey: key)
        }

        private func bucket(for key: Key) -> Int { key.hashValue & (buckets.count - 1) }
    }

    fileprivate struct MonthView: Sendable {
        var assets = Index<String, PeerLibraryProtocol.Asset>()
        var browserRevision = UUID()
        var fingerprints = Set<Data>()
        var count = 0
        private var videoCount = 0
        private var readyCount = 0
        private var missingSizeCount = 0
        private var bytes: Int128 = 0
        var missingMedia = Set<Data>()
        var incomplete = Set<Data>()

        mutating func adjust(_ item: PeerLibraryProtocol.Asset, by change: Int) {
            count += change
            if item.mediaKind == .video { videoCount += change }
            if item.indexState == .ready { readyCount += change }
            if let size = PeerLibraryCatalog.size(item), size >= 0 {
                bytes += Int128(size) * Int128(change)
            } else {
                missingSizeCount += change
            }
        }

        func summary(for month: LibraryMonthKey) -> RemoteLibraryMonthSummary {
            .init(month: month, assetCount: count, photoCount: count - videoCount, videoCount: videoCount,
                totalSizeBytes: missingSizeCount == 0 ? Int64(exactly: bytes) : nil, fingerprints: fingerprints,
                uniqueAssetCount: readyCount == count ? fingerprints.count : nil)
        }
    }

    let owner: String
    let changes = ChangeSignal<Void>()
    private let lock = NSLock()
    private var value: View?
    private var revision: UInt64 = 0
    private var current = false

    init(peerID: String) { owner = "peer:" + peerID }

    var isCurrent: Bool { lock.withLock { current } }
    func view() -> View? { lock.withLock { value } }
    func currentView() -> View? { lock.withLock { current ? value : nil } }
    func currentRevision() -> UInt64 { lock.withLock { revision } }
    func isCurrent(revision expected: UInt64) -> Bool { lock.withLock { current && revision == expected } }

    func snapshot() -> RemoteLibrarySnapshotState {
        lock.withLock { snapshotLocked() }
    }

    private func snapshotLocked() -> RemoteLibrarySnapshotState {
        RemoteLibrarySnapshotState(revision: revision, isFullSnapshot: true,
            monthDeltas: [], profileKey: owner,
            isAuthoritative: current, monthSummaries: value?.snapshot.monthSummaries)
    }

    func invalidate() {
        let didChange = lock.withLock {
            guard current else { return false }
            current = false
            revision &+= 1
            return true
        }
        if didChange { changes.publish(()) }
    }

    func confirmUnchanged() {
        let didChange = lock.withLock {
            guard !current, var cached = value else { return false }
            revision &+= 1
            cached.snapshot = .init(revision: revision, isFullSnapshot: true, monthDeltas: [],
                profileKey: owner, monthSummaries: cached.snapshot.monthSummaries)
            value = cached
            current = true
            return true
        }
        if didChange { changes.publish(()) }
    }

    var source: LibraryRemoteSnapshotSource {
        LibraryRemoteSnapshotSource(snapshot: { [self] in
            lock.withLock {
                let snapshot = snapshotLocked()
                return .init(state: snapshot, peerMonthPresence: value?.monthPresence,
                    isAvailableForProjection: snapshot.isAuthoritative && value != nil)
            }
        },
            version: { [self] in .init(revision: currentRevision()) }, contains: { [self] fingerprint in
                lock.withLock { (value?.containsFingerprint(fingerprint) == true, current ? owner : nil) }
            }, changes: changes)
    }

    @concurrent func prepareView(revision wireRevision: String, assets: [PeerLibraryProtocol.Asset],
                                 timeZone: MonthGroupingTimeZonePreference, updating base: View? = nil,
                                 removed: Set<String> = []) async throws -> View {
        try Task.checkCancellation()
        let calendar = LibraryMonthKey.monthCalendar(preference: timeZone)
        var view = base ?? View(wireRevision: wireRevision,
            monthPresence: .init(monthGroupingTimeZone: timeZone, fingerprintsByMonth: [:]),
            snapshot: .init(revision: 0, isFullSnapshot: true, monthDeltas: [], profileKey: owner))
        view.wireRevision = wireRevision
        var affected: [LibraryMonthKey: Set<Data>] = [:]
        if base != nil {
            for handle in removed.union(assets.lazy.map(\.handle)) {
                try Task.checkCancellation()
                guard let month = view.locationsByHandle.remove(handle)?.month,
                      let old = view.months[month]?.assets.remove(handle) else { continue }
                view.assetCount -= 1
                view.months[month]?.adjust(old, by: -1)
                if affected[month] == nil { affected[month] = [] }
                if let fingerprint = Self.digest(old.fingerprintHex) {
                    view.handlesByFingerprint[fingerprint]?.removeAll { $0 == handle }
                    if view.handlesByFingerprint[fingerprint]?.isEmpty == true { view.handlesByFingerprint[fingerprint] = nil }
                    if old.indexState == .ready { affected[month, default: []].insert(fingerprint) }
                }
            }
        }
        for asset in assets {
            try Task.checkCancellation()
            let month = Self.month(for: asset.creationDateMs, calendar: calendar)
            guard view.locationsByHandle[asset.handle] == nil else { throw PeerLibraryError.invalidResponse }
            view.locationsByHandle[asset.handle] = .init(month: month, revision: wireRevision)
            view.months[month, default: MonthView()].assets[asset.handle] = asset
            view.assetCount += 1
            view.months[month]?.adjust(asset, by: 1)
            if affected[month] == nil { affected[month] = [] }
            if let fingerprint = Self.digest(asset.fingerprintHex) {
                view.handlesByFingerprint[fingerprint, default: []].append(asset.handle)
                if asset.indexState == .ready { affected[month, default: []].insert(fingerprint) }
            }
        }
        guard view.assetCount <= PeerTransferProtocol.maximumSelectedItems else { throw PeerLibraryError.tooLarge }
        for (month, fingerprints) in affected {
            try Task.checkCancellation()
            guard view.months[month]?.count ?? 0 > 0 else {
                view.months[month] = nil
                continue
            }
            view.months[month]?.browserRevision = UUID()
            for fingerprint in fingerprints {
                try Task.checkCancellation()
                var isPresent = false
                var hasMedia = false
                var isComplete = false
                for handle in view.handles(for: fingerprint) where view.locationsByHandle[handle]?.month == month {
                    guard let asset = view.asset(for: handle), asset.indexState == .ready else { continue }
                    isPresent = true
                    let hasPhoto = asset.resources.contains { ResourceRole.isPhotoSide($0.role) }
                    let hasVideo = asset.resources.contains { ResourceRole.isVideoSide($0.role) }
                    hasMedia = hasMedia || hasPhoto || hasVideo
                    switch asset.mediaKind {
                    case .photo: isComplete = isComplete || hasPhoto
                    case .video: isComplete = isComplete || hasVideo
                    case .livePhoto:
                        isComplete = isComplete || (hasPhoto && asset.resources.contains { ResourceRole.isPairedVideoSide($0.role) })
                    }
                    if isComplete { break }
                }
                if isPresent { view.months[month]?.fingerprints.insert(fingerprint) }
                else { view.months[month]?.fingerprints.remove(fingerprint) }
                if isPresent && !hasMedia { view.months[month]?.missingMedia.insert(fingerprint) }
                else { view.months[month]?.missingMedia.remove(fingerprint) }
                if isPresent && !isComplete { view.months[month]?.incomplete.insert(fingerprint) }
                else { view.months[month]?.incomplete.remove(fingerprint) }
            }
        }
        let months = view.months.keys.sorted()
        let summaries = months.compactMap { view.months[$0]?.summary(for: $0) }
        view.monthPresence = MonthPresence(monthGroupingTimeZone: timeZone,
            fingerprintsByMonth: Dictionary(uniqueKeysWithValues: summaries.map { ($0.month, $0.fingerprints) }),
            missingMediaByMonth: view.months.mapValues(\.missingMedia).filter { !$0.value.isEmpty },
            incompleteByMonth: view.months.mapValues(\.incomplete).filter { !$0.value.isEmpty })
        view.snapshot = .init(revision: 0, isFullSnapshot: true, monthDeltas: [],
            profileKey: owner, monthSummaries: summaries)
        return view
    }

    func replace(with view: View, isCurrent: Bool) {
        lock.withLock {
            revision &+= 1
            current = isCurrent
            var view = view
            view.snapshot = .init(revision: revision, isFullSnapshot: true, monthDeltas: [],
                profileKey: owner, isAuthoritative: isCurrent, monthSummaries: view.snapshot.monthSummaries)
            value = view
        }
        changes.publish(())
    }

    static func size(_ asset: PeerLibraryProtocol.Asset) -> Int64? {
        if let total = asset.totalSizeBytes { return total }
        let sizes = asset.resources.compactMap(\.size)
        guard !sizes.isEmpty, sizes.count == asset.resources.count else { return nil }
        return total(sizes)
    }

    private static func month(for creationDateMs: Int64?, calendar: Calendar) -> LibraryMonthKey {
        LibraryMonthKey.from(date: LibraryCreationDate.normalized(milliseconds: creationDateMs).date, calendar: calendar)
    }

    static func total(_ sizes: [Int64]) -> Int64? {
        var result: Int64 = 0
        for size in sizes {
            let (next, overflow) = result.addingReportingOverflow(size)
            guard size >= 0, !overflow else { return nil }
            result = next
        }
        return result
    }

    static func digest(_ hex: String?) -> Data? {
        hex.flatMap(PeerTransferProtocol.decodeHash)
    }
}
