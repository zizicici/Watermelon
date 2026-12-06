import Foundation
import GRDB

typealias MonthManifestStepLogger = @Sendable (String) -> Void

extension MonthManifestStore {
    /// Selects where a month's manifest sqlite is stored. Data/resource files (`YYYY/MM/...`) are
    /// identical across layouts — only the manifest, its temp upload, and its rename-backup move.
    enum ManifestLayout: Sendable, Equatable {
        case v1     // <YYYY>/<MM>/.watermelon_manifest.sqlite — legacy layout, migrated to .lite
        case lite   // .watermelon/months/<YYYY-MM>.sqlite — current layout

        func manifestAbsolutePath(basePath: String, year: Int, month: Int) -> String {
            switch self {
            case .v1:
                return RemotePathBuilder.absolutePath(
                    basePath: basePath,
                    remoteRelativePath: String(format: "%04d/%02d/%@", year, month, MonthManifestStore.manifestFileName)
                )
            case .lite:
                return RepoLayoutLite.monthPath(basePath: basePath, month: LibraryMonthKey(year: year, month: month))
            }
        }

        func manifestDirectoryAbsolutePath(basePath: String, year: Int, month: Int) -> String {
            switch self {
            case .v1:
                return RemotePathBuilder.absolutePath(
                    basePath: basePath,
                    remoteRelativePath: String(format: "%04d/%02d", year, month)
                )
            case .lite:
                return RepoLayoutLite.monthsDirectoryPath(basePath: basePath)
            }
        }
    }
}

final class MonthManifestStore {
    static let manifestFileName = ".watermelon_manifest.sqlite"
    static let tempFilePrefix = "month_manifest_"
    static let tempFileExtension = "sqlite"
    static let staleTempFileAge: TimeInterval = 24 * 60 * 60
    static let staleTempCleanupLock = NSLock()
    static var hasPurgedStaleTempFiles = false

    struct RemoteFileMetadata {
        let size: Int64
    }

    struct Seed {
        enum ResourceListingPolicy: Sendable {
            case verifyRemoteDirectory
            case trustManifestResources
        }

        let resources: [RemoteManifestResource]
        let assets: [RemoteManifestAsset]
        let assetResourceLinks: [RemoteAssetResourceLink]
        let resourceListingPolicy: ResourceListingPolicy

        init(
            resources: [RemoteManifestResource],
            assets: [RemoteManifestAsset],
            assetResourceLinks: [RemoteAssetResourceLink],
            resourceListingPolicy: ResourceListingPolicy = .verifyRemoteDirectory
        ) {
            self.resources = resources
            self.assets = assets
            self.assetResourceLinks = assetResourceLinks
            self.resourceListingPolicy = resourceListingPolicy
        }
    }

    let year: Int
    let month: Int

    /// Where the per-month manifest sqlite lives. Data/resource paths are layout-independent;
    /// only the manifest file and its temp/backup siblings move between layouts.
    let layout: ManifestLayout

    var monthRelativePath: String {
        String(format: "%04d/%02d", year, month)
    }

    var monthAbsolutePath: String {
        RemotePathBuilder.absolutePath(basePath: basePath, remoteRelativePath: monthRelativePath)
    }

    var manifestAbsolutePath: String {
        layout.manifestAbsolutePath(basePath: basePath, year: year, month: month)
    }

    /// Directory that holds the manifest + its temp/backup siblings. Equals `monthAbsolutePath`
    /// for `.v1`; the shared `.watermelon/months` directory for `.lite`.
    var manifestDirectoryAbsolutePath: String {
        layout.manifestDirectoryAbsolutePath(basePath: basePath, year: year, month: month)
    }

    // Swappable so a worker can replace a network-faulted connection mid-month; flush reads self.client.
    private(set) var client: RemoteStorageClientProtocol
    let basePath: String
    let localManifestURL: URL
    let dbQueue: DatabaseQueue

    /// Lite write lease, owned by the store. Present only on an owned Lite write path; `nil` for V1 and
    /// read-only loads. `flushToRemote` fails closed for a `.lite` store whenever this is absent or returns
    /// false, so a lost/foreign lease can never overwrite a foreign writer's manifest.
    private let liteWriteOwnership: RepoOwnershipGates?
    private let liteMonthsListing: LiteMonthsListingSnapshot?

    var itemsByFileName: [String: RemoteManifestResource] = [:]
    var itemsByHash: [Data: String] = [:]

    var assetsByFingerprint: [Data: RemoteManifestAsset] = [:]
    var assetLinksByFingerprint: [Data: [RemoteAssetResourceLink]] = [:]
    private(set) var rekeyedAssetFingerprints: [(previous: Data, current: Data)] = []

    // Indexes derived from assetLinksByFingerprint. Maintained incrementally on upsertAsset
    // and applyDeletions; rebuilt wholesale on reloadCache. Without these, the legacy-import
    // finders below would scan all assets and rebuild link Sets per call → O(N²) per month
    // when the manifest fills up.
    private var linkKeySetByFingerprint: [Data: Set<LinkKey>] = [:]
    private struct ResourceReferences {
        var fingerprints = Set<Data>()
        var displayableAssetCount = 0
    }
    private var assetsByResourceHash: [Data: Set<Data>] = [:]
    private var uploadReferencesByHash: [Data: ResourceReferences]?
    private(set) var uploadMonthSummary: BackupUploadMonthSummary?

    var remoteFilesByName: [String: RemoteFileMetadata] = [:]
    var existingFileNameSet: Set<String> = []
    /// Lazily-built fold of `existingFileNameSet` through `RemoteFileNaming.collisionKey`.
    /// Built on first read, incrementally updated on insert, invalidated on removal.
    /// Without this cache, processBundle re-folds the entire set per bundle → O(N²) per month.
    private var collisionKeysCache: Set<String>?
    private(set) var dirty: Bool = false
    enum SnapshotEvent: Sendable {
        case confirmed(RemoteLibraryMonthDelta, remoteChanged: Bool)
        case removed(LibraryMonthKey)
        case uncertainMonth(LibraryMonthKey)
        case uncertain
    }
    typealias SnapshotObserver = @Sendable (SnapshotEvent) -> Void
    let snapshotObserver: SnapshotObserver?

    // True once a read-back proves the just-published canonical byte-wrong, independent of the error finally
    // surfaced. Gates flushToRemote's proven-bad-canonical cleanup; reset at the start of each read-back.
    private var readBackProvedCanonicalByteWrong = false

    let stepLogger: MonthManifestStepLogger?

    init(
        client: RemoteStorageClientProtocol,
        basePath: String,
        year: Int,
        month: Int,
        localManifestURL: URL,
        dbQueue: DatabaseQueue,
        remoteFilesByName: [String: RemoteFileMetadata],
        dirty: Bool,
        layout: ManifestLayout,
        liteWriteOwnership: RepoOwnershipGates? = nil,
        liteMonthsListing: LiteMonthsListingSnapshot? = nil,
        stepLogger: MonthManifestStepLogger? = nil,
        snapshotObserver: SnapshotObserver? = nil,
        reportsUploadMonthSummaries: Bool = false
    ) {
        self.client = client
        self.basePath = basePath
        self.year = year
        self.month = month
        self.layout = layout
        self.localManifestURL = localManifestURL
        self.dbQueue = dbQueue
        self.remoteFilesByName = remoteFilesByName
        existingFileNameSet = Set(remoteFilesByName.keys)
        self.dirty = dirty
        self.liteWriteOwnership = liteWriteOwnership
        self.liteMonthsListing = liteMonthsListing
        self.stepLogger = stepLogger
        self.snapshotObserver = snapshotObserver
        if reportsUploadMonthSummaries {
            uploadReferencesByHash = [:]
            uploadMonthSummary = .init(month: LibraryMonthKey(year: year, month: month))
        }
    }

    deinit {
        Self.closeAndRemoveLocalManifest(at: localManifestURL, queue: dbQueue)
    }

    func upgradeAssetFingerprints() async throws {
        let version = try await dbQueue.read { try Int.fetchOne($0, sql: "PRAGMA user_version") ?? 0 }
        guard version <= AssetContentFingerprint.version else { throw CocoaError(.fileReadCorruptFile) }
        guard version < AssetContentFingerprint.version else { return }
        var assets: [Data: RemoteManifestAsset] = [:]
        var links: [Data: [RemoteAssetResourceLink]] = [:]
        let ordered = assetsByFingerprint.values.sorted {
            if $0.backedUpAtMs != $1.backedUpAtMs { return $0.backedUpAtMs > $1.backedUpAtMs }
            return $0.assetFingerprint.lexicographicallyPrecedes($1.assetFingerprint)
        }
        for asset in ordered {
            try Task.checkCancellation()
            let originalLinks = assetLinksByFingerprint[asset.assetFingerprint] ?? []
            let incomplete = Self.isAssetIncomplete(
                hasLinks: !originalLinks.isEmpty,
                allResourcesAvailable: originalLinks.allSatisfy { itemsByHash[$0.resourceHash] != nil },
                fingerprintMatches: BackupAssetResourcePlanner.legacyAssetFingerprint(resourceRoleSlotHashes: originalLinks.map {
                    (role: $0.role, slot: $0.slot, contentHash: $0.resourceHash)
                }) == asset.assetFingerprint,
                hasNonMetadata: originalLinks.contains { !ResourceRole.isMetadataOnly($0.role) }
            )
            if incomplete {
                assets[asset.assetFingerprint] = asset
                links[asset.assetFingerprint] = originalLinks
                continue
            }
            let fingerprint = BackupAssetResourcePlanner.assetFingerprint(resourceRoleSlotHashes: originalLinks.map {
                (role: $0.role, slot: $0.slot, contentHash: $0.resourceHash)
            })
            if fingerprint != asset.assetFingerprint {
                rekeyedAssetFingerprints.append((asset.assetFingerprint, fingerprint))
            }
            guard assets[fingerprint] == nil else { continue }
            assets[fingerprint] = RemoteManifestAsset(year: year, month: month, assetFingerprint: fingerprint,
                creationDateMs: asset.creationDateMs, backedUpAtMs: asset.backedUpAtMs,
                resourceCount: asset.resourceCount, totalFileSizeBytes: asset.totalFileSizeBytes)
            links[fingerprint] = originalLinks.map { link in
                RemoteAssetResourceLink(year: year, month: month, assetFingerprint: fingerprint,
                    resourceHash: link.resourceHash, role: link.role, slot: link.slot)
            }
        }
        try seedDatabase(Seed(resources: Array(itemsByFileName.values), assets: Array(assets.values), assetResourceLinks: links.values.flatMap { $0 }))
        try await dbQueue.write { try $0.execute(sql: "PRAGMA user_version = \(AssetContentFingerprint.version)") }
        try reloadCache()
        dirty = true
    }

    func replaceClient(_ newClient: RemoteStorageClientProtocol) {
        client = newClient
    }

    func containsAssetFingerprint(_ fingerprint: Data) -> Bool {
        assetsByFingerprint[fingerprint] != nil
    }

    /// Existing asset whose link set ⊇ the given (role, slot, hash) tuples — used by legacy
    /// import to skip bundles already represented by an Asset with extra (adjustment, etc.) roles.
    func findEnclosingAssetFingerprint(
        forResources resources: [(role: Int, slot: Int, hash: Data)]
    ) -> Data? {
        guard !resources.isEmpty else { return nil }
        // Candidates = fingerprints whose links cover ALL of resources' hashes.
        // Intersect over each hash bucket; if any hash has no asset, no enclosing exists.
        var candidates: Set<Data>?
        for r in resources {
            guard let bucket = assetsReferencingResource(r.hash), !bucket.isEmpty else { return nil }
            if let existing = candidates {
                let inter = existing.intersection(bucket)
                if inter.isEmpty { return nil }
                candidates = inter
            } else {
                candidates = bucket
            }
        }
        guard let candidates else { return nil }
        let needed = Self.linkKeySet(fromTuples: resources)
        for fingerprint in candidates {
            guard let have = linkKeySetByFingerprint[fingerprint] else { continue }
            if have.count < needed.count { continue }
            if have.isSuperset(of: needed) { return fingerprint }
        }
        return nil
    }

    /// Existing assets whose link set is a strict subset of the given (role, slot, hash) tuples
    /// — used by legacy import to find older partial Assets that the incoming bundle supersedes.
    func findStrictSubsetAssetFingerprints(
        forResources resources: [(role: Int, slot: Int, hash: Data)]
    ) -> [Data] {
        guard !resources.isEmpty else { return [] }
        // Candidates = fingerprints sharing AT LEAST ONE hash with resources. A strict subset's
        // links are a subset of resources' tuples → its hashes are necessarily a subset too.
        var candidates: Set<Data> = []
        for r in resources {
            if let bucket = assetsReferencingResource(r.hash) { candidates.formUnion(bucket) }
        }
        if candidates.isEmpty { return [] }
        let needed = Self.linkKeySet(fromTuples: resources)
        var result: [Data] = []
        for fingerprint in candidates {
            guard let have = linkKeySetByFingerprint[fingerprint] else { continue }
            if have.isEmpty { continue }
            if have.count >= needed.count { continue }
            if needed.isSuperset(of: have) { result.append(fingerprint) }
        }
        return result
    }

    private struct LinkKey: Hashable {
        let role: Int
        let slot: Int
        let hash: Data
    }

    private static func linkKeySet(fromTuples tuples: [(role: Int, slot: Int, hash: Data)]) -> Set<LinkKey> {
        Set(tuples.map { LinkKey(role: $0.role, slot: $0.slot, hash: $0.hash) })
    }

    private static func linkKeySet(fromLinks links: [RemoteAssetResourceLink]) -> Set<LinkKey> {
        Set(links.map { LinkKey(role: $0.role, slot: $0.slot, hash: $0.resourceHash) })
    }

    /// Rebuilds the link/hash indexes from `assetLinksByFingerprint`. Call after wholesale
    /// reloads (`reloadCache`, `seedDatabase`) where assetLinksByFingerprint is replaced en masse.
    func rebuildLinkIndexes() {
        linkKeySetByFingerprint.removeAll(keepingCapacity: true)
        assetsByResourceHash.removeAll(keepingCapacity: true)
        uploadReferencesByHash?.removeAll(keepingCapacity: true)
        linkKeySetByFingerprint.reserveCapacity(assetLinksByFingerprint.count)
        uploadMonthSummary = uploadMonthSummary.map { .init(month: $0.month) }
        for (fingerprint, links) in assetLinksByFingerprint {
            indexAddAsset(fingerprint: fingerprint, links: links)
        }
    }

    private func indexAddAsset(fingerprint: Data, links: [RemoteAssetResourceLink]) {
        linkKeySetByFingerprint[fingerprint] = Self.linkKeySet(fromLinks: links)
        if uploadReferencesByHash != nil {
            for link in links {
                uploadReferencesByHash?[link.resourceHash, default: ResourceReferences()].fingerprints.insert(fingerprint)
            }
            updateUploadMonthSummary(for: fingerprint, by: 1)
        } else {
            for link in links { assetsByResourceHash[link.resourceHash, default: []].insert(fingerprint) }
        }
    }

    private func indexRemoveAsset(fingerprint: Data) {
        updateUploadMonthSummary(for: fingerprint, by: -1)
        if let oldLinks = assetLinksByFingerprint[fingerprint] {
            for link in oldLinks {
                let hash = link.resourceHash
                if uploadReferencesByHash != nil {
                    uploadReferencesByHash?[hash]?.fingerprints.remove(fingerprint)
                    if uploadReferencesByHash?[hash]?.fingerprints.isEmpty == true { uploadReferencesByHash?[hash] = nil }
                } else {
                    assetsByResourceHash[hash]?.remove(fingerprint)
                    if assetsByResourceHash[hash]?.isEmpty == true { assetsByResourceHash[hash] = nil }
                }
            }
        }
        linkKeySetByFingerprint.removeValue(forKey: fingerprint)
    }

    private func assetsReferencingResource(_ hash: Data) -> Set<Data>? {
        uploadReferencesByHash?[hash]?.fingerprints ?? assetsByResourceHash[hash]
    }

    private func updateUploadMonthSummary(for fingerprint: Data, by change: Int) {
        guard var summary = uploadMonthSummary, assetsByFingerprint[fingerprint] != nil,
              let links = assetLinksByFingerprint[fingerprint] else { return }
        let roles = links.compactMap { itemsByHash[$0.resourceHash] != nil ? $0.role : nil }
        guard ResourceRole.containsRealMedia(roles) else { return }

        if ResourceRole.classify(roles: roles).isVideo { summary.videoCount += change }
        else { summary.photoCount += change }
        var seen = Set<Data>()
        for link in links {
            let hash = link.resourceHash
            guard seen.insert(hash).inserted, let resource = findResourceByHash(hash),
                  let previous = uploadReferencesByHash?[hash]?.displayableAssetCount else { continue }
            let count = previous + change
            uploadReferencesByHash?[hash]?.displayableAssetCount = count
            if previous == 0 { summary.totalSizeBytes += resource.fileSize }
            else if count == 0 { summary.totalSizeBytes -= resource.fileSize }
        }
        uploadMonthSummary = summary
    }

    private func updateResources(affecting hashes: some Sequence<Data>, _ update: () -> Void) {
        guard uploadMonthSummary != nil else { update(); return }
        var affected = Set<Data>()
        for hash in hashes {
            if let fingerprints = assetsReferencingResource(hash) { affected.formUnion(fingerprints) }
        }
        for fingerprint in affected { updateUploadMonthSummary(for: fingerprint, by: -1) }
        update()
        for fingerprint in affected { updateUploadMonthSummary(for: fingerprint, by: 1) }
    }

    func findByFileName(_ fileName: String) -> RemoteManifestResource? {
        itemsByFileName[fileName]
    }

    func findResourceByHash(_ hash: Data) -> RemoteManifestResource? {
        guard let fileName = itemsByHash[hash] else { return nil }
        return itemsByFileName[fileName]
    }

    func links(forAssetFingerprint fingerprint: Data) -> [RemoteAssetResourceLink] {
        assetLinksByFingerprint[fingerprint] ?? []
    }

    func remoteFileSize(named fileName: String) -> Int64? {
        remoteFilesByName[fileName]?.size
    }

    func existingFileNames() -> Set<String> {
        existingFileNameSet
    }

    func manifestFileNames() -> Set<String> {
        Set(itemsByFileName.keys)
    }

    func manifestResources() -> [RemoteManifestResource] {
        Array(itemsByFileName.values)
    }

    // Hex of every asset fingerprint recorded in this month — the live set for thumbnail-sidecar GC.
    func assetFingerprintHexes() -> Set<String> {
        Set(assetsByFingerprint.keys.map { $0.hexString })
    }

    /// Folded view of existingFileNames for Unicode-insensitive collision checks. Cached.
    func existingCollisionKeys() -> Set<String> {
        if let cache = collisionKeysCache { return cache }
        var built = Set<String>()
        built.reserveCapacity(existingFileNameSet.count)
        for name in existingFileNameSet {
            built.insert(RemoteFileNaming.collisionKey(for: name))
        }
        collisionKeysCache = built
        return built
    }

    func invalidateCollisionKeyCache() {
        collisionKeysCache = nil
    }

    /// Unsorted bulk export for snapshotCache — avoids sorting overhead
    /// since replaceMonth builds its own dictionaries by key.
    func unsortedSnapshot() -> (resources: [RemoteManifestResource], assets: [RemoteManifestAsset], links: [RemoteAssetResourceLink]) {
        (
            resources: Array(itemsByFileName.values),
            assets: Array(assetsByFingerprint.values),
            links: assetLinksByFingerprint.values.flatMap { $0 }
        )
    }

    @discardableResult
    func upsertResource(_ item: RemoteManifestResource) throws -> RemoteManifestResource {
        if let existingFileName = itemsByHash[item.contentHash],
           let existing = itemsByFileName[existingFileName] {
            return existing
        }

        try dbQueue.write { db in
            try db.execute(
                sql: """
                INSERT INTO resources (
                    fileName,
                    contentHash,
                    fileSize,
                    resourceType,
                    creationDateMs,
                    backedUpAtMs
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(fileName) DO UPDATE SET
                    contentHash = excluded.contentHash,
                    fileSize = excluded.fileSize,
                    resourceType = excluded.resourceType,
                    creationDateMs = excluded.creationDateMs,
                    backedUpAtMs = excluded.backedUpAtMs
                """,
                arguments: [
                    item.fileName,
                    item.contentHash,
                    item.fileSize,
                    item.resourceType,
                    item.creationDateMs,
                    item.backedUpAtMs
                ]
            )
        }

        let oldHash = itemsByFileName[item.fileName]?.contentHash
        updateResources(affecting: oldHash.map { [$0, item.contentHash] } ?? [item.contentHash]) {
            if let oldHash, oldHash != item.contentHash { itemsByHash[oldHash] = nil }
            itemsByFileName[item.fileName] = item
            itemsByHash[item.contentHash] = item.fileName
        }
        existingFileNameSet.insert(item.fileName)
        collisionKeysCache?.insert(RemoteFileNaming.collisionKey(for: item.fileName))
        dirty = true

        return item
    }

    func upsertAsset(
        _ asset: RemoteManifestAsset,
        links: [RemoteAssetResourceLink],
        replacingSubsetFingerprints: Set<Data> = []
    ) throws {
        for link in links where itemsByHash[link.resourceHash] == nil {
            throw NSError(
                domain: "MonthManifestStore",
                code: -11,
                userInfo: [NSLocalizedDescriptionKey: String(localized: "backup.manifest.error.missingResourceHash")]
            )
        }

        let normalizedLinks = links.sorted { lhs, rhs in
            if lhs.role != rhs.role { return lhs.role < rhs.role }
            if lhs.slot != rhs.slot { return lhs.slot < rhs.slot }
            return lhs.resourceHash.lexicographicallyPrecedes(rhs.resourceHash)
        }

        let subsetsToDelete = replacingSubsetFingerprints.subtracting([asset.assetFingerprint])

        try dbQueue.write { db in
            for fingerprint in subsetsToDelete {
                try db.execute(
                    sql: "DELETE FROM asset_resources WHERE assetFingerprint = ?",
                    arguments: [fingerprint]
                )
                try db.execute(
                    sql: "DELETE FROM assets WHERE assetFingerprint = ?",
                    arguments: [fingerprint]
                )
            }

            try db.execute(
                sql: """
                INSERT INTO assets (
                    assetFingerprint,
                    creationDateMs,
                    backedUpAtMs,
                    resourceCount,
                    totalFileSizeBytes
                ) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(assetFingerprint) DO UPDATE SET
                    creationDateMs = excluded.creationDateMs,
                    backedUpAtMs = excluded.backedUpAtMs,
                    resourceCount = excluded.resourceCount,
                    totalFileSizeBytes = excluded.totalFileSizeBytes
                """,
                arguments: [
                    asset.assetFingerprint,
                    asset.creationDateMs,
                    asset.backedUpAtMs,
                    asset.resourceCount,
                    asset.totalFileSizeBytes
                ]
            )

            try db.execute(
                sql: "DELETE FROM asset_resources WHERE assetFingerprint = ?",
                arguments: [asset.assetFingerprint]
            )

            for link in normalizedLinks {
                try db.execute(
                    sql: """
                    INSERT INTO asset_resources (
                        assetFingerprint,
                        resourceHash,
                        role,
                        slot
                    ) VALUES (?, ?, ?, ?)
                    """,
                    arguments: [
                        link.assetFingerprint,
                        link.resourceHash,
                        link.role,
                        link.slot
                    ]
                )
            }
        }

        for fingerprint in subsetsToDelete {
            indexRemoveAsset(fingerprint: fingerprint)
            assetsByFingerprint[fingerprint] = nil
            assetLinksByFingerprint[fingerprint] = nil
        }
        indexRemoveAsset(fingerprint: asset.assetFingerprint)
        assetsByFingerprint[asset.assetFingerprint] = asset
        assetLinksByFingerprint[asset.assetFingerprint] = normalizedLinks
        indexAddAsset(fingerprint: asset.assetFingerprint, links: normalizedLinks)
        dirty = true
    }

    func updateAssetCreationDate(_ date: Date?, for fingerprint: Data) throws -> RemoteManifestAsset? {
        let creationDateMs = LibraryCreationDate.optionalMilliseconds(date)
        guard let asset = assetsByFingerprint[fingerprint], asset.creationDateMs != creationDateMs else { return nil }
        let updated = RemoteManifestAsset(
            year: asset.year, month: asset.month, assetFingerprint: asset.assetFingerprint,
            creationDateMs: creationDateMs, backedUpAtMs: asset.backedUpAtMs,
            resourceCount: asset.resourceCount, totalFileSizeBytes: asset.totalFileSizeBytes
        )
        try dbQueue.write { db in
            try db.execute(sql: "UPDATE assets SET creationDateMs = ? WHERE assetFingerprint = ?",
                arguments: [creationDateMs, fingerprint])
        }
        assetsByFingerprint[fingerprint] = updated
        dirty = true
        return updated
    }

    func adoptLeftoverAsset(
        _ candidate: LeftoverAdoptionCandidate,
        backedUpAtMs: Int64 = Date().millisecondsSinceEpoch
    ) throws {
        let targetMonth = LibraryMonthKey(year: year, month: month)
        guard candidate.month == targetMonth,
              candidate.hasValidResourceShape else {
            throw NSError(domain: "MonthManifestStore", code: -51)
        }

        let fileNames = candidate.resources.map { $0.file.fileName }
        let hashes = candidate.resources.map(\.contentHash)
        guard Set(fileNames).count == fileNames.count,
              Set(hashes).count == hashes.count,
              fileNames.allSatisfy(RemotePathBuilder.isSafePathComponent),
              candidate.resources.allSatisfy({ !$0.contentHash.isEmpty && $0.fileSize >= 0 }),
              candidate.resources.allSatisfy({ itemsByFileName[$0.file.fileName] == nil }),
              candidate.resources.allSatisfy({ itemsByHash[$0.contentHash] == nil }),
              assetsByFingerprint[candidate.assetFingerprint] == nil else {
            throw NSError(domain: "MonthManifestStore", code: -52)
        }

        let resources = candidate.resources.map {
            RemoteManifestResource(
                year: year,
                month: month,
                fileName: $0.file.fileName,
                contentHash: $0.contentHash,
                fileSize: $0.fileSize,
                resourceType: $0.role,
                creationDateMs: $0.creationDateMs,
                backedUpAtMs: backedUpAtMs
            )
        }
        let asset = RemoteManifestAsset(
            year: year,
            month: month,
            assetFingerprint: candidate.assetFingerprint,
            creationDateMs: candidate.creationDateMs,
            backedUpAtMs: backedUpAtMs,
            resourceCount: resources.count,
            totalFileSizeBytes: candidate.totalFileSizeBytes
        )
        let links = candidate.resources.map {
            RemoteAssetResourceLink(
                year: year,
                month: month,
                assetFingerprint: asset.assetFingerprint,
                resourceHash: $0.contentHash,
                role: $0.role,
                slot: 0
            )
        }

        try dbQueue.write { db in
            for resource in resources {
                try db.execute(
                    sql: """
                    INSERT INTO resources (
                        fileName,
                        contentHash,
                        fileSize,
                        resourceType,
                        creationDateMs,
                        backedUpAtMs
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    arguments: [
                        resource.fileName,
                        resource.contentHash,
                        resource.fileSize,
                        resource.resourceType,
                        resource.creationDateMs,
                        resource.backedUpAtMs
                    ]
                )
            }
            try db.execute(
                sql: """
                INSERT INTO assets (
                    assetFingerprint,
                    creationDateMs,
                    backedUpAtMs,
                    resourceCount,
                    totalFileSizeBytes
                ) VALUES (?, ?, ?, ?, ?)
                """,
                arguments: [
                    asset.assetFingerprint,
                    asset.creationDateMs,
                    asset.backedUpAtMs,
                    asset.resourceCount,
                    asset.totalFileSizeBytes
                ]
            )
            for link in links {
                try db.execute(
                    sql: """
                    INSERT INTO asset_resources (
                        assetFingerprint,
                        resourceHash,
                        role,
                        slot
                    ) VALUES (?, ?, ?, ?)
                    """,
                    arguments: [
                        link.assetFingerprint,
                        link.resourceHash,
                        link.role,
                        link.slot
                    ]
                )
            }
        }

        updateResources(affecting: hashes) {
            for resource in resources {
                itemsByFileName[resource.fileName] = resource
                itemsByHash[resource.contentHash] = resource.fileName
                markRemoteFile(name: resource.fileName, size: resource.fileSize)
            }
        }
        assetsByFingerprint[asset.assetFingerprint] = asset
        assetLinksByFingerprint[asset.assetFingerprint] = links
        indexAddAsset(fingerprint: asset.assetFingerprint, links: links)
        dirty = true
    }

    func markRemoteFile(name: String, size: Int64) {
        remoteFilesByName[name] = RemoteFileMetadata(size: size)
        existingFileNameSet.insert(name)
        collisionKeysCache?.insert(RemoteFileNaming.collisionKey(for: name))
    }

    /// Phantom asset (assets row with no asset_resources rows) counts as incomplete.
    func isAssetIncomplete(_ fingerprint: Data) -> Bool {
        guard let asset = assetsByFingerprint[fingerprint] else { return false }
        let links = assetLinksByFingerprint[fingerprint] ?? []
        return Self.isAssetIncomplete(
            links: links,
            isResourceAvailable: { itemsByHash[$0] != nil },
            assetFingerprint: asset.assetFingerprint
        )
    }

    struct CleanupMissingResourcesResult {
        let removedResourceCount: Int
        let removedAssetCount: Int
        let removedOrphanLinkCount: Int
    }

    /// Also integrally deletes any asset left without displayable photo/video media after the resource removal
    /// (fully-orphan, or only an adjustment sidecar / audio left). Same `hasBackedUpMedia` rule as `reconcileMonth`.
    /// Throws → manifest unchanged.
    func cleanupMissingResources(missingHashes: Set<Data>) throws -> CleanupMissingResourcesResult {
        let actualMissing = missingHashes.intersection(itemsByHash.keys)

        // Iterate assetsByFingerprint.keys to cover phantom assets (no link entries).
        var assetsToRemove: Set<Data> = []
        for fingerprint in assetsByFingerprint.keys {
            let links = assetLinksByFingerprint[fingerprint] ?? []
            if !Self.hasBackedUpMedia(links: links, isResourceAvailable: { !actualMissing.contains($0) && itemsByHash[$0] != nil }) {
                assetsToRemove.insert(fingerprint)
            }
        }

        let orphanLinkFingerprints = Set(assetLinksByFingerprint.keys).subtracting(assetsByFingerprint.keys)
        let orphanedResources = resourcesSolelyReferencedBy(assetsToRemove.union(orphanLinkFingerprints), alreadyMissing: actualMissing)
        return try applyDeletions(
            assetsToRemove: assetsToRemove,
            orphanLinkFingerprints: orphanLinkFingerprints,
            missingHashes: actualMissing.union(orphanedResources)
        )
    }

    // Resources referenced ONLY by the fingerprints being removed — passed the FULL removed set (assets to prune
    // + the orphan links being swept) so a resource reachable solely through a swept orphan link is reclaimed too,
    // not just ones a pruned asset solely owned. No surviving real asset owns them, so removing those link rows
    // orphans these resources; delete them as well, else the leftover scanner keeps treating the row as expected →
    // the remote file leaks forever. `alreadyMissing` is skipped (already counted).
    private func resourcesSolelyReferencedBy(_ removedFingerprints: Set<Data>, alreadyMissing: Set<Data>) -> Set<Data> {
        var orphaned: Set<Data> = []
        for fingerprint in removedFingerprints {
            for link in assetLinksByFingerprint[fingerprint] ?? [] {
                let hash = link.resourceHash
                guard itemsByHash[hash] != nil, !alreadyMissing.contains(hash), !orphaned.contains(hash) else { continue }
                let survivingRealOwner = (assetsReferencingResource(hash) ?? []).contains {
                    !removedFingerprints.contains($0) && assetsByFingerprint[$0] != nil
                }
                if !survivingRealOwner { orphaned.insert(hash) }
            }
        }
        return orphaned
    }

    /// Load-time reconcile/schema-sync: prune resources missing from the remote listing, then push the
    /// change. This is the first remote manifest write a Lite worker performs; the dirty flush re-asserts
    /// the store-owned Lite write lease inside `flushToRemote` and fails closed if it is lost, so a
    /// lost/foreign lease never overwrites a foreign writer's manifest.
    func reconcileWithRemoteListing(
        _ remoteFileNames: Set<String>
    ) async throws -> CleanupMissingResourcesResult {
        let missing = itemsByFileName.values
            .filter { !remoteFileNames.contains($0.fileName) }
            .map(\.contentHash)
        let result = try cleanupMissingResources(missingHashes: Set(missing))
        if dirty {
            try await flushToRemote()
        }
        return result
    }

    /// Verify-path reconcile. Prunes only the MEANINGLESS records — a phantom (no resolvable link) or a
    /// config-only record (only an adjustment sidecar resolves) has no real media and can't be restored to
    /// anything, so it's dropped. A partial-but-has-media record (missing some resources, or a fingerprint that
    /// no longer matches its link set) is KEPT: it still holds valid media the user can restore as a new,
    /// differently-fingerprinted asset. Same `hasBackedUpMedia` rule as `cleanupMissingResources`; the extra
    /// `missingFileNames` handling folds a remote-listing gap into the missing set first.
    func reconcileMonth(
        missingFileNames: Set<String> = [],
        missingHashes: Set<Data> = []
    ) throws -> CleanupMissingResourcesResult {
        var allMissingHashes = missingHashes
        for name in missingFileNames {
            if let res = itemsByFileName[name] {
                allMissingHashes.insert(res.contentHash)
            }
        }
        let actualMissing = allMissingHashes.intersection(itemsByHash.keys)
        let availableHashes = Set(itemsByHash.keys).subtracting(actualMissing)

        var assetsToRemove: Set<Data> = []
        for fingerprint in assetsByFingerprint.keys {
            let links = assetLinksByFingerprint[fingerprint] ?? []
            // Delete only records with no real media left (phantom / all-missing / config-only). Keep anything
            // with a resolvable non-metadata resource — that's a valid, restorable backup under the has-media rule.
            if !Self.hasBackedUpMedia(links: links, isResourceAvailable: { availableHashes.contains($0) }) {
                assetsToRemove.insert(fingerprint)
            }
        }

        let orphanLinkFingerprints = Set(assetLinksByFingerprint.keys)
            .subtracting(assetsByFingerprint.keys)
        let orphanedResources = resourcesSolelyReferencedBy(assetsToRemove.union(orphanLinkFingerprints), alreadyMissing: actualMissing)

        return try applyDeletions(
            assetsToRemove: assetsToRemove,
            orphanLinkFingerprints: orphanLinkFingerprints,
            missingHashes: actualMissing.union(orphanedResources)
        )
    }

    // Removes one asset and any resources it was the sole referrer of (ref-counted via the in-memory
    // assetsByResourceHash index), returning the file names of the now-unreferenced resource files so the
    // caller can delete them from the remote. The caller must hold the write lease and call
    // flushToRemote() afterwards to publish the manifest. Reuses the tested applyDeletions path.
    func removeAsset(fingerprint: Data) throws -> [String] {
        guard containsAssetFingerprint(fingerprint) else { return [] }
        // Sweep every orphan link (a fingerprint in the link table with no asset row, e.g. an interrupted write),
        // including ones pointing at a still-live shared resource — so a delete leaves no link-only garbage that
        // would otherwise keep flushing into the cache/snapshot. Matches the reconcile paths.
        let orphanLinkFingerprints = Set(assetLinksByFingerprint.keys).subtracting(assetsByFingerprint.keys)
        // Resources only this asset (or a swept orphan link) owns, with no surviving real owner → their remote
        // files can be deleted; return the names for the caller's LeasedRemoteWriter.
        let orphanHashes = resourcesSolelyReferencedBy(orphanLinkFingerprints.union([fingerprint]), alreadyMissing: [])
        let orphanFileNames = orphanHashes.compactMap { itemsByHash[$0] }
        _ = try applyDeletions(assetsToRemove: [fingerprint], orphanLinkFingerprints: orphanLinkFingerprints, missingHashes: orphanHashes)
        return orphanFileNames
    }

    private func applyDeletions(
        assetsToRemove: Set<Data>,
        orphanLinkFingerprints: Set<Data> = [],
        missingHashes actualMissing: Set<Data>
    ) throws -> CleanupMissingResourcesResult {
        let linkFingerprintsToDelete = assetsToRemove.union(orphanLinkFingerprints)
        guard !actualMissing.isEmpty || !linkFingerprintsToDelete.isEmpty else {
            return CleanupMissingResourcesResult(
                removedResourceCount: 0,
                removedAssetCount: 0,
                removedOrphanLinkCount: 0
            )
        }

        try dbQueue.write { db in
            if !linkFingerprintsToDelete.isEmpty {
                try Self.forEachDataChunk(linkFingerprintsToDelete) { chunk, placeholders in
                    try db.execute(
                        sql: "DELETE FROM asset_resources WHERE assetFingerprint IN (\(placeholders))",
                        arguments: StatementArguments(chunk)
                    )
                }
            }
            if !assetsToRemove.isEmpty {
                try Self.forEachDataChunk(assetsToRemove) { chunk, placeholders in
                    try db.execute(
                        sql: "DELETE FROM assets WHERE assetFingerprint IN (\(placeholders))",
                        arguments: StatementArguments(chunk)
                    )
                }
            }
            if !actualMissing.isEmpty {
                try Self.forEachDataChunk(actualMissing) { chunk, placeholders in
                    try db.execute(
                        sql: "DELETE FROM resources WHERE contentHash IN (\(placeholders))",
                        arguments: StatementArguments(chunk)
                    )
                }
            }
        }

        for fingerprint in assetsToRemove {
            indexRemoveAsset(fingerprint: fingerprint)
            assetsByFingerprint.removeValue(forKey: fingerprint)
            assetLinksByFingerprint.removeValue(forKey: fingerprint)
        }
        for fingerprint in orphanLinkFingerprints {
            indexRemoveAsset(fingerprint: fingerprint)
            assetLinksByFingerprint.removeValue(forKey: fingerprint)
        }
        updateResources(affecting: actualMissing) {
            for hash in actualMissing {
                guard let fileName = itemsByHash.removeValue(forKey: hash) else { continue }
                itemsByFileName.removeValue(forKey: fileName)
                if remoteFilesByName[fileName] == nil {
                    existingFileNameSet.remove(fileName)
                    collisionKeysCache = nil
                }
            }
        }
        dirty = true

        return CleanupMissingResourcesResult(
            removedResourceCount: actualMissing.count,
            removedAssetCount: assetsToRemove.count,
            removedOrphanLinkCount: orphanLinkFingerprints.count
        )
    }

    // SQLite default SQLITE_MAX_VARIABLE_NUMBER is 999; chunk to stay safely below.
    private static func forEachDataChunk<C: Collection>(
        _ values: C,
        body: (_ chunk: [Data], _ placeholders: String) throws -> Void
    ) rethrows where C.Element == Data {
        let chunkSize = 400
        var buffer: [Data] = []
        buffer.reserveCapacity(chunkSize)
        for value in values {
            buffer.append(value)
            if buffer.count == chunkSize {
                let placeholders = Array(repeating: "?", count: buffer.count).joined(separator: ", ")
                try body(buffer, placeholders)
                buffer.removeAll(keepingCapacity: true)
            }
        }
        if !buffer.isEmpty {
            let placeholders = Array(repeating: "?", count: buffer.count).joined(separator: ", ")
            try body(buffer, placeholders)
        }
    }

    @discardableResult
    @concurrent
    func flushToRemote(ignoreCancellation: Bool = false) async throws -> Bool {
        if ignoreCancellation {
            return try await Task { try await self.flushAndPublish(ignoreCancellation: true) }.value
        }
        return try await flushAndPublish(ignoreCancellation: false)
    }

    private func flushAndPublish(ignoreCancellation: Bool) async throws -> Bool {
        do {
            let committed = try await flushManifest(ignoreCancellation: ignoreCancellation)
            if committed { publishSnapshot(remoteChanged: true) }
            return committed
        } catch {
            snapshotObserver?(.uncertain)
            throw error
        }
    }

    func publishSnapshot(remoteChanged: Bool = false) {
        guard let snapshotObserver else { return }
        let snapshot = unsortedSnapshot()
        snapshotObserver(.confirmed(RemoteLibraryMonthDelta(month: LibraryMonthKey(year: year, month: month),
            resources: snapshot.resources, assets: snapshot.assets, assetResourceLinks: snapshot.links),
            remoteChanged: remoteChanged))
    }

    private func flushManifest(ignoreCancellation: Bool = false) async throws -> Bool {
        guard dirty else { return false }
        try await assertLiteWriteOwnership(ignoreCancellation: ignoreCancellation)
        if !ignoreCancellation {
            try Task.checkCancellation()
        }
        // A directory introduced at the canonical month path after load is damaged/foreign control state:
        // fail closed before publishing. loadOrCreate's guard runs only at load, and RemoteMoveReplace is
        // type-blind, so a post-load directory would otherwise be moved aside and deleted by the publish.
        if layout == .lite {
            try await assertLiteCanonicalPathNotDirectory(ignoreCancellation: ignoreCancellation)
        }
        let manifestDirectory = manifestDirectoryAbsolutePath
        let remoteClient = client
        do {
            try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                try await remoteClient.createDirectory(path: manifestDirectory)
            }
        } catch {
            stepLogger?(String.localizedStringWithFormat(
                String(localized: "backup.manifest.diagnostic.createMonthDirFailed"),
                monthRelativePath,
                error.localizedDescription
            ))
            throw error
        }
        if !ignoreCancellation {
            try Task.checkCancellation()
        }

        // Upload an integrity-checked snapshot, not the live DB: the live file can be mid-write or
        // hold WAL pages, and we want a stable byte image to read back and verify against.
        let exportURL = Self.makeLocalManifestURL(year: year, month: month)
        defer { Self.removeScratchFile(at: exportURL) }
        if layout == .lite {
            try await dbQueue.write { try $0.execute(sql: "PRAGMA user_version = \(AssetContentFingerprint.version)") }
        }
        try exportVerifiedManifestCopy(to: exportURL)
        if !ignoreCancellation {
            try Task.checkCancellation()
        }

        let finalPath = manifestAbsolutePath

        if layout == .lite, let localClient = remoteClient as? LocalVolumeClient {
            try await publishManifestOnLocalFileSystem(
                client: localClient,
                exportURL: exportURL,
                finalPath: finalPath,
                ignoreCancellation: ignoreCancellation
            )
            dirty = false
            return true
        }

        let exportedData = try Data(contentsOf: exportURL)

        // Non-independent MOVE backend (cloud WebDAV that aliases content): temp→MOVE→delete would let the temp
        // delete destroy the moved canonical, so publish straight to the canonical with a durable `.bak`.
        if layout == .lite, await remoteClient.resolveMoveIsNonIndependent(basePath: basePath) {
            try await publishManifestByDirectPut(
                exportURL: exportURL,
                exportedData: exportedData,
                finalPath: finalPath,
                ignoreCancellation: ignoreCancellation
            )
            dirty = false
            return true
        }

        let tempRemotePath = scratchManifestPath(suffix: "tmp")
        let backupRemotePath: String
        let backedUpPriorFinal: Bool
        let oneDrivePublishOutcome: OneDriveManifestPublishOutcome?

        do {
            do {
                try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                    try await remoteClient.upload(
                        localURL: exportURL,
                        remotePath: tempRemotePath,
                        respectTaskCancellation: !ignoreCancellation,
                        onProgress: nil
                    )
                }
                if layout == .lite {
                    await liteMonthsListing?.noteScratchCreated(path: tempRemotePath, basePath: basePath)
                }
            } catch {
                if !(error is CancellationError) {
                    stepLogger?(String.localizedStringWithFormat(
                        String(localized: "backup.manifest.diagnostic.uploadManifestTempFailed"),
                        monthRelativePath,
                        error.localizedDescription
                    ))
                }
                throw error
            }
            if !ignoreCancellation {
                try Task.checkCancellation()
            }
            let publishResult = try await moveReplacingExistingManifest(
                tempRemotePath: tempRemotePath,
                finalPath: finalPath,
                ignoreCancellation: ignoreCancellation
            )
            backupRemotePath = publishResult.backupPath
            backedUpPriorFinal = publishResult.backedUpPriorFinal
            oneDrivePublishOutcome = publishResult.oneDriveOutcome
            if layout == .lite {
                await liteMonthsListing?.invalidate(basePath: basePath)
            }
        } catch {
            if layout == .lite {
                await liteMonthsListing?.invalidate(basePath: basePath)
            }
            if !ignoreCancellation, Task.isCancelled || error is CancellationError {
                throw CancellationError()
            }
            if !ignoreCancellation {
                try Task.checkCancellation()
            }
            if let oneDriveClient = remoteClient as? OneDriveManifestItemIDClient {
                do {
                    try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                        try await oneDriveClient.deleteKnownPresentFile(path: tempRemotePath)
                    }
                    await liteMonthsListing?.noteDeleted(path: tempRemotePath)
                } catch {}
            } else if (try? await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation, {
                try await remoteClient.exists(path: tempRemotePath)
            })) == true {
                do {
                    try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                        try await remoteClient.delete(path: tempRemotePath)
                    }
                    await liteMonthsListing?.noteDeleted(path: tempRemotePath)
                } catch {}
            }
            throw error
        }

        if !ignoreCancellation {
            try Task.checkCancellation()
        }
        if remoteClient is OneDriveManifestItemIDClient {
            await liteMonthsListing?.noteDeleted(path: tempRemotePath)
        } else if (try? await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation, {
            try await remoteClient.exists(path: tempRemotePath)
        })) == true {
            do {
                try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                    try await remoteClient.delete(path: tempRemotePath)
                }
                await liteMonthsListing?.noteDeleted(path: tempRemotePath)
            } catch {}
        }

        if !ignoreCancellation {
            try Task.checkCancellation()
        }
        // Confirm the persisted manifest is byte-identical to what we uploaded before declaring the
        // flush durable. A read-back mismatch leaves `dirty` set so the next flush re-uploads.
        do {
            try await verifyRemoteManifestBytes(
                at: finalPath,
                expected: exportedData,
                knownOneDriveFile: oneDrivePublishOutcome?.finalFile,
                ignoreCancellation: ignoreCancellation
            )
        } catch {
            // The replacement did not read back byte-exact, so it is not durable. If we overwrote an existing
            // canonical, revert to the prior good manifest we backed up — a valid-but-mismatched replacement
            // must not be left canonical (cleanup would otherwise reclaim the backup as redundant scratch).
            if backedUpPriorFinal {
                await restorePriorCanonicalFromBackup(
                    backupPath: backupRemotePath,
                    finalPath: finalPath,
                    ignoreCancellation: ignoreCancellation
                )
            }
            // A proven byte-wrong canonical published with NO prior canonical (a fresh Lite month: no `.bak`)
            // must be removed under ownership so the month routes recoverable next run, mirroring the version
            // commit path (VersionManifestWriter.removeProvenBadCanonical) — a later loadOrCreate would otherwise
            // wedge on invalid bytes that orphan cleanup can't repair without scratch. Gate on `backedUpPriorFinal`
            // (authoritative, from the publish) — never the restore-probe outcome: an existing-canonical revert
            // that lands server-side but faults to the client returns `.unresolved` with the prior-good already
            // restored, and deleting then would erase it. The proven-mismatch flag (not the surfaced error) keeps
            // a coincident cancellation from shadowing the mismatch, and a pure transient read-back fault never
            // sets it. removeProvenBadFreshCanonical is cancellation-shielded and re-proves ownership per attempt.
            if layout == .lite, !backedUpPriorFinal, readBackProvedCanonicalByteWrong {
                await removeProvenBadFreshCanonical(finalPath: finalPath, ignoreCancellation: ignoreCancellation)
            }
            throw error
        }

        // Read-back proved the replacement durable, so the prior canonical we backed up is now redundant.
        // Drop it inline (like the temp above) so a surviving month `.bak` always means an unverified
        // replacement — letting cleanup preserve it instead of reclaiming the last verified-good copy.
        if let oneDriveClient = remoteClient as? OneDriveManifestItemIDClient {
            if let backupFile = oneDrivePublishOutcome?.backupFile {
                do {
                    try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                        try await oneDriveClient.deleteKnownPresentFile(backupFile)
                    }
                    await liteMonthsListing?.noteDeleted(path: backupRemotePath)
                } catch {}
            }
        } else if (try? await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation, {
            try await remoteClient.exists(path: backupRemotePath)
        })) == true {
            do {
                try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                    try await remoteClient.delete(path: backupRemotePath)
                }
                await liteMonthsListing?.noteDeleted(path: backupRemotePath)
            } catch {}
        }

        // Cancellation after verification cannot undo the committed manifest.
        dirty = false
        return true
    }

    // Publishes the manifest straight to the canonical path (no temp/MOVE/delete), then read-back verifies. The
    // only durable publish where MOVE isn't independent.
    private func publishManifestByDirectPut(
        exportURL: URL,
        exportedData: Data,
        finalPath: String,
        ignoreCancellation: Bool
    ) async throws {
        // Scope the proven-mismatch flag to THIS publish: a prior attempt's true value must not make the catch
        // below skip re-verification and delete a valid canonical that landed during a later upload failure.
        readBackProvedCanonicalByteWrong = false
        try await assertLiteWriteOwnership(ignoreCancellation: ignoreCancellation)
        let remoteClient = client
        let backupPath = scratchManifestPath(suffix: "bak")

        // Snapshot the prior canonical: only a definitive not-found means a fresh month. Any other download fault
        // fails closed rather than overwrite an existing canonical with no recovery.
        let priorSnapshotURL = Self.makeLocalManifestURL(year: year, month: month)
        defer { Self.removeScratchFile(at: priorSnapshotURL) }
        var priorSnapshotCaptured = false
        do {
            try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                try await remoteClient.download(remotePath: finalPath, localURL: priorSnapshotURL)
            }
            priorSnapshotCaptured = true
        } catch {
            if !ignoreCancellation, Task.isCancelled || error is CancellationError {
                throw CancellationError()
            }
            guard RemoteFaultLite.classify(error) == .notFound else { throw error }
        }

        // A durable recovery scratch (independent direct PUT, never MOVEd) MUST land before we overwrite the
        // canonical and is kept until the publish verifies. Existing month → back up the prior bytes; fresh month
        // → stage the new bytes. A crash mid-overwrite then leaves a valid scratch for cleanup to restore from.
        // Re-prove the lease first (the download above can outlast it); any scratch upload failure fails closed.
        let recoveryScratchPath = priorSnapshotCaptured ? backupPath : scratchManifestPath(suffix: "tmp")
        let recoverySourceURL = priorSnapshotCaptured ? priorSnapshotURL : exportURL
        try await assertLiteWriteOwnership(ignoreCancellation: ignoreCancellation)
        do {
            try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                try await remoteClient.upload(
                    localURL: recoverySourceURL,
                    remotePath: recoveryScratchPath,
                    respectTaskCancellation: !ignoreCancellation,
                    onProgress: nil
                )
            }
        } catch {
            // The upload may have landed server-side before the client saw a failure (a post-2xx cancellation): drop
            // the cached listing so a same-session load/cleanup re-lists and sees the possibly-landed recovery scratch
            // rather than trusting a stale cache.
            if layout == .lite { await liteMonthsListing?.invalidate(basePath: basePath) }
            throw error
        }
        // Reflect the recovery scratch in the session listing cache immediately (mirrors the MOVE path): if the
        // canonical PUT below then fails, the fresh-over-scratch load guard and cleanup must see this sole recovery
        // copy rather than trust a stale cached listing.
        if layout == .lite {
            await liteMonthsListing?.noteScratchCreated(path: recoveryScratchPath, basePath: basePath)
        }

        // Re-prove the lease right before the overwrite: the awaits above can outlast it, and a lost lease must not
        // clobber a successor writer's canonical (mirrors RemoteMoveReplace).
        try await assertLiteWriteOwnership(ignoreCancellation: ignoreCancellation)

        var didStartReadBackVerification = false
        do {
            try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                try await remoteClient.upload(
                    localURL: exportURL,
                    remotePath: finalPath,
                    respectTaskCancellation: !ignoreCancellation,
                    onProgress: nil
                )
            }
            if layout == .lite {
                await liteMonthsListing?.invalidate(basePath: basePath)
            }
            if !ignoreCancellation {
                try Task.checkCancellation()
            }
            didStartReadBackVerification = true
            try await verifyRemoteManifestBytes(
                at: finalPath,
                expected: exportedData,
                knownOneDriveFile: nil,
                ignoreCancellation: ignoreCancellation
            )
        } catch {
            // The canonical PUT may have landed server-side before the client saw a failure (a post-2xx
            // cancellation, or a response fault after a verified byte-exact write): drop the cached listing so a
            // same-session digest scan / load re-lists the actual server state instead of trusting a stale cache.
            if layout == .lite { await liteMonthsListing?.invalidate(basePath: basePath) }
            // Failed publish: keep the durable `.bak` for recovery. Best-effort restore from the local snapshot;
            // a fresh proven-byte-wrong canonical is removed so the next run re-mints. dirty stays for the retry.
            if priorSnapshotCaptured {
                await restorePriorCanonicalFromLocalSnapshot(
                    snapshotURL: priorSnapshotURL,
                    finalPath: finalPath,
                    ignoreCancellation: ignoreCancellation
                )
            } else if layout == .lite {
                // The upload may have thrown after landing bad bytes; the success-path verify never ran. Re-verify
                // (idempotent, only to set the proven-wrong flag) so a fresh proven-byte-wrong canonical is removed
                // — an inconclusive read never deletes.
                if !didStartReadBackVerification, !readBackProvedCanonicalByteWrong {
                    try? await verifyRemoteManifestBytes(
                        at: finalPath,
                        expected: exportedData,
                        knownOneDriveFile: nil,
                        ignoreCancellation: ignoreCancellation
                    )
                }
                if readBackProvedCanonicalByteWrong {
                    await removeProvenBadFreshCanonical(finalPath: finalPath, ignoreCancellation: ignoreCancellation)
                }
            }
            throw error
        }

        // Verified durable → the recovery scratch is redundant; drop it (independent blob, safe to delete).
        await bestEffortDeleteScratch(path: recoveryScratchPath, ignoreCancellation: ignoreCancellation)
    }

    private func publishManifestOnLocalFileSystem(
        client: LocalVolumeClient,
        exportURL: URL,
        finalPath: String,
        ignoreCancellation: Bool
    ) async throws {
        try await assertLiteWriteOwnership(ignoreCancellation: ignoreCancellation)
        do {
            try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                if try await client.metadata(path: self.monthAbsolutePath)?.isDirectory == true {
                    try await client.synchronizeDirectory(path: self.monthAbsolutePath)
                }
                try await client.upload(
                    localURL: exportURL,
                    remotePath: finalPath,
                    respectTaskCancellation: !ignoreCancellation,
                    onProgress: nil
                )
                try await client.synchronizeDirectory(path: self.manifestDirectoryAbsolutePath)
            }
        } catch {
            await liteMonthsListing?.invalidate(basePath: basePath)
            throw error
        }
        await liteMonthsListing?.invalidate(basePath: basePath)
        guard let canonicalURL = await client.directReadURL(forRemotePath: finalPath),
              FileManager.default.contentsEqual(
                  atPath: exportURL.path,
                  andPath: canonicalURL.path
              ) else {
            throw Self.makeReadBackVerificationError(manifestPath: monthRelativePath)
        }
    }

    // Reverts an existing canonical to its local snapshot after a failed direct overwrite. Ownership-gated,
    // best-effort; NEVER deletes the canonical — the direct path keeps no other recovery copy, and the write may
    // have failed before clobbering the still-good canonical. dirty stays set for the retry.
    private func restorePriorCanonicalFromLocalSnapshot(
        snapshotURL: URL,
        finalPath: String,
        ignoreCancellation: Bool
    ) async {
        let remoteClient = client
        do {
            try await assertLiteWriteOwnership(ignoreCancellation: ignoreCancellation)
            try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                try await remoteClient.upload(
                    localURL: snapshotURL,
                    remotePath: finalPath,
                    respectTaskCancellation: !ignoreCancellation,
                    onProgress: nil
                )
            }
            if layout == .lite {
                await liteMonthsListing?.invalidate(basePath: basePath)
            }
        } catch {}
    }

    // Best-effort removal of a redundant `.bak` after a verified direct publish; failures are ignored.
    private func bestEffortDeleteScratch(path: String, ignoreCancellation: Bool) async {
        let remoteClient = client
        guard (try? await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation, {
            try await remoteClient.exists(path: path)
        })) == true else { return }
        // Only note the deletion once it actually succeeds — a failed delete must not hide a still-present scratch
        // (which can alias the canonical) from the listing cache.
        do {
            try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                try await remoteClient.delete(path: path)
            }
            await liteMonthsListing?.noteDeleted(path: path)
        } catch {}
    }

    /// Fails a dirty `.lite` flush closed unless the store-owned write lease is present and still valid.
    /// V1 and read-only stores hold no lease and pass through. Runs before any remote mutation.
    private func assertLiteWriteOwnership(ignoreCancellation: Bool = false) async throws {
        try await assertLiteOwnership(ignoreCancellation: ignoreCancellation) { try await $0.assertWrite() }
    }

    // Only the two canonical deletes below (clearing a proven-bad final before restore/re-mint). Deleting a
    // canonical a successor may own is unrecoverable for that writer, so it never runs on in-memory confidence.
    private func assertLiteDestructiveOwnership(ignoreCancellation: Bool = false) async throws {
        try await assertLiteOwnership(ignoreCancellation: ignoreCancellation) { try await $0.assertDestructive() }
    }

    private func assertLiteOwnership(
        ignoreCancellation: Bool,
        _ gate: @escaping @Sendable (RepoOwnershipGates) async throws -> Void
    ) async throws {
        guard layout == .lite else { return }
        guard let liteWriteOwnership else {
            throw LiteRepoError.ownershipLost
        }
        if ignoreCancellation {
            try await Task { try await gate(liteWriteOwnership) }.value
        } else {
            try await gate(liteWriteOwnership)
        }
    }

    /// Directory check at the canonical Lite month path before publish. An unresolved type probe is not
    /// proof the slot is safe to replace: propagate the fault so the flush fails closed (matching
    /// loadOrCreate's load-time guard), rather than letting the type-blind publish move/delete a directory
    /// we couldn't rule out. A genuine absence (`metadata == nil`) is a safe fresh/file slot and proceeds.
    private func assertLiteCanonicalPathNotDirectory(ignoreCancellation: Bool) async throws {
        let probe = try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
            try await self.client.metadata(path: self.manifestAbsolutePath)
        }
        if probe?.isDirectory == true {
            throw LiteRepoError.existingLiteManifestConflict(
                month: LibraryMonthKey(year: year, month: month).text
            )
        }
    }

    /// `VACUUM INTO` produces stable bytes independent of the live database and its WAL.
    private func exportVerifiedManifestCopy(to exportURL: URL) throws {
        Self.removeScratchFile(at: exportURL)   // VACUUM INTO refuses to overwrite an existing file.
        try dbQueue.vacuum(into: exportURL.path)
        try Self.runQuickCheck(on: exportURL)
    }

    static func runQuickCheck(on url: URL) throws {
        let results = try RemoteSqliteValidator.quickCheckResults(at: url)
        guard results == ["ok"] else {
            throw makeManifestQuickCheckError(results: results)
        }
    }

    private func verifyRemoteManifestBytes(
        at finalPath: String,
        expected: Data,
        knownOneDriveFile: OneDriveKnownFile? = nil,
        ignoreCancellation: Bool
    ) async throws {
        let verifyURL = Self.makeLocalManifestURL(year: year, month: month)
        let remoteClient = client
        defer { Self.removeScratchFile(at: verifyURL) }
        readBackProvedCanonicalByteWrong = false

        var lastFailure: Error?
        // A proven byte mismatch (the download succeeded but the bytes are wrong) outranks a later attempt's
        // transient download fault: without this, a fault on the second attempt shadows the mismatch, so
        // flushToRemote misreads the failure as transient and skips removeProvenBadFreshCanonical, wedging a
        // byte-wrong fresh canonical.
        var provenMismatch: Error?
        for attempt in 0..<2 {
            Self.removeScratchFile(at: verifyURL)
            do {
                try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                    if let knownOneDriveFile,
                       let oneDriveClient = remoteClient as? OneDriveManifestItemIDClient {
                        try await self.assertLiteWriteOwnership(ignoreCancellation: ignoreCancellation)
                        try await oneDriveClient.downloadKnownFileForReadBackVerification(
                            knownOneDriveFile,
                            localURL: verifyURL
                        )
                    } else {
                        try await remoteClient.downloadForReadBackVerification(
                            remotePath: finalPath,
                            localURL: verifyURL
                        )
                    }
                }
            } catch {
                let isCancellationError = RemoteFaultLite.classify(error) == .cancelled
                if !ignoreCancellation && (Task.isCancelled || isCancellationError) {
                    throw CancellationError()
                }
                if let provenMismatch { throw provenMismatch }
                if isCancellationError {
                    throw Self.makeReadBackDownloadError(
                        manifestPath: monthRelativePath,
                        underlying: error
                    )
                }
                lastFailure = Self.makeReadBackDownloadError(
                    manifestPath: monthRelativePath,
                    underlying: error
                )
                if error is RemoteReadBackRetryExhaustedError { throw lastFailure! }
                if attempt == 0 { continue }
                throw lastFailure!
            }
            if !ignoreCancellation {
                try Task.checkCancellation()
            }
            let actual = (try? Data(contentsOf: verifyURL)) ?? Data()
            guard actual == expected else {
                // The download succeeded but the bytes are wrong: the canonical is proven byte-wrong. Record it
                // durably so the cleanup gate survives a later attempt's cancellation/transient fault re-surfacing.
                readBackProvedCanonicalByteWrong = true
                let mismatch = Self.makeReadBackMismatchError(
                    manifestPath: monthRelativePath,
                    expectedByteCount: expected.count,
                    actualByteCount: actual.count
                )
                provenMismatch = mismatch
                lastFailure = mismatch
                if attempt == 0 { continue }
                throw mismatch
            }
            return
        }
        throw provenMismatch ?? lastFailure ?? Self.makeReadBackVerificationError(manifestPath: monthRelativePath)
    }

    static func isReadBackVerificationError(_ error: Error) -> Bool {
        let ns = error as NSError
        return ns.domain == "MonthManifestStore" && ns.code == -36
    }

    // Marks a clear backend not-found on the *initial* canonical download (canonical deleted between the
    // caller's metadata probe and the fetch). Distinct from a later schema-flush/read-back error that merely
    // wraps a not-found under NSUnderlyingErrorKey, so callers can evict only on this initial-download absence.
    static func makeManifestDownloadNotFoundError(manifestPath: String, underlying: Error) -> NSError {
        NSError(
            domain: "MonthManifestStore",
            code: -33,
            userInfo: [
                NSLocalizedDescriptionKey: String.localizedStringWithFormat(
                    String(localized: "backup.manifest.error.downloadExistingManifest"),
                    manifestPath
                ),
                NSUnderlyingErrorKey: underlying
            ]
        )
    }

    static func isManifestDownloadNotFoundError(_ error: Error) -> Bool {
        let ns = error as NSError
        return ns.domain == "MonthManifestStore" && ns.code == -33
    }

    // Distinguishes a definitive byte mismatch (the persisted bytes are proven wrong) from a transient
    // read-back download fault (the bytes could not be read, and may sit over an actually-good canonical).
    private static let readBackMismatchUserInfoKey = "MonthManifestStoreReadBackMismatch"

    static func isReadBackMismatchError(_ error: Error) -> Bool {
        let ns = error as NSError
        return ns.domain == "MonthManifestStore" && ns.code == -36
            && (ns.userInfo[readBackMismatchUserInfoKey] as? Bool) == true
    }

    static func makeManifestQuickCheckError(results: [String]) -> NSError {
        NSError(
            domain: "MonthManifestStore",
            code: -37,
            userInfo: [
                NSLocalizedDescriptionKey: String.localizedStringWithFormat(
                    String(localized: "backup.manifest.error.quickCheckBeforeUploadFailed"),
                    results.joined(separator: "; ")
                )
            ]
        )
    }

    static func makeReadBackDownloadError(
        manifestPath: String,
        underlying: Error
    ) -> NSError {
        makeReadBackVerificationError(
            description: String.localizedStringWithFormat(
                String(localized: "backup.manifest.error.readBackDownloadFailed"),
                manifestPath,
                underlying.localizedDescription
            ),
            underlying: underlying
        )
    }

    static func makeReadBackMismatchError(
        manifestPath: String,
        expectedByteCount: Int,
        actualByteCount: Int
    ) -> NSError {
        makeReadBackVerificationError(
            description: String.localizedStringWithFormat(
                String(localized: "backup.manifest.error.readBackMismatch"),
                manifestPath,
                expectedByteCount,
                actualByteCount
            ),
            mismatch: true
        )
    }

    static func makeReadBackVerificationError(manifestPath: String) -> NSError {
        makeReadBackVerificationError(
            description: String.localizedStringWithFormat(
                String(localized: "backup.manifest.error.readBackVerificationFailed"),
                manifestPath
            )
        )
    }

    private static func makeReadBackVerificationError(
        description: String,
        underlying: Error? = nil,
        mismatch: Bool = false
    ) -> NSError {
        var userInfo: [String: Any] = [NSLocalizedDescriptionKey: description]
        if let underlying {
            userInfo[NSUnderlyingErrorKey] = underlying
        }
        if mismatch {
            userInfo[readBackMismatchUserInfoKey] = true
        }
        return NSError(domain: "MonthManifestStore", code: -36, userInfo: userInfo)
    }

    private static func removeScratchFile(at url: URL) {
        try? FileManager.default.removeItem(at: url)
    }

    // Scratch sibling for the manifest upload/backup dance. Lite names are final-derived
    // ("<YYYY-MM>.sqlite.<uuid>.tmp"/".bak") so repair-first cleanup can recover the intended canonical
    // month; V1 keeps its opaque "manifest_<uuid>" name. Neither is dot-prefixed nor ends in `.sqlite`,
    // which some NAS AV/extension filters reject with STATUS_OBJECT_NAME_NOT_FOUND.
    private func scratchManifestPath(suffix: String) -> String {
        let scratchSuffix: RepoLayoutLite.ScratchSuffix = suffix == "bak" ? .backup : .temp
        switch layout {
        case .v1:
            return RepoLayoutLite.v1OpaqueMonthScratchPath(
                directory: manifestDirectoryAbsolutePath,
                suffix: scratchSuffix
            )
        case .lite:
            return RepoLayoutLite.liteMonthScratchPath(
                basePath: basePath,
                month: LibraryMonthKey(year: year, month: month),
                suffix: scratchSuffix
            )
        }
    }

    /// Returns the backup path it used and whether a prior canonical was actually backed up. When an existing
    /// canonical was overwritten, `backupPath` now holds the prior manifest so `flushToRemote` can revert to it
    /// if the post-replace read-back fails; `backedUpPriorFinal` lets the read-back failure path tell a fresh
    /// publish (safe to delete on a proven byte mismatch) from an existing-canonical overwrite (must revert).
    private func moveReplacingExistingManifest(
        tempRemotePath: String,
        finalPath: String,
        ignoreCancellation: Bool
    ) async throws -> (backupPath: String, backedUpPriorFinal: Bool, oneDriveOutcome: OneDriveManifestPublishOutcome?) {
        let backupPath = scratchManifestPath(suffix: "bak")
        if let oneDriveClient = client as? OneDriveManifestItemIDClient {
            let outcome = try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                try await oneDriveClient.publishUploadedManifest(
                    tempPath: tempRemotePath,
                    finalPath: finalPath,
                    backupPath: backupPath,
                    ignoreCancellation: ignoreCancellation,
                    assertOwnership: {
                        try await self.assertLiteWriteOwnership(ignoreCancellation: ignoreCancellation)
                    }
                )
            }
            return (backupPath, outcome.backupFile != nil, outcome)
        }
        let backedUpPriorFinal = try await RemoteMoveReplace.moveReplacing(
            client: client,
            tempPath: tempRemotePath,
            finalPath: finalPath,
            backupPath: backupPath,
            ignoreCancellation: ignoreCancellation,
            assertOwnership: { try await self.assertLiteWriteOwnership(ignoreCancellation: ignoreCancellation) },
            // Read-back validation runs in flushToRemote after this returns, so an existing canonical month
            // manifest must be backed up before overwrite (even on overwrite-permitting backends) so a failed
            // read-back can recover the prior good copy.
            backupExistingFinal: true,
            onRenameFailure: { [stepLogger, month = monthRelativePath] error in
                stepLogger?(String.localizedStringWithFormat(
                    String(localized: "backup.manifest.diagnostic.renameManifestFailed"),
                    month,
                    error.localizedDescription
                ))
            }
        )
        return (backupPath, backedUpPriorFinal, nil)
    }

    private enum PriorCanonicalRestore: Equatable {
        case noBackup      // fresh month: no prior canonical was backed up before the overwrite
        case restored      // the prior canonical was reverted onto the final path
        case unresolved    // a backup may exist but the revert (or its probe) could not complete
    }

    // Reverts the canonical to the prior manifest we backed up before this flush's overwrite, after a
    // read-back mismatch proved the replacement is not durable. A valid-but-byte-mismatched replacement must
    // not be left canonical, or cleanup could later reclaim the backup as redundant scratch behind it.
    // Ownership-gated + cancellation-shielded; reports `.noBackup` when no backup was made (fresh month). If
    // the revert can't complete, the backup survives for OrphanCleanupLite's repair-first restore.
    @discardableResult
    private func restorePriorCanonicalFromBackup(
        backupPath: String,
        finalPath: String,
        ignoreCancellation: Bool
    ) async -> PriorCanonicalRestore {
        let result: PriorCanonicalRestore
        do {
            guard try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation, {
                try await self.client.exists(path: backupPath)
            }) else {
                return .noBackup
            }
            // Clear the proven-bad replacement at the final path before restoring, so the `.bak`->final rename can
            // land on no-overwrite (SFTP/SMB) backends where a move onto an occupied destination fails. Re-prove
            // ownership before each delete attempt (a lease lost there must not remove a successor's canonical) and
            // bounded-retry a transient delete fault rather than swallow it — a swallowed fault leaves the bad final
            // occupied, the no-overwrite rename then fails, and cleanup keeps the SQLite-valid byte-wrong canonical.
            // Mirrors VersionManifestWriter.removeProvenBadCanonical. notFound counts as cleared; a persistent fault
            // falls through to the move (which still replaces the bytes on overwrite backends, and surfaces
            // `.unresolved` if a no-overwrite final stays occupied).
            for attempt in 0 ..< 3 {
                try await assertLiteDestructiveOwnership(ignoreCancellation: ignoreCancellation)
                do {
                    try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                        try await self.client.delete(path: finalPath)
                    }
                    break
                } catch {
                    if RemoteFaultLite.classify(error) == .notFound { break }
                    if attempt == 2 { break }
                }
            }
            try await assertLiteWriteOwnership(ignoreCancellation: ignoreCancellation)
            try await Self.shieldedRemoteOperation(ignoreCancellation: ignoreCancellation) {
                try await self.client.move(from: backupPath, to: finalPath)
            }
            result = .restored
        } catch {
            // Best-effort: a lost lease / fault leaves the backup in place for OrphanCleanupLite to restore.
            result = .unresolved
        }
        if layout == .lite {
            await liteMonthsListing?.invalidate(basePath: basePath)
        }
        return result
    }

    // Cancellation-shielded, bounded-retry removal of a fresh Lite canonical whose published bytes were
    // proven byte-wrong by read-back, with no prior canonical to revert to. Re-proves ownership before each
    // destructive attempt so a lost lease leaves the canonical for a successor instead of deleting it. The
    // month's truth is re-derivable from the local index, so a clean re-mint next run is harmless.
    private func removeProvenBadFreshCanonical(finalPath: String, ignoreCancellation: Bool) async {
        await Task {
            for attempt in 0 ..< 3 {
                do {
                    try await self.assertLiteDestructiveOwnership(ignoreCancellation: ignoreCancellation)
                } catch {
                    return
                }
                do {
                    try await self.client.delete(path: finalPath)
                    await self.liteMonthsListing?.invalidate(basePath: self.basePath)
                    return
                } catch {
                    if RemoteFaultLite.classify(error) == .notFound {
                        await self.liteMonthsListing?.invalidate(basePath: self.basePath)
                        return
                    }
                    if attempt == 2 { return }
                }
            }
        }.value
    }

    private static func shieldedRemoteOperation<T: Sendable>(
        ignoreCancellation: Bool,
        _ operation: @escaping @Sendable () async throws -> T
    ) async throws -> T {
        if ignoreCancellation {
            return try await Task { try await operation() }.value
        }
        return try await operation()
    }

}

extension MonthManifestStore {
    /// Catches four failure modes: phantom (no links), broken link (resource gone),
    /// fingerprint-vs-link-set divergence, and metadata-only (only `adjustmentData`
    /// remaining). Latter two are invisible to a pure phantom/missing-resource check.
    static func isAssetIncomplete(
        links: [RemoteAssetResourceLink],
        isResourceAvailable: (Data) -> Bool,
        assetFingerprint: Data
    ) -> Bool {
        let allResourcesAvailable = !links.contains {
            !isResourceAvailable($0.resourceHash)
        }
        let fingerprintMatches = allResourcesAvailable && BackupAssetResourcePlanner.assetFingerprint(
            resourceRoleSlotHashes: links.lazy.map {
                (role: $0.role, slot: $0.slot, contentHash: $0.resourceHash)
            }
        ) == assetFingerprint
        return isAssetIncomplete(
            hasLinks: !links.isEmpty,
            allResourcesAvailable: allResourcesAvailable,
            fingerprintMatches: fingerprintMatches,
            hasNonMetadata: links.contains { !ResourceRole.isMetadataOnly($0.role) }
        )
    }

    static func isAssetIncomplete(
        hasLinks: Bool,
        allResourcesAvailable: Bool,
        fingerprintMatches: Bool,
        hasNonMetadata: Bool
    ) -> Bool {
        !hasLinks || !allResourcesAvailable || !fingerprintMatches || !hasNonMetadata
    }

    // "Backed up" as the browser and Home mean it: the remote record has at least one resolvable resource that is
    // displayable photo/video media. A partial record that still resolves a photo/video counts; a config-only,
    // phantom, or audio-only record does not (nothing to display / restore as a real asset). Orthogonal to
    // isAssetIncomplete (which gates the download-consent prompt — importing an incomplete record still yields a
    // differently-fingerprinted asset).
    static func hasBackedUpMedia(
        links: [RemoteAssetResourceLink],
        isResourceAvailable: (Data) -> Bool
    ) -> Bool {
        links.contains { isResourceAvailable($0.resourceHash) && ResourceRole.isDisplayableMedia($0.role) }
    }
}
