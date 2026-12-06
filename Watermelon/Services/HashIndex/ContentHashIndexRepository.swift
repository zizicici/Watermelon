import Foundation
import GRDB

struct AssetResourceRoleSlot: Hashable, Sendable {
    let role: Int
    let slot: Int
}

struct LocalAssetHashCache: Sendable {
    let assetFingerprint: Data
    let resourceCount: Int
    let totalFileSizeBytes: Int64
    let updatedAt: Date
    var hashesByRoleSlot: [AssetResourceRoleSlot: Data]
    var sizesByRoleSlot: [AssetResourceRoleSlot: Int64] = [:]
}

struct IndexedAssetRow: Sendable {
    let assetLocalIdentifier: String
    let assetFingerprint: Data
    let totalFileSizeBytes: Int64
    let updatedAt: Date
}

struct LocalAssetFingerprintRecord: Sendable, Equatable {
    let fingerprint: Data
    let updatedAt: Date
}

struct LocalAssetFingerprintCandidate: Sendable {
    let identifier: String
    let record: LocalAssetFingerprintRecord
    fileprivate let databaseUpdatedAt: DatabaseValue
}

struct AssetSizeSnapshot: Sendable {
    let totalFileSizeBytes: Int64
    let modificationDateMs: Int64
}

struct AssetSizeUpdate: Sendable {
    let assetLocalIdentifier: String
    let totalFileSizeBytes: Int64
    let modificationDateMs: Int64
}

struct LocalAssetResourceHashRecord: Sendable, Codable {
    let role: Int
    let slot: Int
    let contentHash: Data
    let fileSize: Int64
}

struct LocalHashIndexStats: Sendable {
    let assetCount: Int
    let resourceCount: Int
    let totalFileSizeBytes: Int64
    let oldestUpdatedAt: Date?
    let newestUpdatedAt: Date?
}

final class ContentHashIndexRepository: @unchecked Sendable {
    // Conservative bound well under SQLITE_MAX_VARIABLE_NUMBER (default 32766 on iOS); large
    // IN lists also balloon SQL parse + prepared-statement bind cost, so staying around 400
    // gives predictable per-chunk latency.
    private static let idChunkSize = 400

    private let databaseManager: DatabaseManager

    var changes: LocalIndexChangePublisher { databaseManager.localIndexChanges }

    init(databaseManager: DatabaseManager) {
        self.databaseManager = databaseManager
    }

    /// Iterate `ids` in chunks of `idChunkSize`, invoking `body` with the chunk array and
    /// the matching "?, ?, ?" placeholder string. No sort — callers key results by asset ID.
    private static func forEachIDChunk<C: Collection>(
        _ ids: C,
        body: (_ chunk: [C.Element], _ placeholders: String) throws -> Void
    ) rethrows where C.Element: DatabaseValueConvertible {
        var buffer: [C.Element] = []
        buffer.reserveCapacity(idChunkSize)
        for id in ids {
            buffer.append(id)
            if buffer.count == idChunkSize {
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

    func upsertAssetHashSnapshot(
        assetLocalIdentifier: String,
        assetFingerprint: Data,
        resources: [LocalAssetResourceHashRecord],
        totalFileSizeBytes: Int64,
        modificationDateMs: Int64?,
        verifiedAt: Date? = nil
    ) throws {
        try databaseManager.write { db in
            try Self.writeLocalAssetRow(
                db,
                assetLocalIdentifier: assetLocalIdentifier,
                assetFingerprint: assetFingerprint,
                resourceCount: resources.count,
                totalFileSizeBytes: totalFileSizeBytes,
                modificationDateMs: modificationDateMs,
                verifiedAt: verifiedAt
            )

            try db.execute(
                sql: "DELETE FROM local_asset_resources WHERE assetLocalIdentifier = ?",
                arguments: [assetLocalIdentifier]
            )

            for resource in resources {
                try db.execute(
                    sql: """
                    INSERT INTO local_asset_resources (
                        assetLocalIdentifier,
                        role,
                        slot,
                        contentHash,
                        fileSize
                    ) VALUES (?, ?, ?, ?, ?)
                    """,
                    arguments: [
                        assetLocalIdentifier,
                        resource.role,
                        resource.slot,
                        resource.contentHash,
                        resource.fileSize
                    ]
                )
            }
        }
    }

    func upsertAssetFingerprint(
        assetLocalIdentifier: String,
        assetFingerprint: Data,
        resourceCount: Int,
        totalFileSizeBytes: Int64,
        modificationDateMs: Int64?
    ) throws {
        try databaseManager.write { db in
            try Self.writeLocalAssetRow(
                db,
                assetLocalIdentifier: assetLocalIdentifier,
                assetFingerprint: assetFingerprint,
                resourceCount: resourceCount,
                totalFileSizeBytes: totalFileSizeBytes,
                modificationDateMs: modificationDateMs
            )
        }
    }

    // COALESCE preserves the existing modificationDateMs when callers can't supply one
    // (writeHashIndex from the remote-restore path passes nil). Size-only scans write
    // mtime via upsertAssetSizes; a subsequent hash write must not null it out.
    private static func writeLocalAssetRow(
        _ db: Database,
        assetLocalIdentifier: String,
        assetFingerprint: Data,
        resourceCount: Int,
        totalFileSizeBytes: Int64,
        modificationDateMs: Int64?,
        verifiedAt: Date? = nil
    ) throws {
        try db.execute(
            sql: """
            INSERT INTO local_assets (
                assetLocalIdentifier,
                assetFingerprint,
                resourceCount,
                totalFileSizeBytes,
                modificationDateMs,
                updatedAt
            ) VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(assetLocalIdentifier) DO UPDATE SET
                assetFingerprint = excluded.assetFingerprint,
                resourceCount = excluded.resourceCount,
                totalFileSizeBytes = excluded.totalFileSizeBytes,
                modificationDateMs = COALESCE(excluded.modificationDateMs, modificationDateMs),
                updatedAt = excluded.updatedAt
            """,
            arguments: [
                assetLocalIdentifier,
                assetFingerprint,
                resourceCount,
                totalFileSizeBytes,
                modificationDateMs,
                verifiedAt ?? Date()
            ]
        )
    }

    func fetchInvalidatedFingerprintAssetIDs() throws -> Set<String> {
        try databaseManager.read { db in
            Set(try String.fetchAll(db, sql: """
                SELECT assetLocalIdentifier FROM local_assets
                WHERE assetFingerprint IS NULL
                  AND assetLocalIdentifier IN (SELECT assetLocalIdentifier FROM local_asset_resources)
                """))
        }
    }

    func fetchAssetFingerprintRecords() throws -> [String: LocalAssetFingerprintRecord] {
        try databaseManager.read { db in
            let rows = try Row.fetchAll(
                db,
                sql: """
                SELECT assetLocalIdentifier, assetFingerprint, updatedAt
                FROM local_assets
                WHERE assetFingerprint IS NOT NULL
                """
            )
            var result: [String: LocalAssetFingerprintRecord] = [:]
            result.reserveCapacity(rows.count)
            for row in rows {
                let assetID: String = row["assetLocalIdentifier"]
                result[assetID] = LocalAssetFingerprintRecord(
                    fingerprint: row["assetFingerprint"],
                    updatedAt: row["updatedAt"]
                )
            }
            return result
        }
    }

    func fetchAssetFingerprintRecords(assetIDs: Set<String>) throws -> [String: LocalAssetFingerprintRecord] {
        guard !assetIDs.isEmpty else { return [:] }

        return try databaseManager.read { db in
            var result: [String: LocalAssetFingerprintRecord] = [:]
            result.reserveCapacity(assetIDs.count)
            try Self.forEachIDChunk(assetIDs) { chunk, placeholders in
                let rows = try Row.fetchAll(
                    db,
                    sql: """
                    SELECT assetLocalIdentifier, assetFingerprint, updatedAt
                    FROM local_assets
                    WHERE assetLocalIdentifier IN (\(placeholders))
                      AND assetFingerprint IS NOT NULL
                    """,
                    arguments: StatementArguments(chunk)
                )
                for row in rows {
                    let assetID: String = row["assetLocalIdentifier"]
                    result[assetID] = LocalAssetFingerprintRecord(
                        fingerprint: row["assetFingerprint"],
                        updatedAt: row["updatedAt"]
                    )
                }
            }
            return result
        }
    }

    // Reverse map fingerprint -> a local asset identifier still present in the library, built in one
    // pass for the remote browser to render thumbnails locally without a remote download. Duplicates
    // (same content, multiple assets) resolve to an arbitrary first match.
    func fetchLocalIdentifiersByFingerprint() throws -> [Data: String] {
        try databaseManager.read { db in
            var result: [Data: String] = [:]
            let cursor = try Row.fetchCursor(
                db,
                sql: """
                SELECT assetLocalIdentifier, assetFingerprint
                FROM local_assets
                WHERE assetFingerprint IS NOT NULL
                """
            )
            while let row = try cursor.next() {
                let fingerprint: Data = row["assetFingerprint"]
                let identifier: String = row["assetLocalIdentifier"]
                if result[fingerprint] == nil {
                    result[fingerprint] = identifier
                }
            }
            return result
        }
    }

    // All rows per fingerprint, newest-updated first — the batch validator's fallback when the reverse
    // map's arbitrary candidate fails the current-bytes check (an older stale row can shadow a current one).
    func fetchAssetIDsByFingerprints(_ fingerprints: Set<Data>) throws -> [Data: [String]] {
        guard !fingerprints.isEmpty else { return [:] }

        return try databaseManager.read { db in
            var result: [Data: [String]] = [:]
            try Self.forEachIDChunk(fingerprints) { chunk, placeholders in
                let rows = try Row.fetchAll(
                    db,
                    sql: """
                    SELECT assetLocalIdentifier, assetFingerprint
                    FROM local_assets
                    WHERE assetFingerprint IN (\(placeholders))
                    ORDER BY updatedAt DESC
                    """,
                    arguments: StatementArguments(chunk)
                )
                for row in rows {
                    let fingerprint: Data = row["assetFingerprint"]
                    let identifier: String = row["assetLocalIdentifier"]
                    result[fingerprint, default: []].append(identifier)
                }
            }
            return result
        }
    }

    func fetchFingerprintCandidates(_ fingerprints: Set<Data>, after cursor: LocalAssetFingerprintCandidate?,
                                    limit: Int) throws -> [LocalAssetFingerprintCandidate] {
        guard !fingerprints.isEmpty, limit > 0 else { return [] }
        return try databaseManager.read { db in
            var result: [LocalAssetFingerprintCandidate] = []
            func appendRows(where predicate: String, arguments: [DatabaseValue]) throws {
                guard result.count < limit else { return }
                let rows = try Row.fetchCursor(
                    db,
                    sql: """
                    SELECT assetLocalIdentifier, assetFingerprint, updatedAt
                    FROM local_assets
                    WHERE \(predicate)
                    ORDER BY assetFingerprint, updatedAt DESC, assetLocalIdentifier
                    LIMIT ?
                    """,
                    arguments: StatementArguments(arguments + [(limit - result.count).databaseValue])
                )
                while let row = try rows.next() {
                    result.append(.init(identifier: row["assetLocalIdentifier"],
                        record: .init(fingerprint: row["assetFingerprint"], updatedAt: row["updatedAt"]),
                        databaseUpdatedAt: row["updatedAt"]))
                }
            }
            var remaining = fingerprints
            if let cursor {
                let fingerprint = cursor.record.fingerprint
                try appendRows(where: "assetFingerprint = ? AND updatedAt = ? AND assetLocalIdentifier > ?",
                    arguments: [fingerprint.databaseValue, cursor.databaseUpdatedAt, cursor.identifier.databaseValue])
                try appendRows(where: "assetFingerprint = ? AND updatedAt < ?",
                    arguments: [fingerprint.databaseValue, cursor.databaseUpdatedAt])
                if result.count == limit { return result }
                remaining = fingerprints.filter { fingerprint.lexicographicallyPrecedes($0) }
            }
            if !remaining.isEmpty {
                let placeholders = Array(repeating: "?", count: remaining.count).joined(separator: ", ")
                try appendRows(where: "assetFingerprint IN (\(placeholders))", arguments: remaining.map(\.databaseValue))
            }
            return result
        }
    }

    func fetchValidIndexedRows(assetIDs: Set<String>) throws -> [String: IndexedAssetRow] {
        guard !assetIDs.isEmpty else { return [:] }

        return try databaseManager.read { db in
            var result: [String: IndexedAssetRow] = [:]
            try Self.forEachIDChunk(assetIDs) { chunk, placeholders in
                let rows = try Row.fetchAll(
                    db,
                    sql: """
                    SELECT assetLocalIdentifier, assetFingerprint, totalFileSizeBytes, updatedAt
                    FROM local_assets
                    WHERE assetLocalIdentifier IN (\(placeholders))
                      AND assetFingerprint IS NOT NULL
                    """,
                    arguments: StatementArguments(chunk)
                )
                for row in rows {
                    let assetID: String = row["assetLocalIdentifier"]
                    result[assetID] = IndexedAssetRow(
                        assetLocalIdentifier: assetID,
                        assetFingerprint: row["assetFingerprint"],
                        totalFileSizeBytes: row["totalFileSizeBytes"],
                        updatedAt: row["updatedAt"]
                    )
                }
            }
            return result
        }
    }

    func fetchAssetHashCaches(assetIDs: Set<String>, includeResourceSizes: Bool = false) throws -> [String: LocalAssetHashCache] {
        guard !assetIDs.isEmpty else { return [:] }

        return try databaseManager.read { db in
            var result: [String: LocalAssetHashCache] = [:]
            try Self.forEachIDChunk(assetIDs) { chunk, placeholders in
                let assetRows = try Row.fetchAll(
                    db,
                    sql: """
                    SELECT assetLocalIdentifier, assetFingerprint, resourceCount, totalFileSizeBytes, updatedAt
                    FROM local_assets
                    WHERE assetLocalIdentifier IN (\(placeholders))
                      AND assetFingerprint IS NOT NULL
                    """,
                    arguments: StatementArguments(chunk)
                )

                for row in assetRows {
                    let assetID: String = row["assetLocalIdentifier"]
                    result[assetID] = LocalAssetHashCache(
                        assetFingerprint: row["assetFingerprint"],
                        resourceCount: Int(row["resourceCount"] as Int64),
                        totalFileSizeBytes: row["totalFileSizeBytes"],
                        updatedAt: row["updatedAt"],
                        hashesByRoleSlot: [:]
                    )
                }

                let resourceRows = try Row.fetchAll(
                    db,
                    sql: """
                    SELECT assetLocalIdentifier, role, slot, contentHash\(includeResourceSizes ? ", fileSize" : "")
                    FROM local_asset_resources
                    WHERE assetLocalIdentifier IN (\(placeholders))
                    """,
                    arguments: StatementArguments(chunk)
                )

                for row in resourceRows {
                    let assetID: String = row["assetLocalIdentifier"]
                    guard var cache = result[assetID] else { continue }
                    let role = Int(row["role"] as Int64)
                    let slot = Int(row["slot"] as Int64)
                    let key = AssetResourceRoleSlot(role: role, slot: slot)
                    cache.hashesByRoleSlot[key] = row["contentHash"]
                    if includeResourceSizes { cache.sizesByRoleSlot[key] = row["fileSize"] }
                    result[assetID] = cache
                }
            }
            return result
        }
    }

    func fetchAssetSizes(assetIDs: Set<String>? = nil) throws -> [String: AssetSizeSnapshot] {
        if let assetIDs, assetIDs.isEmpty { return [:] }
        return try databaseManager.read { db in
            var result: [String: AssetSizeSnapshot] = [:]
            func appendRows(filter: String = "", arguments: StatementArguments = StatementArguments()) throws {
                let rows = try Row.fetchAll(db, sql: """
                SELECT assetLocalIdentifier, totalFileSizeBytes, modificationDateMs
                FROM local_assets
                WHERE totalFileSizeBytes > 0 AND modificationDateMs IS NOT NULL
                \(filter)
                """, arguments: arguments)
                result.reserveCapacity(result.count + rows.count)
                for row in rows {
                    let id: String = row["assetLocalIdentifier"]
                    result[id] = AssetSizeSnapshot(totalFileSizeBytes: row["totalFileSizeBytes"],
                        modificationDateMs: row["modificationDateMs"])
                }
            }
            if let assetIDs {
                try Self.forEachIDChunk(assetIDs) { chunk, placeholders in
                    try appendRows(filter: "AND assetLocalIdentifier IN (\(placeholders))", arguments: StatementArguments(chunk))
                }
            } else {
                try appendRows()
            }
            return result
        }
    }

    func upsertAssetSizes(_ entries: [AssetSizeUpdate]) throws {
        guard !entries.isEmpty else { return }
        try databaseManager.write { db in
            let now = Date()
            // Size-only writes must not revive stale hashes by advancing updatedAt.
            // Keep newer modification dates if another writer has already refreshed the row.
            let statement = try db.makeStatement(sql: """
                INSERT INTO local_assets (
                    assetLocalIdentifier,
                    totalFileSizeBytes,
                    modificationDateMs,
                    updatedAt
                ) VALUES (?, ?, ?, ?)
                ON CONFLICT(assetLocalIdentifier) DO UPDATE SET
                    totalFileSizeBytes = excluded.totalFileSizeBytes,
                    modificationDateMs = excluded.modificationDateMs
                WHERE modificationDateMs IS NULL
                   OR excluded.modificationDateMs >= modificationDateMs
                """)
            for entry in entries {
                try statement.setArguments([
                    entry.assetLocalIdentifier,
                    entry.totalFileSizeBytes,
                    entry.modificationDateMs,
                    now
                ])
                try statement.execute()
            }
        }
    }

    func fetchTotalFileSizeBytes(assetIDs: Set<String>) throws -> Int64 {
        guard !assetIDs.isEmpty else { return 0 }

        return try databaseManager.read { db in
            var totalBytes: Int64 = 0
            try Self.forEachIDChunk(assetIDs) { chunk, placeholders in
                let chunkBytes = try Int64.fetchOne(
                    db,
                    sql: """
                    SELECT COALESCE(SUM(totalFileSizeBytes), 0)
                    FROM local_assets
                    WHERE assetLocalIdentifier IN (\(placeholders))
                    """,
                    arguments: StatementArguments(chunk)
                ) ?? 0
                totalBytes += max(chunkBytes, 0)
            }
            return totalBytes
        }
    }

    func fetchLocalHashIndexStats() throws -> LocalHashIndexStats {
        try databaseManager.read { db in
            let assetCount = try Int.fetchOne(
                db,
                sql: "SELECT COUNT(*) FROM local_assets WHERE assetFingerprint IS NOT NULL"
            ) ?? 0
            let resourceCount = try Int.fetchOne(
                db,
                sql: "SELECT COUNT(*) FROM local_asset_resources"
            ) ?? 0
            let oldest = try Date.fetchOne(
                db,
                sql: "SELECT MIN(updatedAt) FROM local_assets WHERE assetFingerprint IS NOT NULL"
            )
            let newest = try Date.fetchOne(
                db,
                sql: "SELECT MAX(updatedAt) FROM local_assets WHERE assetFingerprint IS NOT NULL"
            )
            let totalFileSizeBytes = try Int64.fetchOne(
                db,
                sql: "SELECT COALESCE(SUM(totalFileSizeBytes), 0) FROM local_assets WHERE assetFingerprint IS NOT NULL"
            ) ?? 0
            return LocalHashIndexStats(
                assetCount: assetCount,
                resourceCount: resourceCount,
                totalFileSizeBytes: totalFileSizeBytes,
                oldestUpdatedAt: oldest,
                newestUpdatedAt: newest
            )
        }
    }

    func clearLocalHashIndex() throws {
        try databaseManager.write { db in
            try db.execute(sql: "DELETE FROM local_asset_resources")
            try db.execute(sql: "DELETE FROM local_assets")
        }
    }

    func fetchIndexedAssetIDs() throws -> [String] {
        try databaseManager.read { db in
            try String.fetchAll(
                db,
                sql: "SELECT assetLocalIdentifier FROM local_assets WHERE assetFingerprint IS NOT NULL"
            )
        }
    }

    func writeHashIndex(
        assetLocalIdentifier: String,
        instances: [RemoteAssetResourceInstance],
        modificationDateMs: Int64? = nil,
        verifiedAt: Date? = nil
    ) throws {
        let records = instances.map { instance in
            LocalAssetResourceHashRecord(
                role: instance.role,
                slot: instance.slot,
                contentHash: instance.resourceHash,
                fileSize: instance.fileSize
            )
        }
        let totalSize = instances.reduce(Int64(0)) { partial, instance in
            partial + instance.fileSize
        }
        try upsertAssetHashSnapshot(
            assetLocalIdentifier: assetLocalIdentifier,
            assetFingerprint: AssetContentFingerprint.fingerprint(resources: instances.map(\.contentIdentityResource)),
            resources: records,
            totalFileSizeBytes: totalSize,
            modificationDateMs: modificationDateMs,
            verifiedAt: verifiedAt
        )
    }

    func deleteIndexEntries(assetIDs: [String]) throws {
        guard !assetIDs.isEmpty else { return }
        try databaseManager.write { db in
            try Self.forEachIDChunk(assetIDs) { chunk, placeholders in
                try db.execute(
                    sql: "DELETE FROM local_asset_resources WHERE assetLocalIdentifier IN (\(placeholders))",
                    arguments: StatementArguments(chunk)
                )
                try db.execute(
                    sql: "DELETE FROM local_assets WHERE assetLocalIdentifier IN (\(placeholders))",
                    arguments: StatementArguments(chunk)
                )
            }
        }
    }
}
