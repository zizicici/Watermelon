import Foundation
import GRDB

final class DatabaseManager: @unchecked Sendable {
    private static let storages = StorageRegistry()
    private let storage: Storage
    #if DEBUG
    var dbQueue: DatabaseQueue { storage.queue }
    #endif
    var localIndexChanges: LocalIndexChangePublisher { storage.localIndexChanges }
    private let externalBookmarkRefreshLock = NSLock()
    private var externalBookmarkRefreshes: [Int64: (previous: Data?, current: Data)] = [:]

    init(databaseURL: URL? = nil) throws {
        let url = (databaseURL ?? Self.defaultDatabaseURL()).standardizedFileURL.resolvingSymlinksInPath()
        storage = try Self.storages.resolve(url)
    }

    private final class Storage: @unchecked Sendable {
        let queue: DatabaseQueue
        let localIndexChanges: LocalIndexChangePublisher

        init(url: URL) throws {
            try prepareDatabaseLocation(at: url)
            var config = Configuration()
            config.journalMode = .wal
            config.busyMode = .timeout(5)
            queue = try DatabaseQueue(path: url.path, configuration: config)
            try migrator.migrate(queue)
            try refreshAssetFingerprintVersion(in: queue)
            localIndexChanges = try queue.write { try LocalIndexChangePublisher(database: $0) }
            enableBackgroundAccessForDatabaseFiles(at: url)
        }
    }

    private final class StorageRegistry: @unchecked Sendable {
        private struct Entry {
            weak var storage: Storage?
        }

        private let lock = NSLock()
        private var entries: [URL: Entry] = [:]

        func resolve(_ url: URL) throws -> Storage {
            try lock.withLock {
                if let existing = entries[url]?.storage { return existing }
                entries = entries.filter { $0.value.storage != nil }
                // Publish only after migration and observer installation have completed.
                let storage = try Storage(url: url)
                entries[url] = Entry(storage: storage)
                return storage
            }
        }
    }

    private static var migrator: DatabaseMigrator {
        var migrator = DatabaseMigrator()
        migrator.registerMigration("v1_initial") { db in
            try db.create(table: ServerProfileRecord.databaseTableName) { table in
                table.autoIncrementedPrimaryKey("id")
                table.column("name", .text).notNull()
                table.column("storageType", .text).notNull().defaults(to: StorageType.smb.rawValue)
                table.column("connectionParams", .blob)
                table.column("sortOrder", .integer).notNull().defaults(to: 0)
                table.column("host", .text).notNull()
                table.column("port", .integer).notNull()
                table.column("shareName", .text).notNull()
                table.column("basePath", .text).notNull()
                table.column("username", .text).notNull()
                table.column("domain", .text)
                table.column("credentialRef", .text).notNull()
                table.column("backgroundBackupEnabled", .integer).notNull().defaults(to: 1)
                table.column("createdAt", .datetime).notNull()
                table.column("updatedAt", .datetime).notNull()
            }
            try db.execute(
                sql: """
                CREATE UNIQUE INDEX idx_server_profiles_unique_smb
                ON \(ServerProfileRecord.databaseTableName)(host, port, shareName, basePath, username, IFNULL(domain, ''))
                WHERE storageType = 'smb'
                """
            )

            try db.create(table: SyncStateRecord.databaseTableName) { table in
                table.column("stateKey", .text).notNull().primaryKey()
                table.column("stateValue", .text).notNull()
                table.column("updatedAt", .datetime).notNull()
            }

            try db.create(table: LocalAssetRecord.databaseTableName) { table in
                table.column("assetLocalIdentifier", .text).notNull()
                table.column("assetFingerprint", .blob)
                table.column("resourceCount", .integer).notNull().defaults(to: 0)
                table.column("totalFileSizeBytes", .integer).notNull().defaults(to: 0)
                table.column("modificationDateNs", .integer)
                table.column("updatedAt", .datetime).notNull()
                table.primaryKey(["assetLocalIdentifier"])
            }
            try db.execute(
                sql: """
                CREATE INDEX idx_local_assets_has_fingerprint
                ON \(LocalAssetRecord.databaseTableName)(assetLocalIdentifier)
                WHERE assetFingerprint IS NOT NULL
                """
            )

            try db.create(table: LocalAssetResourceRecord.databaseTableName) { table in
                table.column("assetLocalIdentifier", .text).notNull()
                table.column("role", .integer).notNull()
                table.column("slot", .integer).notNull()
                table.column("contentHash", .blob).notNull()
                table.column("fileSize", .integer).notNull().defaults(to: 0)
                table.primaryKey(["assetLocalIdentifier", "role", "slot"])
            }
            try db.create(index: "idx_local_asset_resources_hash", on: LocalAssetResourceRecord.databaseTableName, columns: ["contentHash"])
        }

        migrator.registerMigration("v2_ms_timestamps") { db in
            try db.execute(sql: "ALTER TABLE local_assets RENAME COLUMN modificationDateNs TO modificationDateMs")
            try db.execute(
                sql: """
                UPDATE local_assets
                SET modificationDateMs = modificationDateMs / 1000000
                WHERE modificationDateMs IS NOT NULL
                """
            )
        }

        migrator.registerMigration("v3_writer_id") { db in
            try db.alter(table: ServerProfileRecord.databaseTableName) { table in
                table.add(column: "writerID", .text)
            }
        }

        migrator.registerMigration("v4_background_backup_node_options") { db in
            try db.alter(table: ServerProfileRecord.databaseTableName) { table in
                table.add(column: "backgroundBackupMinIntervalMinutes", .integer).defaults(to: 1440)
                table.add(column: "backgroundBackupRequiresWiFi", .boolean).defaults(to: true)
            }
        }

        // Default false so existing nodes are never silently opted into the extra thumbnail uploads.
        migrator.registerMigration("v5_generate_remote_thumbnails") { db in
            try db.alter(table: ServerProfileRecord.databaseTableName) { table in
                table.add(column: "generateRemoteThumbnails", .boolean).notNull().defaults(to: false)
            }
        }

        migrator.registerMigration("v6_upload_worker_count_mode") { db in
            try db.alter(table: ServerProfileRecord.databaseTableName) { table in
                table.add(column: "uploadWorkerCountMode", .integer)
            }
        }

        migrator.registerMigration("v7_background_backup_node_settings") { db in
            try db.alter(table: ServerProfileRecord.databaseTableName) { table in
                table.add(column: "backgroundBackupDataSourceJSON", .blob)
                table.add(column: "backgroundBackupNotifyOnSuccess", .boolean).notNull().defaults(to: true)
                table.add(column: "backgroundBackupNotifyOnFailure", .boolean).notNull().defaults(to: true)
            }
        }

        migrator.registerMigration("v8_local_asset_fingerprint_lookup") { db in
            try db.execute(sql: """
                CREATE INDEX idx_local_assets_fingerprint_lookup
                ON local_assets(assetFingerprint, updatedAt DESC, assetLocalIdentifier)
                WHERE assetFingerprint IS NOT NULL
                """)
        }

        return migrator
    }

    private static func refreshAssetFingerprintVersion(in queue: DatabaseQueue) throws {
        try queue.write { db in
            let key = "local_asset_fingerprint_version"
            let version = String(AssetContentFingerprint.version)
            guard try String.fetchOne(db, sql: "SELECT stateValue FROM sync_state WHERE stateKey = ?", arguments: [key]) != version else { return }
            let assets = try Row.fetchAll(db, sql: """
                SELECT assetLocalIdentifier, resourceCount FROM local_assets
                WHERE assetLocalIdentifier IN (SELECT assetLocalIdentifier FROM local_asset_resources WHERE role = 7)
                """)
            for asset in assets {
                let id: String = asset[0]
                let count: Int = asset[1]
                let rows = try Row.fetchAll(db, sql: """
                    SELECT role, slot, contentHash FROM local_asset_resources WHERE assetLocalIdentifier = ?
                    """, arguments: [id])
                let resources = rows.map { (role: $0[0] as Int, slot: $0[1] as Int, contentHash: $0[2] as Data) }
                let complete = resources.count == count && resources.allSatisfy { $0.contentHash.count == 32 }
                    && resources.contains { !ResourceRole.isMetadataOnly($0.role) }
                let fingerprint = complete ? BackupAssetResourcePlanner.assetFingerprint(resourceRoleSlotHashes: resources) : nil
                // Preserve cache age so Photos edits still invalidate the re-keyed snapshot.
                try db.execute(sql: "UPDATE local_assets SET assetFingerprint = ? WHERE assetLocalIdentifier = ?",
                    arguments: [fingerprint, id])
            }
            try db.execute(sql: """
                INSERT INTO sync_state (stateKey, stateValue, updatedAt) VALUES (?, ?, ?)
                ON CONFLICT(stateKey) DO UPDATE SET stateValue = excluded.stateValue, updatedAt = excluded.updatedAt
                """, arguments: [key, version, Date()])
        }
    }

    func read<T>(_ block: (Database) throws -> T) throws -> T {
        try storage.queue.read(block)
    }

    func write<T>(_ block: (Database) throws -> T) throws -> T {
        try storage.queue.write(block)
    }

    func fetchServerProfiles() throws -> [ServerProfileRecord] {
        try read { db in
            try ServerProfileRecord
                .order(Column("sortOrder").asc, Column("updatedAt").desc)
                .fetchAll(db)
        }
    }

    func fetchServerProfile(id: Int64) throws -> ServerProfileRecord? {
        try read { db in
            try ServerProfileRecord.fetchOne(db, key: id)
        }
    }

    func setBackgroundBackupEnabled(_ enabled: Bool, profileID: Int64) throws {
        try write { db in
            if enabled, let profile = try ServerProfileRecord.fetchOne(db, key: profileID), !profile.supportsRepositoryStorage {
                throw RemoteStorageClientError.unsupportedStorageType(profile.storageType)
            }
            try db.execute(
                sql: """
                UPDATE \(ServerProfileRecord.databaseTableName)
                SET backgroundBackupEnabled = ? WHERE id = ?
                """,
                arguments: [enabled, profileID]
            )
        }
    }

    func setBackgroundBackupMinIntervalMinutes(_ minutes: Int, profileID: Int64) throws {
        try write { db in
            try db.execute(
                sql: """
                UPDATE \(ServerProfileRecord.databaseTableName)
                SET backgroundBackupMinIntervalMinutes = ? WHERE id = ?
                """,
                arguments: [minutes, profileID]
            )
        }
    }

    func setBackgroundBackupRequiresWiFi(_ requiresWiFi: Bool, profileID: Int64) throws {
        try write { db in
            try db.execute(
                sql: """
                UPDATE \(ServerProfileRecord.databaseTableName)
                SET backgroundBackupRequiresWiFi = ? WHERE id = ?
                """,
                arguments: [requiresWiFi, profileID]
            )
        }
    }

    func setBackgroundBackupNotificationEnabled(_ enabled: Bool, onSuccess: Bool, profileID: Int64) throws {
        let column = onSuccess ? "backgroundBackupNotifyOnSuccess" : "backgroundBackupNotifyOnFailure"
        try write { db in
            try db.execute(
                sql: "UPDATE \(ServerProfileRecord.databaseTableName) SET \(column) = ? WHERE id = ?",
                arguments: [enabled, profileID]
            )
        }
    }

    func setNodeBackupDataSourceJSON(_ data: Data?, profileID: Int64) throws {
        try write { db in
            guard let profile = try ServerProfileRecord.fetchOne(db, key: profileID) else {
                throw RemoteStorageClientError.invalidConfiguration
            }
            guard profile.backgroundBackupDataSourceJSON != data else { return }
            try db.execute(
                sql: """
                UPDATE \(ServerProfileRecord.databaseTableName)
                SET backgroundBackupDataSourceJSON = ? WHERE id = ?
                """,
                arguments: [data, profileID]
            )
            _ = try SyncStateRecord.deleteOne(db, key: backgroundBackupLastCompletedKey(profileID: profileID))
        }
    }

    func setGenerateRemoteThumbnails(_ enabled: Bool, profileID: Int64) throws {
        try write { db in
            try db.execute(
                sql: """
                UPDATE \(ServerProfileRecord.databaseTableName)
                SET generateRemoteThumbnails = ? WHERE id = ?
                """,
                arguments: [enabled, profileID]
            )
        }
    }

    func setUploadWorkerCountMode(_ mode: Int?, profileID: Int64) throws {
        if let mode, !ServerProfileRecord.isValidUploadWorkerCountMode(mode) {
            throw RemoteStorageClientError.invalidConfiguration
        }
        try write { db in
            try db.execute(
                sql: """
                UPDATE \(ServerProfileRecord.databaseTableName)
                SET uploadWorkerCountMode = ? WHERE id = ?
                """,
                arguments: [mode, profileID]
            )
        }
    }

    func setServerProfileName(_ name: String, profileID: Int64) throws {
        try write { db in
            try db.execute(
                sql: """
                UPDATE \(ServerProfileRecord.databaseTableName)
                SET name = ?, updatedAt = ? WHERE id = ?
                """,
                arguments: [name, Date(), profileID]
            )
        }
    }

    private static var backgroundBackupProfiles: QueryInterfaceRequest<ServerProfileRecord> {
        ServerProfileRecord
            .filter(StorageType.repositoryStorageTypes.map(\.rawValue).contains(Column("storageType")))
            .filter(Column("storageType") != StorageType.externalVolume.rawValue)
    }

    func fetchBackgroundBackupEligibleProfiles() throws -> [ServerProfileRecord] {
        try read { db in try Self.backgroundBackupProfiles.fetchAll(db) }
    }

    func fetchBackgroundBackupEnabledProfiles() throws -> [ServerProfileRecord] {
        try read { db in
            try Self.backgroundBackupProfiles
                .filter(Column("backgroundBackupEnabled") == true)
                .fetchAll(db)
        }
    }

    func findServerProfile(
        host: String,
        port: Int,
        shareName: String,
        basePath: String,
        username: String,
        domain: String?,
        storageType: String = StorageType.smb.rawValue
    ) throws -> ServerProfileRecord? {
        try read { db in
            var request = ServerProfileRecord
                .filter(Column("storageType") == storageType)
                .filter(Column("username") == username)
            if storageType != StorageType.smb.rawValue {
                request = request.filter(Column("port") == port)
            }
            let candidates = try request.fetchAll(db)
            guard storageType == StorageType.smb.rawValue else {
                return candidates.first {
                    RemoteHostIdentity.canonical($0.host) == RemoteHostIdentity.canonical(host) &&
                        $0.shareName == shareName &&
                        RemotePathBuilder.normalizePath($0.basePath) == RemotePathBuilder.normalizePath(basePath) &&
                        ($0.domain ?? "") == (domain ?? "")
                }
            }
            guard let expected = RemoteDestinationIdentity.smb(
                host: host,
                port: port,
                shareName: shareName,
                basePath: basePath,
                username: username,
                domain: domain
            ) else { return nil }
            return candidates.first { $0.remoteDestinationIdentity == expected }
        }
    }

    func refreshExternalVolumeConnectionParams(
        profileID: Int64,
        expectedConnectionParams: Data?,
        refreshedConnectionParams: Data
    ) throws -> Bool {
        let refreshed = try write { db in
            guard let liveProfile = try ServerProfileRecord.fetchOne(db, key: profileID),
                  liveProfile.resolvedStorageType == .externalVolume,
                  liveProfile.connectionParams == expectedConnectionParams else { return false }
            try db.execute(
                sql: "UPDATE \(ServerProfileRecord.databaseTableName) SET connectionParams = ? WHERE id = ?",
                arguments: [refreshedConnectionParams, profileID]
            )
            return true
        }
        if refreshed {
            externalBookmarkRefreshLock.withLock {
                externalBookmarkRefreshes[profileID] = (expectedConnectionParams, refreshedConnectionParams)
            }
        }
        return refreshed
    }

    func matchesAcceptedExternalBookmarkRefresh(
        profileID: Int64,
        previousConnectionParams: Data?,
        currentConnectionParams: Data?
    ) -> Bool {
        externalBookmarkRefreshLock.withLock {
            guard let currentConnectionParams,
                  let refresh = externalBookmarkRefreshes[profileID] else { return false }
            return refresh.previous == previousConnectionParams && refresh.current == currentConnectionParams
        }
    }

    func saveServerProfile(_ profile: inout ServerProfileRecord) throws {
        try write { db in
            let now = Date()
            profile.updatedAt = now
            if profile.id == nil {
                profile.createdAt = now
                let maxSortOrder = try Int.fetchOne(
                    db,
                    sql: "SELECT MAX(sortOrder) FROM \(ServerProfileRecord.databaseTableName)"
                ) ?? -1
                if profile.sortOrder <= maxSortOrder {
                    profile.sortOrder = maxSortOrder + 1
                }
            }
            // Writer identity is machine-owned: keep the live value or mint a fresh one; the in-memory value is never trusted.
            if let id = profile.id,
               let liveWriterID = try String.fetchOne(
                   db,
                   sql: "SELECT writerID FROM \(ServerProfileRecord.databaseTableName) WHERE id = ?",
                   arguments: [id]
               ) {
                profile.writerID = liveWriterID
            } else {
                profile.writerID = UUID().uuidString.lowercased()
            }
            try profile.save(db)
        }
    }

    func saveConnectionProfile(_ profile: inout ServerProfileRecord, editingProfileID: Int64?) throws {
        try write { db in
            if editingProfileID == nil, profile.id != nil {
                throw RemoteStorageClientError.invalidConfiguration
            }
            let now = Date()
            if let editingProfileID {
                guard let liveProfile = try ServerProfileRecord.fetchOne(db, key: editingProfileID) else {
                    throw NSError(
                        domain: "DatabaseManager",
                        code: 404,
                        userInfo: [NSLocalizedDescriptionKey: "The storage profile no longer exists"]
                    )
                }

                profile.id = editingProfileID
                profile.name = liveProfile.name
                profile.sortOrder = liveProfile.sortOrder
                profile.backgroundBackupEnabled = liveProfile.backgroundBackupEnabled
                profile.backgroundBackupMinIntervalMinutes = liveProfile.backgroundBackupMinIntervalMinutes
                profile.backgroundBackupRequiresWiFi = liveProfile.backgroundBackupRequiresWiFi
                profile.backgroundBackupDataSourceJSON = liveProfile.backgroundBackupDataSourceJSON
                profile.backgroundBackupNotifyOnSuccess = liveProfile.backgroundBackupNotifyOnSuccess
                profile.backgroundBackupNotifyOnFailure = liveProfile.backgroundBackupNotifyOnFailure
                profile.generateRemoteThumbnails = liveProfile.generateRemoteThumbnails
                profile.uploadWorkerCountMode = liveProfile.uploadWorkerCountMode
                profile.createdAt = liveProfile.createdAt
                profile.writerID = liveProfile.writerID
                profile.updatedAt = now

                let destinationChanged = !liveProfile.hasSameRemoteDestination(as: profile)
                try Self.ensureNoCanonicalDuplicate(
                    profile,
                    excludingProfileID: editingProfileID,
                    db: db
                )
                try profile.save(db)
                if destinationChanged {
                    _ = try SyncStateRecord.deleteOne(db, key: remoteVerifiedAtKey(profileID: editingProfileID))
                    _ = try SyncStateRecord.deleteOne(db, key: backgroundBackupLastCompletedKey(profileID: editingProfileID))
                    _ = try SyncStateRecord.deleteOne(db, key: backgroundBackupLastRanKey(profileID: editingProfileID))
                    if let active = try SyncStateRecord.fetchOne(db, key: "active_server_profile_id"),
                       Int64(active.stateValue) == editingProfileID {
                        _ = try SyncStateRecord.deleteOne(db, key: "active_server_profile_id")
                    }
                }
                return
            }

            profile.updatedAt = now
            profile.createdAt = now
            let maxSortOrder = try Int.fetchOne(
                db,
                sql: "SELECT MAX(sortOrder) FROM \(ServerProfileRecord.databaseTableName)"
            ) ?? -1
            if profile.sortOrder <= maxSortOrder {
                profile.sortOrder = maxSortOrder + 1
            }
            profile.writerID = UUID().uuidString.lowercased()
            try Self.ensureNoCanonicalDuplicate(profile, excludingProfileID: nil, db: db)
            try profile.save(db)
        }
    }

    func validateConnectionProfileSave(
        _ profile: ServerProfileRecord,
        editingProfileID: Int64?
    ) throws {
        try read { db in
            try Self.ensureNoCanonicalDuplicate(
                profile,
                excludingProfileID: editingProfileID,
                db: db
            )
        }
    }

    func updateSFTPHostKeyFingerprint(
        profileID: Int64,
        expected: ServerProfileRecord,
        fingerprint: String
    ) throws -> ServerProfileRecord {
        try write { db in
            guard var live = try ServerProfileRecord.fetchOne(db, key: profileID),
                  live.resolvedStorageType == .sftp,
                  let expectedParams = expected.sftpParams,
                  let liveParams = live.sftpParams,
                  RemoteHostIdentity.canonical(live.host) == RemoteHostIdentity.canonical(expected.host),
                  SFTPEndpoint.effectivePort(live.port) == SFTPEndpoint.effectivePort(expected.port),
                  live.username == expected.username,
                  live.credentialRef == expected.credentialRef,
                  liveParams.authMethod == expectedParams.authMethod,
                  liveParams.hostKeyFingerprintSHA256 == expectedParams.hostKeyFingerprintSHA256,
                  try SFTPPathCanonicalizer.canonicalRawPath(live.basePath)
                    == SFTPPathCanonicalizer.canonicalRawPath(expected.basePath) else {
                throw RemoteStorageClientError.invalidConfiguration
            }
            let previous = live
            live.connectionParams = try ServerProfileRecord.encodedConnectionParams(SFTPConnectionParams(
                authMethod: liveParams.authMethod,
                hostKeyFingerprintSHA256: fingerprint
            ))
            live.updatedAt = Date()
            try live.save(db)
            if !previous.hasSameRemoteDestination(as: live) {
                _ = try SyncStateRecord.deleteOne(db, key: remoteVerifiedAtKey(profileID: profileID))
                _ = try SyncStateRecord.deleteOne(db, key: backgroundBackupLastCompletedKey(profileID: profileID))
                _ = try SyncStateRecord.deleteOne(db, key: backgroundBackupLastRanKey(profileID: profileID))
                if let active = try SyncStateRecord.fetchOne(db, key: "active_server_profile_id"),
                   Int64(active.stateValue) == profileID {
                    _ = try SyncStateRecord.deleteOne(db, key: "active_server_profile_id")
                }
            }
            return live
        }
    }

    func updateIOSDeviceIdentity(profileID: Int64, expected: ServerProfileRecord, verifiedPeerID: String) throws -> ServerProfileRecord {
        guard IOSDeviceConnectionParams.validPeerID(verifiedPeerID), let expectedParams = expected.iosDeviceParams else {
            throw RemoteStorageClientError.invalidConfiguration
        }
        return try write { db in
            guard var live = try ServerProfileRecord.fetchOne(db, key: profileID),
                  let params = live.iosDeviceParams, params == expectedParams,
                  live.credentialRef == expected.credentialRef,
                  params.peerID.map({ $0 == verifiedPeerID }) ?? true else {
                throw RemoteStorageClientError.invalidConfiguration
            }
            if params.peerID == verifiedPeerID { return live }
            live.connectionParams = try ServerProfileRecord.encodedConnectionParams(IOSDeviceConnectionParams(
                method: params.method, locator: params.locator, peerID: verifiedPeerID))
            live.updatedAt = Date()
            try live.save(db)
            return live
        }
    }

    private static func ensureNoCanonicalDuplicate(
        _ profile: ServerProfileRecord,
        excludingProfileID: Int64?,
        db: Database
    ) throws {
        if profile.resolvedStorageType == .iosDevice {
            guard let identity = profile.duplicateIdentity else { throw RemoteStorageClientError.invalidConfiguration }
            let candidates = try ServerProfileRecord.filter(Column("storageType") == StorageType.iosDevice.rawValue).fetchAll(db)
            if candidates.contains(where: { $0.id != excludingProfileID && $0.duplicateIdentity == identity }) {
                throw NSError(domain: "DatabaseManager", code: 409,
                    userInfo: [NSLocalizedDescriptionKey: duplicateProfileMessage(for: .iosDevice)])
            }
            return
        }
        if profile.resolvedStorageType != .externalVolume,
           profile.canonicalConnection == nil {
            throw RemoteStorageClientError.invalidConfiguration
        }
        guard let expected = profile.canonicalConnection?.canonicalComparisonKey else { return }
        let candidates = try ServerProfileRecord
            .filter(Column("storageType") == profile.resolvedStorageType.rawValue)
            .fetchAll(db)
        guard candidates.contains(where: {
            $0.id != excludingProfileID && $0.canonicalConnection?.canonicalComparisonKey == expected
        }) else { return }
        throw NSError(
            domain: "DatabaseManager",
            code: 409,
            userInfo: [NSLocalizedDescriptionKey: duplicateProfileMessage(for: profile.resolvedStorageType)]
        )
    }

    private static func duplicateProfileMessage(for storageType: StorageType) -> String {
        switch storageType {
        case .iosDevice: return String(localized: "peer.saved.duplicate")
        case .smb:
            return String(localized: "auth.smb.save.duplicateConfig")
        case .webdav:
            return String(localized: "auth.webdav.duplicateConfig")
        case .s3:
            return String(localized: "auth.s3.validation.duplicate")
        case .sftp:
            return String(localized: "auth.sftp.validation.duplicate")
        case .onedrive:
            return String(localized: "auth.onedrive.validation.duplicate")
        case .dropbox:
            return String(localized: "auth.dropbox.validation.duplicate")
        case .googleDrive:
            return String(localized: "auth.googleDrive.validation.duplicate")
        case .externalVolume:
            return String(localized: "auth.external.duplicateDir")
        }
    }

    // Lazily persists a canonical writer ID for a saved profile and returns it carrying the live value.
    // Mirrors saveServerProfile's machine-owned identity guard: in one write transaction read the live
    // row; a non-empty live value always wins (the stale in-memory value is never trusted over it); a
    // present row with a NULL/empty writer ID is the genuine upgrade case and mints+persists a lowercased
    // UUID. An unsaved profile (nil id) is returned unchanged. A stale profile whose row is missing
    // (deleted/absent) is never minted an unpersistable identity: it keeps a non-empty in-memory writer ID
    // if it already has one, otherwise stays nil so callers fail closed.
    func profileWithBackfilledWriterID(_ profile: ServerProfileRecord) throws -> ServerProfileRecord {
        guard let id = profile.id else { return profile }
        var result = profile
        try write { db in
            let row = try Row.fetchOne(
                db,
                sql: "SELECT writerID FROM \(ServerProfileRecord.databaseTableName) WHERE id = ?",
                arguments: [id]
            )
            // No live row: a deleted/absent profile. Never mint — minting would update zero rows and hand
            // back an identity anchored nowhere. Leave `result` as the caller passed it (nil stays nil).
            guard let row else { return }
            let liveWriterID: String? = row["writerID"]
            if let liveWriterID, !liveWriterID.isEmpty {
                result.writerID = liveWriterID
            } else {
                let generated = UUID().uuidString.lowercased()
                try db.execute(
                    sql: "UPDATE \(ServerProfileRecord.databaseTableName) SET writerID = ? WHERE id = ?",
                    arguments: [generated, id]
                )
                result.writerID = generated
            }
        }
        return result
    }

    func deleteServerProfile(id: Int64, remainingProfileIDs: [Int64]? = nil, revokeIncomingIOSDevice: Bool = false) throws {
        try write { db in
            if revokeIncomingIOSDevice {
                guard let profile = try ServerProfileRecord.fetchOne(db, key: id), let params = profile.iosDeviceParams else {
                    throw RemoteStorageClientError.invalidConfiguration
                }
                _ = try SyncStateRecord.deleteOne(db, key: Self.incomingAuthorizationKey(params.method, params.locator))
            }
            _ = try ServerProfileRecord.deleteOne(db, key: id)
            if let active = try SyncStateRecord.fetchOne(db, key: "active_server_profile_id"),
               Int64(active.stateValue) == id {
                _ = try SyncStateRecord.deleteOne(db, key: "active_server_profile_id")
            }
            if let remainingProfileIDs {
                for (index, remainingID) in remainingProfileIDs.enumerated() {
                    try db.execute(
                        sql: "UPDATE \(ServerProfileRecord.databaseTableName) SET sortOrder = ? WHERE id = ?",
                        arguments: [index, remainingID]
                    )
                }
            }
        }
    }

    private static func incomingAuthorizationKey(_ method: IOSDeviceConnectionMethod, _ locator: String) -> String {
        "peer.device.incoming.v1." + Data("\(method.rawValue):\(locator)".utf8).base64EncodedString()
    }

    func incomingIOSDeviceAuthorization(method: IOSDeviceConnectionMethod, locator: String) throws -> IOSDeviceIncomingAuthorization? {
        guard let value = try syncStateValue(for: Self.incomingAuthorizationKey(method, locator)) else { return nil }
        return try JSONDecoder().decode(IOSDeviceIncomingAuthorization.self, from: Data(value.utf8))
    }

    func incomingIOSDeviceAuthorizations() throws -> [IOSDeviceIncomingAuthorization] {
        try read { db in
            let values = try String.fetchAll(db, sql: "SELECT stateValue FROM sync_state WHERE stateKey GLOB 'peer.device.incoming.v1.*' ORDER BY updatedAt DESC, stateKey")
            return try values.map { try JSONDecoder().decode(IOSDeviceIncomingAuthorization.self, from: Data($0.utf8)) }
        }
    }

    func revokeIncomingIOSDevice(_ authorization: IOSDeviceIncomingAuthorization) throws {
        let key = Self.incomingAuthorizationKey(authorization.method, authorization.locator)
        try write { db in
            guard let value = try SyncStateRecord.fetchOne(db, key: key)?.stateValue,
                  try JSONDecoder().decode(IOSDeviceIncomingAuthorization.self, from: Data(value.utf8)).peerID == authorization.peerID else { return }
            _ = try SyncStateRecord.deleteOne(db, key: key)
        }
    }

    func authorizeIncomingIOSDevice(_ authorization: IOSDeviceIncomingAuthorization, reusingAuthorization: Bool) throws {
        let params = IOSDeviceConnectionParams(method: authorization.method, locator: authorization.locator, peerID: authorization.peerID)
        try params.validate()
        let key = Self.incomingAuthorizationKey(params.method, params.locator)
        try write { db in
            if let value = try SyncStateRecord.fetchOne(db, key: key)?.stateValue {
                let existing = try JSONDecoder().decode(IOSDeviceIncomingAuthorization.self, from: Data(value.utf8))
                guard existing.peerID == authorization.peerID else { throw RemoteStorageClientError.invalidConfiguration }
                if existing == authorization { return }
            } else if reusingAuthorization {
                throw RemoteStorageClientError.invalidConfiguration
            }
            let value = String(decoding: try JSONEncoder().encode(authorization), as: UTF8.self)
            var record = SyncStateRecord(stateKey: key, stateValue: value, updatedAt: Date())
            try record.save(db)
        }
    }

    func saveServerProfileSortOrder(profileIDs: [Int64]) throws {
        try write { db in
            for (index, id) in profileIDs.enumerated() {
                try db.execute(
                    sql: """
                    UPDATE \(ServerProfileRecord.databaseTableName)
                    SET sortOrder = ?
                    WHERE id = ?
                    """,
                    arguments: [index, id]
                )
            }
        }
    }

    func setSyncState(key: String, value: String) throws {
        var record = SyncStateRecord(stateKey: key, stateValue: value, updatedAt: Date())
        try write { db in
            try record.save(db)
        }
    }

    func syncStateValue(for key: String) throws -> String? {
        try read { db in
            try SyncStateRecord.fetchOne(db, key: key)?.stateValue
        }
    }

    func backgroundBackupLastCompletedAt(profileID: Int64) throws -> Date? {
        guard let value = try syncStateValue(for: backgroundBackupLastCompletedKey(profileID: profileID)),
              let timestamp = TimeInterval(value) else {
            return nil
        }
        return Date(timeIntervalSince1970: timestamp)
    }

    func setBackgroundBackupLastCompletedAt(_ date: Date, profileID: Int64) throws {
        try setSyncState(
            key: backgroundBackupLastCompletedKey(profileID: profileID),
            value: String(date.timeIntervalSince1970)
        )
    }

    func backgroundBackupLastRanAt(profileID: Int64) throws -> Date? {
        guard let value = try syncStateValue(for: backgroundBackupLastRanKey(profileID: profileID)),
              let timestamp = TimeInterval(value) else {
            return nil
        }
        return Date(timeIntervalSince1970: timestamp)
    }

    func setBackgroundBackupLastRanAt(_ date: Date, profileID: Int64) throws {
        try setSyncState(
            key: backgroundBackupLastRanKey(profileID: profileID),
            value: String(date.timeIntervalSince1970)
        )
    }

    // Background run markers describe the destination the profile pointed at when written; a same-id repoint must drop them.
    func clearBackgroundBackupRunMarkers(profileID: Int64) throws {
        try write { db in
            _ = try SyncStateRecord.deleteOne(db, key: backgroundBackupLastCompletedKey(profileID: profileID))
            _ = try SyncStateRecord.deleteOne(db, key: backgroundBackupLastRanKey(profileID: profileID))
        }
    }

    // Diagnostic-only: records that another writer's lock was seen during acquire for this profile.
    func setMultiDeviceObserved(_ date: Date, profileID: Int64) throws {
        try setSyncState(
            key: multiDeviceObservedKey(profileID: profileID),
            value: String(date.timeIntervalSince1970)
        )
    }

    func multiDeviceObservedAt(profileID: Int64) throws -> Date? {
        guard let value = try syncStateValue(for: multiDeviceObservedKey(profileID: profileID)),
              let timestamp = TimeInterval(value) else {
            return nil
        }
        return Date(timeIntervalSince1970: timestamp)
    }

    private func multiDeviceObservedKey(profileID: Int64) -> String {
        "multi_device_observed_at_profile_\(profileID)"
    }

    func remoteVerifiedAt(profileID: Int64) throws -> Date? {
        guard let value = try syncStateValue(for: remoteVerifiedAtKey(profileID: profileID)),
              let timestamp = TimeInterval(value) else {
            return nil
        }
        return Date(timeIntervalSince1970: timestamp)
    }

    func setRemoteVerifiedAt(_ date: Date, profileID: Int64) throws {
        try setSyncState(
            key: remoteVerifiedAtKey(profileID: profileID),
            value: String(date.timeIntervalSince1970)
        )
    }

    func clearRemoteVerifiedAt(profileID: Int64) throws {
        try write { db in
            _ = try SyncStateRecord.deleteOne(db, key: remoteVerifiedAtKey(profileID: profileID))
        }
    }

    private func remoteVerifiedAtKey(profileID: Int64) -> String {
        "remote_verified_at_\(profileID)"
    }

    func setActiveServerProfileID(_ id: Int64?) throws {
        if let id {
            try setSyncState(key: "active_server_profile_id", value: String(id))
        } else {
            try write { db in
                _ = try SyncStateRecord.deleteOne(db, key: "active_server_profile_id")
            }
        }
    }

    func activeServerProfileID() throws -> Int64? {
        guard let value = try syncStateValue(for: "active_server_profile_id"),
              let id = Int64(value) else {
            return nil
        }
        return id
    }

    private func backgroundBackupLastCompletedKey(profileID: Int64) -> String {
        "background_backup_last_completed_at_profile_\(profileID)"
    }

    // Distinct from completed-at: advanced on any executed run (incl. partially-failed ones that still
    // committed months) so foreground refresh isn't gated behind full completion, while cooldown keeps using completed-at.
    private func backgroundBackupLastRanKey(profileID: Int64) -> String {
        "background_backup_last_ran_at_profile_\(profileID)"
    }

    static func defaultDatabaseURL() -> URL {
        let support = FileManager.default.urls(for: .applicationSupportDirectory, in: .userDomainMask)[0]
        return support.appendingPathComponent("Watermelon/database.sqlite")
    }

    private static func prepareDatabaseLocation(at url: URL) throws {
        let directoryURL = url.deletingLastPathComponent()
        try FileManager.default.createDirectory(
            at: directoryURL,
            withIntermediateDirectories: true,
            attributes: [.protectionKey: FileProtectionType.completeUntilFirstUserAuthentication]
        )
        try? FileProtection.enableBackgroundAccess(at: directoryURL)
    }

    private static func enableBackgroundAccessForDatabaseFiles(at url: URL) {
        for suffix in ["", "-wal", "-shm", "-journal"] {
            try? FileProtection.enableBackgroundAccess(at: URL(fileURLWithPath: url.path + suffix))
        }
    }
}
