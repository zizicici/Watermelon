import XCTest
import GRDB
@testable import Watermelon

private final class LocalPublishFailureGate: @unchecked Sendable {
    private let lock = NSLock()
    private var armed = false

    func shouldFail() -> Bool {
        lock.withLock {
            guard armed else { return false }
            armed = false
            return true
        }
    }

    func arm() {
        lock.withLock { armed = true }
    }
}

private final class LocalDurabilityTrace: @unchecked Sendable {
    enum Event: Equatable {
        case publish(String)
        case sync(String)
    }

    private let lock = NSLock()
    private var storage: [Event] = []

    func append(_ event: Event) {
        lock.withLock { storage.append(event) }
    }

    func reset() {
        lock.withLock { storage.removeAll() }
    }

    var events: [Event] {
        lock.withLock { storage }
    }
}

private final class OneDriveReadBackOwnershipProbe: @unchecked Sendable {
    private let lock = NSLock()
    private var assertionCount = 0
    private var recordedDownloadCount: Int?

    func assertOwnership() {
        lock.withLock { assertionCount += 1 }
    }

    func recordKnownFileDownload() {
        lock.withLock { recordedDownloadCount = assertionCount }
    }

    var countAtKnownFileDownload: Int? {
        lock.withLock { recordedDownloadCount }
    }
}

private actor OneDriveManifestReadBackProbeClient: RemoteStorageClientProtocol, OneDriveManifestItemIDClient {
    private let probe: OneDriveReadBackOwnershipProbe
    private var manifestData = Data()

    init(probe: OneDriveReadBackOwnershipProbe) {
        self.probe = probe
    }

    func connect() async throws {}
    func disconnect() async {}
    func storageCapacity() async throws -> RemoteStorageCapacity? { nil }
    func list(path _: String) async throws -> [RemoteStorageEntry] { [] }
    func metadata(path _: String) async throws -> RemoteStorageEntry? { nil }
    func setModificationDate(_: Date, forPath _: String) async throws {}
    func exists(path _: String) async throws -> Bool { false }
    func delete(path _: String) async throws {}
    func createDirectory(path _: String) async throws {}
    func move(from _: String, to _: String) async throws {}
    func copy(from _: String, to _: String) async throws {}

    func upload(
        localURL: URL,
        remotePath _: String,
        respectTaskCancellation _: Bool,
        onProgress _: ((Double) -> Void)?
    ) async throws {
        manifestData = try Data(contentsOf: localURL)
    }

    func download(remotePath _: String, localURL _: URL) async throws {
        throw RemoteStorageClientError.unavailable
    }

    func publishUploadedManifest(
        tempPath _: String,
        finalPath _: String,
        backupPath _: String,
        ignoreCancellation _: Bool,
        assertOwnership: nonisolated(nonsending) @escaping @Sendable () async throws -> Void
    ) async throws -> OneDriveManifestPublishOutcome {
        try await assertOwnership()
        return OneDriveManifestPublishOutcome(
            finalFile: OneDriveKnownFile(itemID: "manifest-item-id"),
            backupFile: nil
        )
    }

    func downloadKnownFileForReadBackVerification(_ file: OneDriveKnownFile, localURL: URL) async throws {
        XCTAssertEqual(file.itemID, "manifest-item-id")
        probe.recordKnownFileDownload()
        try manifestData.write(to: localURL)
    }

    func deleteKnownPresentFile(_: OneDriveKnownFile) async throws {}
    func deleteKnownPresentFile(path _: String) async throws {}
}

// Integration coverage for the extracted finalizeMonth seam — the report's top-priority "final flush" path —
// driven with real methods + a fake remote (no photo library). Covers: a transient flush fault → reconnect →
// commit (no orphans); a sustained outage → exhaustion (month left uncommitted, sentinel-fatal so the worker
// settles a resumable pause); and a preset month fatal → skip the flush entirely.
final class MonthFlushRecoveryTests: XCTestCase {
    private let basePath = "/photos"
    private let year = 2024
    private let month = 3
    private var dbDir: URL!
    private var databaseManager: DatabaseManager!

    override func setUpWithError() throws {
        dbDir = FileManager.default.temporaryDirectory.appendingPathComponent("WM-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: dbDir, withIntermediateDirectories: true)
        databaseManager = try DatabaseManager(databaseURL: dbDir.appendingPathComponent("t.sqlite"))
    }

    override func tearDownWithError() throws {
        databaseManager = nil
        if let dbDir { try? FileManager.default.removeItem(at: dbDir) }
    }

    private func makeExecutor(remoteIndex: RemoteIndexSyncService = RemoteIndexSyncService()) -> BackupParallelExecutor {
        let hashRepo = ContentHashIndexRepository(databaseManager: databaseManager)
        let assetProcessor = AssetProcessor(
            photoLibraryService: PhotoLibraryService(),
            hashIndexRepository: hashRepo
        )
        return BackupParallelExecutor(
            hashIndexRepository: hashRepo,
            assetProcessor: assetProcessor,
            remoteSnapshotCache: remoteIndex.snapshotCache
        )
    }

    private func makeStore(
        client: RemoteStorageClientProtocol,
        ownership: RepoOwnershipGates = .uniform({}),
        snapshotObserver: MonthManifestStore.SnapshotObserver? = nil
    ) throws -> MonthManifestStore {
        let localURL = MonthManifestStore.makeLocalManifestURL(year: year, month: month)
        try? FileManager.default.removeItem(at: localURL)
        let queue = try DatabaseQueue(path: localURL.path)
        try MonthManifestStore.migrate(queue)
        return MonthManifestStore(
            client: client, basePath: basePath, year: year, month: month,
            localManifestURL: localURL, dbQueue: queue, remoteFilesByName: [:], dirty: false,
            layout: .lite, liteWriteOwnership: ownership, snapshotObserver: snapshotObserver
        )
    }

    private func makeWriteMode() -> RepoWriteMode {
        let lock = WriteLockService(basePath: basePath, writerID: UUID().uuidString.lowercased(), client: InMemoryRemoteStorageClient())!
        return RepoWriteMode.lite(RepoLeaseSession(lock: lock), nil)
    }

    private func profile() -> ServerProfileRecord {
        ServerProfileRecord(
            id: nil, name: "p", storageType: StorageType.s3.rawValue, connectionParams: nil, sortOrder: 0,
            host: "h", port: 0, shareName: "s", basePath: basePath, username: "u", domain: nil,
            credentialRef: "r", backgroundBackupEnabled: false, createdAt: Date(), updatedAt: Date(), writerID: nil
        )
    }

    private var networkLost: Error { NSError(domain: NSURLErrorDomain, code: NSURLErrorNetworkConnectionLost) }

    private func finalize(
        store: MonthManifestStore,
        pool: StorageClientPool,
        state: BackupParallelExecutor.MonthFinalizeState,
        recoveryWindow: TimeInterval,
        eventStream: BackupEventStream = BackupEventStream(),
        remoteIndex: RemoteIndexSyncService = RemoteIndexSyncService(),
        deferredAssetIDs: Set<String> = []
    ) async -> BackupParallelExecutor.MonthFinalizeDisposition {
        await makeExecutor(remoteIndex: remoteIndex).finalizeMonth(
            monthStore: store,
            monthKey: LibraryMonthKey(year: year, month: month),
            monthDirtyAssetIDs: ["asset-a"],
            monthProgressCounts: BackupMonthProgressCounts(),
            monthDeferredAssetIDs: deferredAssetIDs,
            incrementalFlushInterval: nil,
            recoveryWindow: recoveryWindow,
            writeMode: makeWriteMode(),
            clientPool: pool,
            monthQueue: MonthWorkQueue(months: []),
            profile: profile(),
            eventStream: eventStream,
            aggregator: ParallelBackupProgressAggregator(total: 1),
            onMonthUploaded: nil,
            workerID: 0,
            state: state
        )
    }

    // Drains the (finished) event stream and returns the un-mark event's payload, if any.
    private func resumeUnmark(in eventStream: BackupEventStream) async -> (ids: Set<String>, failedCount: Int)? {
        eventStream.finish()
        for await event in eventStream.stream {
            if case .monthChanged(let change) = event,
               case .uploadFailed(let ids, let count) = change.action {
                return (ids, count)
            }
        }
        return nil
    }

    private func state(client: RemoteStorageClientProtocol, monthFatalError: Error? = nil) -> BackupParallelExecutor.MonthFinalizeState {
        BackupParallelExecutor.MonthFinalizeState(
            client: client, clientReusable: true, recoveryDeadline: nil, run: WorkerRunState(), monthFatalError: monthFatalError
        )
    }

    func testTransientFlushFaultRecoversAndCommits() async throws {
        let broken = InMemoryRemoteStorageClient()
        await broken.enqueueUploadError(networkLost)   // first manifest upload trips
        let store = try makeStore(client: broken)
        try store.upsertResource(TestFixtures.remoteResource(year: year, month: month, contentHash: Data([0xAB]), fileName: "a.jpg"))
        XCTAssertTrue(store.dirty)

        let healthy = InMemoryRemoteStorageClient()
        let pool = StorageClientPool(maxConnections: 1) { healthy }
        let s = state(client: broken)

        let disposition = await finalize(store: store, pool: pool, state: s, recoveryWindow: 10)

        guard case .proceed = disposition else { return XCTFail("expected .proceed, got \(disposition)") }
        XCTAssertNil(s.monthFatalError, "a recovered flush is not fatal")
        XCTAssertTrue(s.clientReusable)
        XCTAssertFalse(store.dirty, "the month manifest must commit after recovery — no orphans")
    }

    func testDeferredAssetsAdvanceAfterDurableMonthFinalize() async throws {
        let client = InMemoryRemoteStorageClient()
        let store = try makeStore(client: client)
        try store.upsertResource(TestFixtures.remoteResource(
            year: year,
            month: month,
            contentHash: Data([0xAD]),
            fileName: "local.jpg"
        ))
        let pool = StorageClientPool(maxConnections: 1) { client }
        let finalizeState = state(client: client)
        let eventStream = BackupEventStream()

        let disposition = await finalize(
            store: store,
            pool: pool,
            state: finalizeState,
            recoveryWindow: 10,
            eventStream: eventStream,
            deferredAssetIDs: ["icloud-a"]
        )

        guard case .proceed = disposition else {
            return XCTFail("a durable local pass should proceed to the iCloud pass")
        }
        XCTAssertTrue(finalizeState.monthDurablyFinalized)
        eventStream.finish()
        var sawLocalUploadCompleted = false
        var sawCompleted = false
        for await event in eventStream.stream {
            guard case .monthChanged(let change) = event else { continue }
            switch change.action {
            case .localUploadCompleted:
                sawLocalUploadCompleted = true
            case .completed:
                sawCompleted = true
            default:
                break
            }
        }
        XCTAssertTrue(sawLocalUploadCompleted)
        XCTAssertFalse(sawCompleted)
    }

    func testICloudPassCanonicalReloadPreservesLocalPassManifestRows() async throws {
        let client = InMemoryRemoteStorageClient()
        let monthDirectory = RemotePathBuilder.absolutePath(
            basePath: basePath,
            remoteRelativePath: String(format: "%04d/%02d", year, month)
        )
        await client.seedDirectory(monthDirectory)

        func bundle(
            hashByte: UInt8,
            fingerprintByte: UInt8,
            fileName: String
        ) -> (
            resource: RemoteManifestResource,
            asset: RemoteManifestAsset,
            link: RemoteAssetResourceLink
        ) {
            let hash = Data([hashByte])
            let fingerprint = Data([fingerprintByte])
            return (
                TestFixtures.remoteResource(
                    year: year,
                    month: month,
                    contentHash: hash,
                    fileName: fileName
                ),
                TestFixtures.remoteAsset(
                    year: year,
                    month: month,
                    fingerprint: fingerprint
                ),
                TestFixtures.remoteLink(
                    year: year,
                    month: month,
                    assetFingerprint: fingerprint,
                    resourceHash: hash
                )
            )
        }

        func seedRemoteFile(_ resource: RemoteManifestResource) async {
            let path = RemotePathBuilder.absolutePath(
                basePath: basePath,
                remoteRelativePath: resource.remoteRelativePath
            )
            await client.seedFile(path: path, data: resource.contentHash)
        }

        let initial = bundle(hashByte: 0x11, fingerprintByte: 0xA1, fileName: "initial.jpg")
        let local = bundle(hashByte: 0x22, fingerprintByte: 0xA2, fileName: "local.jpg")
        let iCloud = bundle(hashByte: 0x33, fingerprintByte: 0xA3, fileName: "icloud.jpg")
        await seedRemoteFile(initial.resource)

        let frozenSeed: MonthManifestStore.Seed = try await {
            let store = try makeStore(client: client)
            try store.upsertResource(initial.resource)
            try store.upsertAsset(initial.asset, links: [initial.link])
            _ = try await store.flushToRemote()
            let snapshot = store.unsortedSnapshot()
            return MonthManifestStore.Seed(
                resources: snapshot.resources,
                assets: snapshot.assets,
                assetResourceLinks: snapshot.links,
                resourceListingPolicy: .verifyRemoteDirectory
            )
        }()

        try await {
            let store = try await MonthManifestStore.loadOrCreate(
                client: client,
                basePath: basePath,
                year: year,
                month: month,
                seed: frozenSeed,
                layout: .lite,
                assertOwnership: .uniform({})
            )
            await seedRemoteFile(local.resource)
            try store.upsertResource(local.resource)
            try store.upsertAsset(local.asset, links: [local.link])
            _ = try await store.flushToRemote()
        }()

        try await {
            let store = try await MonthManifestStore.loadOrCreate(
                client: client,
                basePath: basePath,
                year: year,
                month: month,
                seed: nil,
                layout: .lite,
                assertOwnership: .uniform({})
            )
            XCTAssertTrue(store.containsAssetFingerprint(local.asset.assetFingerprint))
            await seedRemoteFile(iCloud.resource)
            try store.upsertResource(iCloud.resource)
            try store.upsertAsset(iCloud.asset, links: [iCloud.link])
            _ = try await store.flushToRemote()
        }()

        let finalStore = try await MonthManifestStore.loadOrCreate(
            client: client,
            basePath: basePath,
            year: year,
            month: month,
            seed: nil,
            layout: .lite,
            assertOwnership: .uniform({})
        )
        let finalSnapshot = finalStore.unsortedSnapshot()
        XCTAssertEqual(
            Set(finalSnapshot.assets.map(\.assetFingerprint)),
            [initial.asset.assetFingerprint, local.asset.assetFingerprint, iCloud.asset.assetFingerprint]
        )
        XCTAssertEqual(
            Set(finalSnapshot.resources.map(\.contentHash)),
            [initial.resource.contentHash, local.resource.contentHash, iCloud.resource.contentHash]
        )
        XCTAssertEqual(
            Set(finalSnapshot.links.map(\.assetFingerprint)),
            [initial.asset.assetFingerprint, local.asset.assetFingerprint, iCloud.asset.assetFingerprint]
        )
    }

    func testReadBackFailureDoesNotAdvanceDeferredAssetsToICloudPass() async throws {
        let client = InMemoryRemoteStorageClient()
        let store = try makeStore(client: client)
        try store.upsertResource(TestFixtures.remoteResource(
            year: year,
            month: month,
            contentHash: Data([0xAC]),
            fileName: "deferred.jpg"
        ))
        await client.enqueueDownloadData(Data([0xDE, 0xAD]))
        await client.enqueueDownloadData(Data([0xBE, 0xEF]))
        let pool = StorageClientPool(maxConnections: 1) { client }
        let finalizeState = state(client: client)
        let eventStream = BackupEventStream()

        let disposition = await finalize(
            store: store,
            pool: pool,
            state: finalizeState,
            recoveryWindow: 10,
            eventStream: eventStream,
            deferredAssetIDs: ["icloud-a"]
        )

        guard case .proceed = disposition else {
            return XCTFail("a read-back failure should remain a nonfatal month failure")
        }
        XCTAssertFalse(finalizeState.monthDurablyFinalized)
        let unmark = await resumeUnmark(in: eventStream)
        XCTAssertEqual(unmark?.ids, ["asset-a", "icloud-a"])
        XCTAssertEqual(unmark?.failedCount, 2)
    }

    func testSustainedOutageExhaustsAndLeavesMonthUncommitted() async throws {
        let broken = InMemoryRemoteStorageClient()
        await broken.enqueueUploadError(networkLost)
        let store = try makeStore(client: broken)
        try store.upsertResource(TestFixtures.remoteResource(year: year, month: month, contentHash: Data([0xCD]), fileName: "b.jpg"))

        // Reconnect never succeeds → recovery exhausts within a tight window.
        let pool = StorageClientPool(maxConnections: 1) { throw RemoteStorageClientError.unavailable }
        let s = state(client: broken)

        let disposition = await finalize(store: store, pool: pool, state: s, recoveryWindow: 0.25)

        guard case .proceed = disposition else { return XCTFail("expected .proceed (worker rethrows the fatal), got \(disposition)") }
        XCTAssertTrue(s.monthFatalError is BackupNetworkRecoveryExhausted, "exhaustion must set the resumable-pause sentinel")
        XCTAssertFalse(s.clientReusable)
        XCTAssertTrue(store.dirty, "an exhausted flush must leave the month uncommitted (no data dropped)")
    }

    // A reconnect that surfaces a cancellation-shaped fault (server RST → NSURLErrorCancelled) while the worker
    // task is NOT cancelled returns .cancelled. On a dirty final flush this must pause cleanly and un-mark the
    // month's uncommitted assets — NOT throw the raw network error (which the reducer would settle .failed,
    // leaving the assets resume-complete so resume skips them → orphans).
    func testCancellationShapedReconnectPausesUncommittedNotFailed() async throws {
        let broken = InMemoryRemoteStorageClient()
        let cache = RemoteLibrarySnapshotCache()
        let owner = RemoteIndexSyncService.remoteProfileKey(profile())
        cache.setProfileKey(owner)
        let store = try makeStore(client: broken, snapshotObserver: cache.snapshotObserver(profileKey: owner))
        let remoteIndex = RemoteIndexSyncService(snapshotCache: cache)
        let committed = TestFixtures.remoteResource(year: year, month: month, contentHash: Data([0x66]), fileName: "committed.jpg")
        try store.upsertResource(committed)
        let fingerprint = BackupAssetResourcePlanner.assetFingerprint(resourceRoleSlotHashes: [
            (role: ResourceTypeCode.photo, slot: 0, contentHash: committed.contentHash)
        ])
        try store.upsertAsset(TestFixtures.remoteAsset(year: year, month: month, fingerprint: fingerprint),
            links: [TestFixtures.remoteLink(year: year, month: month, assetFingerprint: fingerprint,
                resourceHash: committed.contentHash)])
        try await store.flushToRemote()
        await broken.enqueueUploadError(networkLost)
        let dirtyResource = TestFixtures.remoteResource(year: year, month: month, contentHash: Data([0x77]), fileName: "d.jpg")
        try store.upsertResource(dirtyResource)
        XCTAssertTrue(store.dirty)

        // Every reconnect surfaces a cancellation-shaped fault → recoverWorkerConnection returns .cancelled.
        let pool = StorageClientPool(maxConnections: 1) { throw CancellationError() }
        let s = state(client: broken)
        let eventStream = BackupEventStream()

        // 30s window: the .cancelled verdict short-circuits on the first reconnect attempt, so a large window
        // costs only one backoff; a tight one risks a slow-CONNECT box flipping the outcome to .exhausted.
        let disposition = await finalize(
            store: store, pool: pool, state: s, recoveryWindow: 30,
            eventStream: eventStream, remoteIndex: remoteIndex
        )

        guard case .breakMonthLoop = disposition else {
            return XCTFail("a cancellation-shaped reconnect on a dirty flush must pause cleanly, got \(disposition)")
        }
        XCTAssertTrue(s.run.paused, "must pause, not fail")
        XCTAssertNil(s.monthFatalError, "a clean pause is not a fatal — the raw network error must not be thrown")
        XCTAssertFalse(s.clientReusable)
        XCTAssertTrue(store.dirty, "the month stays uncommitted (its assets are un-marked for resume)")
        // The uncommitted assets must be un-marked for resume (count 0 = pause, not a reported failure).
        let unmark = await resumeUnmark(in: eventStream)
        XCTAssertEqual(unmark?.ids, ["asset-a"], "must un-mark the month's uncommitted assets for resume")
        XCTAssertEqual(unmark?.failedCount, 0, "a clean pause un-marks without reporting failures")
        let cachedMonth = remoteIndex.snapshotCache.monthSnapshot(for: LibraryMonthKey(year: year, month: month)).delta
        XCTAssertEqual(cachedMonth?.resources, [committed])
        XCTAssertTrue(remoteIndex.snapshotCache.requiresReconciliation)
    }

    func testPresetMonthFatalSkipsFlush() async throws {
        let client = InMemoryRemoteStorageClient()
        let store = try makeStore(client: client)
        try store.upsertResource(TestFixtures.remoteResource(year: year, month: month, contentHash: Data([0xEF]), fileName: "c.jpg"))
        XCTAssertTrue(store.dirty)

        // A month already doomed by a prior fatal must skip the flush entirely.
        let s = state(client: client, monthFatalError: BackupNetworkRecoveryExhausted(underlying: networkLost))
        let pool = StorageClientPool(maxConnections: 1) { client }

        let disposition = await finalize(store: store, pool: pool, state: s, recoveryWindow: 10)

        guard case .proceed = disposition else { return XCTFail("expected .proceed, got \(disposition)") }
        XCTAssertTrue(store.dirty, "a preset-fatal month must skip the flush")
        let uploaded = await client.uploadedPaths
        XCTAssertTrue(uploaded.isEmpty, "no manifest upload may be attempted for a doomed month")
    }

    func testLocalVolumeSessionAtomicallyReplacesManifest() async throws {
        let root = dbDir.appendingPathComponent("external", isDirectory: true)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        let client = try LocalVolumeClient(connectedRootURL: root)
        let writerID = UUID().uuidString.lowercased()
        let plan = try await LocalVolumeRepoGateway.prepareForegroundWrite(
            client: client,
            basePath: basePath,
            writerID: writerID
        )

        let store = try makeStore(
            client: client,
            ownership: RepoWriteGuard.ownershipGates(plan.session)!
        )
        try await client.createDirectory(path: store.monthAbsolutePath)
        try store.upsertResource(TestFixtures.remoteResource(
            year: year,
            month: month,
            contentHash: Data([0x11]),
            fileName: "first.jpg"
        ))
        let firstFlush = try await store.flushToRemote()
        XCTAssertTrue(firstFlush)

        let canonicalPath = RepoLayoutLite.monthPath(
            basePath: basePath,
            month: LibraryMonthKey(year: year, month: month)
        )
        let directCanonicalURL = await client.directReadURL(forRemotePath: canonicalPath)
        let canonicalURL = try XCTUnwrap(directCanonicalURL)
        XCTAssertEqual(MonthManifestStore.validateMonthManifestFile(at: canonicalURL), .valid)

        try store.upsertResource(TestFixtures.remoteResource(
            year: year,
            month: month,
            contentHash: Data([0x22]),
            fileName: "second.jpg"
        ))
        let secondFlush = try await store.flushToRemote()
        XCTAssertTrue(secondFlush)
        XCTAssertEqual(MonthManifestStore.validateMonthManifestFile(at: canonicalURL), .valid)

        let locksPath = root.appendingPathComponent("photos/.watermelon/locks")
        XCTAssertFalse(FileManager.default.fileExists(atPath: locksPath.path))
        await plan.session.stopAndRelease()
        do {
            try await plan.session.assertDestructiveWriteAllowed(now: Date())
            XCTFail("released local-volume sessions must reject writes")
        } catch {
        }
    }

    func testLocalManifestPublicationSyncsDataDirectoryFirst() async throws {
        let root = dbDir.appendingPathComponent("external-durability", isDirectory: true)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        let trace = LocalDurabilityTrace()
        let client = try LocalVolumeClient(
            connectedRootURL: root,
            stagedUploadPublisher: { source, destination in
                trace.append(.publish(destination.path))
                if FileManager.default.fileExists(atPath: destination.path) {
                    try FileManager.default.removeItem(at: destination)
                }
                try FileManager.default.moveItem(at: source, to: destination)
            },
            directorySynchronizer: { trace.append(.sync($0.path)) }
        )
        let plan = try await LocalVolumeRepoGateway.prepareForegroundWrite(
            client: client,
            basePath: basePath,
            writerID: UUID().uuidString.lowercased()
        )
        trace.reset()

        let resource = TestFixtures.remoteResource(
            year: year,
            month: month,
            contentHash: Data([0x41]),
            fileName: "durable.jpg"
        )
        let source = dbDir.appendingPathComponent("durable.jpg")
        try Data("resource".utf8).write(to: source)
        try await client.upload(
            localURL: source,
            remotePath: RemotePathBuilder.absolutePath(
                basePath: basePath,
                remoteRelativePath: resource.remoteRelativePath
            ),
            respectTaskCancellation: false,
            onProgress: nil
        )
        let store = try makeStore(
            client: client,
            ownership: RepoWriteGuard.ownershipGates(plan.session)!
        )
        try store.upsertResource(resource)
        let flushed = try await store.flushToRemote()
        XCTAssertTrue(flushed)

        let events = trace.events
        let dataDirectory = root.appendingPathComponent("photos/2024/03").path
        let manifest = root.appendingPathComponent("photos/.watermelon/months/2024-03.sqlite").path
        let manifestDirectory = root.appendingPathComponent("photos/.watermelon/months").path
        let dataSync = try XCTUnwrap(events.firstIndex(of: .sync(dataDirectory)))
        let manifestPublish = try XCTUnwrap(events.firstIndex(of: .publish(manifest)))
        let manifestSync = try XCTUnwrap(events.lastIndex(of: .sync(manifestDirectory)))
        XCTAssertLessThan(dataSync, manifestPublish)
        XCTAssertLessThan(manifestPublish, manifestSync)
        await plan.session.stopAndRelease()
    }

    func testLocalDataDirectorySyncFailureDoesNotPublishManifest() async throws {
        let root = dbDir.appendingPathComponent("external-sync-failure", isDirectory: true)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        let failureGate = LocalPublishFailureGate()
        let client = try LocalVolumeClient(
            connectedRootURL: root,
            directorySynchronizer: { _ in
                if failureGate.shouldFail() { throw POSIXError(.EIO) }
            }
        )
        let plan = try await LocalVolumeRepoGateway.prepareForegroundWrite(
            client: client,
            basePath: basePath,
            writerID: UUID().uuidString.lowercased()
        )
        let store = try makeStore(
            client: client,
            ownership: RepoWriteGuard.ownershipGates(plan.session)!
        )
        try await client.createDirectory(path: store.monthAbsolutePath)
        try store.upsertResource(TestFixtures.remoteResource(
            year: year,
            month: month,
            contentHash: Data([0x42]),
            fileName: "uncommitted.jpg"
        ))
        failureGate.arm()

        do {
            _ = try await store.flushToRemote()
            XCTFail("the manifest must not publish before the data directory is durable")
        } catch {
        }

        XCTAssertTrue(store.dirty)
        let manifestURL = root.appendingPathComponent("photos/.watermelon/months/2024-03.sqlite")
        XCTAssertFalse(FileManager.default.fileExists(atPath: manifestURL.path))
        await plan.session.stopAndRelease()
    }

    func testNextLocalWriteSessionReprovesManifestDirectoryAfterPostPublishSyncFailure() async throws {
        let root = dbDir.appendingPathComponent("external-post-publish-sync", isDirectory: true)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        let failureGate = LocalPublishFailureGate()
        let manifestDirectory = root.appendingPathComponent("photos/.watermelon/months").path
        let client = try LocalVolumeClient(
            connectedRootURL: root,
            directorySynchronizer: { url in
                if url.path == manifestDirectory, failureGate.shouldFail() {
                    throw POSIXError(.EIO)
                }
            }
        )
        let writerID = UUID().uuidString.lowercased()
        let plan = try await LocalVolumeRepoGateway.prepareForegroundWrite(
            client: client,
            basePath: basePath,
            writerID: writerID
        )
        let store = try makeStore(
            client: client,
            ownership: RepoWriteGuard.ownershipGates(plan.session)!
        )
        try await client.createDirectory(path: store.monthAbsolutePath)
        try await client.createDirectory(path: store.manifestDirectoryAbsolutePath)
        try store.upsertResource(TestFixtures.remoteResource(
            year: year,
            month: month,
            contentHash: Data([0x43]),
            fileName: "post-publish.jpg"
        ))
        failureGate.arm()

        do {
            _ = try await store.flushToRemote()
            XCTFail("post-publish directory sync failure must surface")
        } catch {
        }
        XCTAssertTrue(store.dirty)
        let manifestURL = root.appendingPathComponent("photos/.watermelon/months/2024-03.sqlite")
        XCTAssertTrue(FileManager.default.fileExists(atPath: manifestURL.path))
        await plan.session.stopAndRelease()

        let trace = LocalDurabilityTrace()
        let retryClient = try LocalVolumeClient(
            connectedRootURL: root,
            directorySynchronizer: { trace.append(.sync($0.path)) }
        )
        let retryPlan = try await LocalVolumeRepoGateway.prepareForegroundWrite(
            client: retryClient,
            basePath: basePath,
            writerID: writerID
        )
        XCTAssertTrue(trace.events.contains(.sync(manifestDirectory)))
        await retryPlan.session.stopAndRelease()
    }

    func testLocalVolumeFailedAtomicReplacementPreservesPriorManifest() async throws {
        let root = dbDir.appendingPathComponent("external-restore", isDirectory: true)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        let failureGate = LocalPublishFailureGate()
        let client = try LocalVolumeClient(
            connectedRootURL: root,
            stagedUploadPublisher: { source, destination in
                if failureGate.shouldFail() { throw POSIXError(.EIO) }
                if FileManager.default.fileExists(atPath: destination.path) {
                    try FileManager.default.removeItem(at: destination)
                }
                try FileManager.default.moveItem(at: source, to: destination)
            }
        )
        let writerID = UUID().uuidString.lowercased()
        let plan = try await LocalVolumeRepoGateway.prepareForegroundWrite(
            client: client,
            basePath: basePath,
            writerID: writerID
        )

        let store = try makeStore(
            client: client,
            ownership: RepoWriteGuard.ownershipGates(plan.session)!
        )
        try await client.createDirectory(path: store.monthAbsolutePath)
        try store.upsertResource(TestFixtures.remoteResource(
            year: year,
            month: month,
            contentHash: Data([0x31]),
            fileName: "first.jpg"
        ))
        let firstFlush = try await store.flushToRemote()
        XCTAssertTrue(firstFlush)
        failureGate.arm()

        let canonicalPath = RepoLayoutLite.monthPath(
            basePath: basePath,
            month: LibraryMonthKey(year: year, month: month)
        )
        let directCanonicalURL = await client.directReadURL(forRemotePath: canonicalPath)
        let canonicalURL = try XCTUnwrap(directCanonicalURL)
        let priorBytes = try Data(contentsOf: canonicalURL)

        try store.upsertResource(TestFixtures.remoteResource(
            year: year,
            month: month,
            contentHash: Data([0x32]),
            fileName: "second.jpg"
        ))
        do {
            _ = try await store.flushToRemote()
            XCTFail("the injected canonical replacement must fail")
        } catch {
        }

        XCTAssertEqual(try Data(contentsOf: canonicalURL), priorBytes)
        XCTAssertEqual(MonthManifestStore.validateMonthManifestFile(at: canonicalURL), .valid)
        let retryFlush = try await store.flushToRemote()
        XCTAssertTrue(retryFlush)
        await plan.session.stopAndRelease()
    }

    func testLocalVolumePostPublishByteMismatchKeepsManifestDirty() async throws {
        let root = dbDir.appendingPathComponent("external-readback-mismatch", isDirectory: true)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        let corruptionGate = LocalPublishFailureGate()
        let client = try LocalVolumeClient(
            connectedRootURL: root,
            stagedUploadPublisher: { source, destination in
                if corruptionGate.shouldFail() {
                    try Data("not-a-sqlite-manifest".utf8).write(to: source)
                }
                if FileManager.default.fileExists(atPath: destination.path) {
                    try FileManager.default.removeItem(at: destination)
                }
                try FileManager.default.moveItem(at: source, to: destination)
            }
        )
        let plan = try await LocalVolumeRepoGateway.prepareForegroundWrite(
            client: client,
            basePath: basePath,
            writerID: UUID().uuidString.lowercased()
        )
        let store = try makeStore(
            client: client,
            ownership: RepoWriteGuard.ownershipGates(plan.session)!
        )
        try await client.createDirectory(path: store.monthAbsolutePath)
        try store.upsertResource(TestFixtures.remoteResource(
            year: year,
            month: month,
            contentHash: Data([0x33]),
            fileName: "mismatch.jpg"
        ))
        corruptionGate.arm()

        do {
            _ = try await store.flushToRemote()
            XCTFail("a byte-mismatched canonical manifest must fail read-back verification")
        } catch {
        }

        XCTAssertTrue(store.dirty)
        let canonicalPath = RepoLayoutLite.monthPath(
            basePath: basePath,
            month: LibraryMonthKey(year: year, month: month)
        )
        let directCanonicalURL = await client.directReadURL(forRemotePath: canonicalPath)
        let canonicalURL = try XCTUnwrap(directCanonicalURL)
        XCTAssertEqual(MonthManifestStore.validateMonthManifestFile(at: canonicalURL), .invalid)
        let retryFlush = try await store.flushToRemote()
        XCTAssertTrue(retryFlush)
        XCTAssertEqual(MonthManifestStore.validateMonthManifestFile(at: canonicalURL), .valid)
        await plan.session.stopAndRelease()
    }

    func testOneDriveItemIDReadBackReassertsOwnershipAfterPublish() async throws {
        let probe = OneDriveReadBackOwnershipProbe()
        let client = OneDriveManifestReadBackProbeClient(probe: probe)
        let store = try makeStore(client: client, ownership: .uniform({ probe.assertOwnership() }))
        try store.upsertResource(TestFixtures.remoteResource(
            year: year,
            month: month,
            contentHash: Data([0x51]),
            fileName: "onedrive.jpg"
        ))

        let flushed = try await store.flushToRemote()

        XCTAssertTrue(flushed)
        XCTAssertEqual(probe.countAtKnownFileDownload, 3)
        XCTAssertFalse(store.dirty)
    }

}
