import XCTest
@testable import Watermelon

@MainActor
final class HomeExecutionCoordinatorLifecycleTests: XCTestCase {
    func testHomeShowsCheckpointInMonthAndTransferStatusInFooterAndStopKeepsLibraryConnected() async throws {
        let month = LibraryMonthKey(year: 2026, month: 11)
        let harness = try makeHarness()
        let fixture = try makePeerFixture(for: harness, readyOffset: 1)
        XCTAssertTrue(harness.coordinator.enter(backup: [month], download: [], complement: [], peer: fixture.connection))
        await waitUntil { fixture.sentFrameKinds.contains(.transferChunk) }
        let state = try XCTUnwrap(harness.coordinator.currentState)
        XCTAssertEqual(state.progressPercent(for: month, row: nil, intent: .backup, matchedCount: 0), 50)
        XCTAssertEqual(state.processedCountByMonth[month], 0)
        XCTAssertEqual(state.statusText, String(localized: "peer.transfer.sending"))
        harness.coordinator.stop()
        await waitUntil { !harness.dependencies.appRuntimeFlags.isExecuting }
        XCTAssertFalse(harness.coordinator.isActive)
        XCTAssertTrue(fixture.sentFrameKinds.contains(.transferReset))
        XCTAssertTrue(fixture.connection.isConnected)
        _ = try await fixture.connection.library.list()
        let transferSession = try XCTUnwrap(fixture.connection.transfer.sessionID)
        let stoppedJob = await fixture.disk.outbox(sessionID: transferSession)
        XCTAssertNil(stoppedJob)
    }

    func testPeerNewSessionReplansFromDestinationLibraryInsteadOfResumingOldPackage() async throws {
        let month = LibraryMonthKey(year: 2026, month: 11)
        let harness = try makeHarness(assetMonths: { ids in [month: ids] }, peerUploadMatches: { ids, view in
            view.asset(for: "already-imported") == nil ? [] : Set(ids)
        })
        let fixture = try makePeerFixture(for: harness, readyOffset: 0)
        let oldSession = try XCTUnwrap(fixture.connection.transfer.sessionID)
        XCTAssertTrue(harness.coordinator.enter(backup: [month], download: [], complement: [], peer: fixture.connection))
        await waitUntil { fixture.sentFrameKinds.contains(.transferChunk) }
        XCTAssertEqual(fixture.offeredJobIDs.count, 1)

        fixture.dropConnection()
        await fixture.connection.model.awaitDrain()
        await waitUntil { harness.coordinator.phase == .uploadPaused }
        let abandoned = await fixture.disk.outbox(sessionID: oldSession)
        XCTAssertNil(abandoned)
        fixture.assets = [.init(handle: "already-imported", creationDateMs: nil, mediaKind: .photo, width: 1, height: 1,
            durationMs: nil, fingerprintHex: nil, resources: [], indexState: .pending)]
        fixture.establish()
        XCTAssertNotEqual(fixture.connection.transfer.sessionID, oldSession)
        harness.coordinator.resume()
        await waitUntil { harness.coordinator.phase == .completed }
        XCTAssertEqual(fixture.comparisonRequests, 2)
        XCTAssertEqual(fixture.offeredJobIDs.count, 1)
    }

    func testPeerUploadCompletesWhileFinalCatalogRefreshWaitsForReply() async throws {
        let month = LibraryMonthKey(year: 2026, month: 11)
        let harness = try makeHarness(assetMonths: { [month: $0] })
        let fixture = try makePeerFixture(for: harness)
        fixture.onOffer = { [weak fixture] in
            fixture?.delayListReplies = true
            fixture?.assets = [.init(handle: "imported", creationDateMs: nil, mediaKind: .photo,
                width: 1, height: 1, durationMs: nil, fingerprintHex: nil, resources: [], indexState: .pending)]
        }
        XCTAssertTrue(harness.coordinator.enter(backup: [month], download: [], complement: [], peer: fixture.connection))
        let completionMessage = String(localized: "home.execution.log.allTasksComplete")
        await waitUntil {
            harness.coordinator.currentLogSnapshot.entries.contains { $0.message == completionMessage }
        }
        XCTAssertEqual(harness.coordinator.phase, .completed)
        XCTAssertEqual(fixture.offeredJobIDs.count, 1)

        await waitUntil(attempts: 1_000) { fixture.listRequests.count >= 2 }
        XCTAssertNil(fixture.connection.catalog.currentView()?.asset(for: "imported"))
        await fixture.releaseListReplies()
        await waitUntil { fixture.connection.catalog.currentView()?.asset(for: "imported") != nil }
    }

    func testPeerUploadResumesSavedSessionWhileCatalogReplyIsPending() async throws {
        let month = LibraryMonthKey(year: 2026, month: 11)
        let harness = try makeHarness(assetMonths: { [month: $0] })
        let fixture = try makePeerFixture(for: harness, readyOffset: 0)
        let sessionID = try XCTUnwrap(fixture.connection.transfer.sessionID)
        XCTAssertTrue(harness.coordinator.enter(backup: [month], download: [], complement: [], peer: fixture.connection))
        await waitUntil { fixture.sentFrameKinds.contains(.transferChunk) }
        harness.coordinator.pause()
        await waitUntil {
            harness.coordinator.phase == .uploadPaused && harness.coordinator.currentState?.controlState == .idle
        }

        fixture.delayListReplies = true
        await fixture.invalidateRemoteLibrary()
        XCTAssertFalse(fixture.connection.catalog.isCurrent)
        fixture.readyOffset = nil
        harness.coordinator.resume()
        let completionMessage = String(localized: "home.execution.log.allTasksComplete")
        await waitUntil { harness.coordinator.currentLogSnapshot.entries.contains { $0.message == completionMessage } }
        XCTAssertEqual(fixture.offeredJobIDs.count, 2)
        XCTAssertEqual(fixture.offeredJobIDs.first, fixture.offeredJobIDs.last)
        XCTAssertEqual(fixture.connection.transfer.sessionID, sessionID)
        XCTAssertEqual(fixture.comparisonRequests, 1)
    }

    func testDownloadMonthReportsLocalIndexFailureInsteadOfCompletingAnEmptyPlan() async throws {
        var queriedMonths: [LibraryMonthKey] = []
        let harness = try makeHarness(remoteOnlyItems: { month in
            queriedMonths.append(month)
            throw HomeLocalIndexReadError()
        })
        defer {
            try? harness.dependencies.databaseManager.dbQueue.close()
            try? FileManager.default.removeItem(at: harness.directory)
        }
        let month = LibraryMonthKey(year: 2026, month: 1)
        let profile = ServerProfileRecord(id: nil, name: "test", storageType: StorageType.webdav.rawValue,
            connectionParams: nil, sortOrder: 0, host: "fixture.local", port: 0, shareName: "test", basePath: "/p",
            username: "test", domain: nil, credentialRef: "test", backgroundBackupEnabled: false,
            createdAt: Date(), updatedAt: Date(), writerID: nil)
        let result = await harness.coordinator.downloadRemoteMonth(month, assetIDs: [],
            context: .init(profile: profile, password: ""), terminationControl: nil, verifyMonth: { _ in })
        guard case .failed(let message) = result else {
            return XCTFail("An unreadable local index must not produce a successful or skipped download")
        }
        XCTAssertEqual(queriedMonths, [month])
        XCTAssertEqual(message, HomeLocalIndexReadError().localizedDescription)
    }

    func testImmediateStopPreventsDownloadPreflightFromStarting() async throws {
        let harness = try makeHarness()
        defer {
            try? harness.dependencies.databaseManager.dbQueue.close()
            try? FileManager.default.removeItem(at: harness.directory)
        }
        let month = LibraryMonthKey(year: 2024, month: 3)

        XCTAssertTrue(harness.coordinator.enter(backup: [], download: [month], complement: []))
        harness.coordinator.stop()

        await waitUntil { !harness.dependencies.appRuntimeFlags.isExecuting }
        XCTAssertFalse(harness.builder.didEnter)
        XCTAssertFalse(harness.dependencies.appRuntimeFlags.isExecuting)
    }

    func testImmediatePauseSettlesWithoutStartingDownloadPreflight() async throws {
        let harness = try makeHarness()
        defer {
            try? harness.dependencies.databaseManager.dbQueue.close()
            try? FileManager.default.removeItem(at: harness.directory)
        }
        let month = LibraryMonthKey(year: 2024, month: 4)

        XCTAssertTrue(harness.coordinator.enter(backup: [], download: [month], complement: []))
        harness.coordinator.pause()

        await waitUntil {
            harness.coordinator.currentState?.phase == .downloadPaused
                && harness.coordinator.currentState?.controlState == .idle
        }
        XCTAssertFalse(harness.builder.didEnter)
        XCTAssertTrue(harness.dependencies.appRuntimeFlags.isExecuting)

        harness.coordinator.stop()
        await waitUntil { !harness.dependencies.appRuntimeFlags.isExecuting }
        XCTAssertFalse(harness.dependencies.appRuntimeFlags.isExecuting)
    }

    func testDirectStopCancelsDownloadPreflightButKeepsClaimUntilSettlement() async throws {
        let harness = try makeHarness()
        defer {
            try? harness.dependencies.databaseManager.dbQueue.close()
            try? FileManager.default.removeItem(at: harness.directory)
        }
        let month = LibraryMonthKey(year: 2024, month: 1)

        XCTAssertTrue(harness.coordinator.enter(backup: [], download: [month], complement: []))
        await waitUntil { harness.builder.didEnter }
        XCTAssertTrue(harness.builder.didEnter)

        harness.coordinator.stop()
        await waitUntil { harness.builder.didObserveCancellation }
        XCTAssertTrue(harness.builder.didObserveCancellation)
        assertExecutionClaimIsHeld(harness.dependencies.appRuntimeFlags)

        harness.builder.release()
        await waitUntil { !harness.dependencies.appRuntimeFlags.isExecuting }
        XCTAssertFalse(harness.dependencies.appRuntimeFlags.isExecuting)
    }

    func testPauseThenStopCancelsDownloadPreflightAndWaitsForSettlement() async throws {
        let harness = try makeHarness()
        defer {
            try? harness.dependencies.databaseManager.dbQueue.close()
            try? FileManager.default.removeItem(at: harness.directory)
        }
        let month = LibraryMonthKey(year: 2024, month: 2)

        XCTAssertTrue(harness.coordinator.enter(backup: [], download: [month], complement: []))
        await waitUntil { harness.builder.didEnter }
        XCTAssertTrue(harness.builder.didEnter)

        harness.coordinator.pause()
        await Task.yield()
        XCTAssertFalse(harness.builder.didObserveCancellation)

        harness.coordinator.stop()
        await waitUntil { harness.builder.didObserveCancellation }
        XCTAssertTrue(harness.builder.didObserveCancellation)
        assertExecutionClaimIsHeld(harness.dependencies.appRuntimeFlags)

        harness.builder.release()
        await waitUntil { !harness.dependencies.appRuntimeFlags.isExecuting }
        XCTAssertFalse(harness.dependencies.appRuntimeFlags.isExecuting)
    }

    func testStopPreflightDomainErrorStillReleasesExecutionClaim() async throws {
        let harness = try makeHarness()
        defer {
            try? harness.dependencies.databaseManager.dbQueue.close()
            try? FileManager.default.removeItem(at: harness.directory)
        }
        let month = LibraryMonthKey(year: 2024, month: 5)

        XCTAssertTrue(harness.coordinator.enter(backup: [], download: [month], complement: []))
        await waitUntil { harness.builder.didEnter }
        XCTAssertTrue(harness.builder.didEnter)

        harness.coordinator.stop()
        await waitUntil { harness.builder.didObserveCancellation }
        XCTAssertTrue(harness.builder.didObserveCancellation)
        assertExecutionClaimIsHeld(harness.dependencies.appRuntimeFlags)

        harness.builder.fail()
        await waitUntil { !harness.dependencies.appRuntimeFlags.isExecuting }
        XCTAssertFalse(harness.dependencies.appRuntimeFlags.isExecuting)
    }

    func testPauseSettlesAfterDownloadPreflightReturns() async throws {
        let harness = try makeHarness()
        defer {
            try? harness.dependencies.databaseManager.dbQueue.close()
            try? FileManager.default.removeItem(at: harness.directory)
        }
        let month = LibraryMonthKey(year: 2024, month: 6)

        XCTAssertTrue(harness.coordinator.enter(backup: [], download: [month], complement: []))
        await waitUntil { harness.builder.didEnter }

        harness.coordinator.pause()
        harness.builder.release()

        await waitUntil {
            harness.coordinator.currentState?.phase == .downloadPaused
                && harness.coordinator.currentState?.controlState == .idle
        }
        XCTAssertTrue(harness.dependencies.appRuntimeFlags.isExecuting)

        harness.coordinator.stop()
        await waitUntil { !harness.dependencies.appRuntimeFlags.isExecuting }
        XCTAssertFalse(harness.dependencies.appRuntimeFlags.isExecuting)
    }

    func testPausePreflightDomainErrorStillSettlesPaused() async throws {
        let harness = try makeHarness()
        defer {
            try? harness.dependencies.databaseManager.dbQueue.close()
            try? FileManager.default.removeItem(at: harness.directory)
        }
        let month = LibraryMonthKey(year: 2024, month: 7)

        XCTAssertTrue(harness.coordinator.enter(backup: [], download: [month], complement: []))
        await waitUntil { harness.builder.didEnter }

        harness.coordinator.pause()
        harness.builder.fail()

        await waitUntil {
            harness.coordinator.currentState?.phase == .downloadPaused
                && harness.coordinator.currentState?.controlState == .idle
        }
        XCTAssertTrue(harness.dependencies.appRuntimeFlags.isExecuting)

        harness.coordinator.stop()
        await waitUntil { !harness.dependencies.appRuntimeFlags.isExecuting }
        XCTAssertFalse(harness.dependencies.appRuntimeFlags.isExecuting)
    }

    func testPreflightFailureResumedOffMainDeliversCallbacksOnMainThread() async throws {
        let harness = try makeHarness()
        defer {
            try? harness.dependencies.databaseManager.dbQueue.close()
            try? FileManager.default.removeItem(at: harness.directory)
        }
        let month = LibraryMonthKey(year: 2024, month: 8)
        var stateNotificationCount = 0
        var receivedAlert = false

        harness.coordinator.onStateChanged = {
            XCTAssertTrue(Thread.isMainThread)
            stateNotificationCount += 1
        }
        harness.coordinator.onAlert = { _, _ in
            XCTAssertTrue(Thread.isMainThread)
            receivedAlert = true
        }

        XCTAssertTrue(harness.coordinator.enter(backup: [], download: [month], complement: []))
        await waitUntil { harness.builder.didEnter }
        let notificationsBeforeRelease = stateNotificationCount
        let builder = harness.builder

        await Task.detached(priority: .userInitiated) {
            builder.releaseIncomplete()
        }.value

        await waitUntil { receivedAlert }
        XCTAssertTrue(receivedAlert)
        XCTAssertGreaterThan(stateNotificationCount, notificationsBeforeRelease)

        harness.coordinator.exit()
        await waitUntil { !harness.dependencies.appRuntimeFlags.isExecuting }
        XCTAssertFalse(harness.dependencies.appRuntimeFlags.isExecuting)
    }

    func testManualLocalIndexOwnsExecutionClaimBeforeWorkStarts() throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("local-index-execution-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let database = try DatabaseManager(databaseURL: directory.appendingPathComponent("test.sqlite"))
        defer {
            try? database.dbQueue.close()
            try? FileManager.default.removeItem(at: directory)
        }

        var dependencies: DependencyContainer? = DependencyContainer(
            databaseManager: database,
            startProfileReachability: false,
            reconcileOneDriveAccounts: false
        )
        let flags = try XCTUnwrap(dependencies?.appRuntimeFlags)
        var coordinator: LocalIndexBuildCoordinator? = dependencies?.localIndexBuildCoordinator

        XCTAssertTrue(coordinator?.start(mode: .incremental, initialIndexed: 0) == true)
        XCTAssertTrue(flags.isExecuting)
        if let unexpectedClaim = flags.tryEnterExecution() {
            flags.exitExecution(unexpectedClaim)
            XCTFail("manual local index did not retain the execution claim")
        }

        coordinator?.cancel()
        coordinator = nil
        dependencies = nil
        XCTAssertFalse(flags.isExecuting)
    }

    private typealias Harness = (
        coordinator: HomeExecutionCoordinator,
        dependencies: DependencyContainer,
        builder: BlockingLocalHashIndexBuilder,
        directory: URL
    )

    private func makePeerFixture(for harness: Harness, readyOffset: Int64? = nil) throws -> LibraryConnectionFixture {
        let fixture = try LibraryConnectionFixture(root: harness.directory.appendingPathComponent("peer"), readyOffset: readyOffset)
        addTeardownBlock { @MainActor in
            harness.coordinator.exit()
            await self.waitUntil { !harness.dependencies.appRuntimeFlags.isExecuting }
            await fixture.close()
            try harness.dependencies.databaseManager.dbQueue.close()
            try FileManager.default.removeItem(at: harness.directory)
        }
        harness.builder.release()
        return fixture
    }

    private func makeHarness(
        remoteOnlyItems: @escaping (LibraryMonthKey) async throws -> [RemoteAlbumItem] = { _ in [] },
        assetMonths: @escaping (Set<String>) async -> [LibraryMonthKey: Set<String>] = { _ in [:] },
        peerUploadMatches: @escaping ([String], PeerLibraryCatalog.View) async throws -> Set<String> = { _, _ in [] }
    ) throws -> Harness {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("home-execution-lifecycle-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let database = try DatabaseManager(databaseURL: directory.appendingPathComponent("test.sqlite"))
        let dependencies = DependencyContainer(
            databaseManager: database,
            startProfileReachability: false,
            reconcileOneDriveAccounts: false
        )
        let builder = BlockingLocalHashIndexBuilder()
        let dataAccess = HomeExecutionCoordinator.DataAccess(
            localAssetIDs: { _ in ["asset"] },
            localMonthGroupingTimeZone: { .fixedUTC() },
            remoteOnlyItems: { month, _ in try await remoteOnlyItems(month) },
            syncRemoteData: { [] },
            refreshLocalIndex: { _ in [] },
            peerUploadMatches: peerUploadMatches,
            assetMonths: assetMonths
        )
        let coordinator = HomeExecutionCoordinator(
            dependencies: dependencies,
            dataAccess: dataAccess,
            localHashIndexBuildService: builder
        )
        return (coordinator, dependencies, builder, directory)
    }

    private func waitUntil(
        attempts: Int = 500, file: StaticString = #filePath, line: UInt = #line,
        _ condition: () -> Bool
    ) async {
        for _ in 0..<attempts {
            if condition() { return }
            try? await Task.sleep(for: .milliseconds(2))
        }
        XCTAssertTrue(condition(), "Timed out waiting for execution state", file: file, line: line)
    }

    private func assertExecutionClaimIsHeld(
        _ flags: AppRuntimeFlags,
        file: StaticString = #filePath,
        line: UInt = #line
    ) {
        if let unexpectedClaim = flags.tryEnterExecution() {
            flags.exitExecution(unexpectedClaim)
            XCTFail("execution claim was released before the preflight task settled", file: file, line: line)
        }
    }
}

private final class BlockingLocalHashIndexBuilder: LocalHashIndexBuilding, @unchecked Sendable {
    private let lock = NSLock()
    private var entered = false
    private var cancellationObserved = false
    private var released = false
    private var continuation: CheckedContinuation<LocalHashIndexBuildResult, Error>?

    var didEnter: Bool {
        lock.withLock { entered }
    }

    var didObserveCancellation: Bool {
        lock.withLock { cancellationObserved }
    }

    func buildIndex(
        for assetIDs: Set<String>,
        workerCount _: Int,
        allowNetworkAccess _: Bool,
        progressHandler _: LocalHashIndexProgressHandler?,
        tickHandler _: LocalHashIndexProgressTickHandler?
    ) async throws -> LocalHashIndexBuildResult {
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                let shouldResume = lock.withLock { () -> Bool in
                    if released {
                        entered = true
                        return true
                    }
                    self.continuation = continuation
                    entered = true
                    return false
                }
                if shouldResume {
                    continuation.resume(returning: Self.emptyResult(for: assetIDs))
                }
            }
        } onCancel: {
            self.lock.withLock { self.cancellationObserved = true }
        }
    }

    func assetIDsRequiringBuild(from assetIDs: Set<String>) async throws -> Set<String> { assetIDs }

    func release() {
        let continuation = lock.withLock { () -> CheckedContinuation<LocalHashIndexBuildResult, Error>? in
            released = true
            let continuation = self.continuation
            self.continuation = nil
            return continuation
        }
        continuation?.resume(returning: Self.emptyResult(for: ["asset"]))
    }

    func releaseIncomplete() {
        let continuation = lock.withLock { () -> CheckedContinuation<LocalHashIndexBuildResult, Error>? in
            released = true
            let continuation = self.continuation
            self.continuation = nil
            return continuation
        }
        continuation?.resume(returning: Self.incompleteResult(for: ["asset"]))
    }

    func fail() {
        let continuation = lock.withLock { () -> CheckedContinuation<LocalHashIndexBuildResult, Error>? in
            released = true
            let continuation = self.continuation
            self.continuation = nil
            return continuation
        }
        continuation?.resume(throwing: LocalIndexBuilderFailure())
    }

    private static func emptyResult(for assetIDs: Set<String>) -> LocalHashIndexBuildResult {
        LocalHashIndexBuildResult(
            requestedAssetIDs: assetIDs,
            readyAssetIDs: [],
            unavailableAssetIDs: [],
            failedAssetIDs: [],
            missingAssetIDs: []
        )
    }

    private static func incompleteResult(for assetIDs: Set<String>) -> LocalHashIndexBuildResult {
        LocalHashIndexBuildResult(
            requestedAssetIDs: assetIDs,
            readyAssetIDs: [],
            unavailableAssetIDs: [],
            failedAssetIDs: assetIDs,
            missingAssetIDs: []
        )
    }
}

private struct LocalIndexBuilderFailure: Error {}
