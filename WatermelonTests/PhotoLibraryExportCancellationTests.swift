import XCTest
@testable import Watermelon

final class PhotoLibraryExportCancellationTests: XCTestCase {
    func testCancellationResumesCallerBeforeWriteCompletesAndDefersCleanup() async {
        let cleanup = CleanupProbe()
        let state = PhotoLibraryService.ExportRequestState {
            cleanup.markCalled()
        }
        let writeStarted = expectation(description: "write started")
        let waiter = Task {
            try await withCheckedThrowingContinuation { continuation in
                XCTAssertTrue(state.bind(continuation: continuation))
                XCTAssertTrue(state.beginWrite())
                writeStarted.fulfill()
            }
        }

        await fulfillment(of: [writeStarted], timeout: 1)
        state.requestCancellation()

        do {
            try await waiter.value
            XCTFail("Expected cancellation")
        } catch is CancellationError {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
        XCTAssertFalse(cleanup.wasCalled)
        XCTAssertFalse(state.callerCanRemoveTemporaryFile)

        state.complete(.success(()))

        XCTAssertTrue(cleanup.wasCalled)
        XCTAssertTrue(state.callerCanRemoveTemporaryFile)
    }

    func testCancellationBeforeWritePreventsWriteAndNeedsNoDeferredCleanup() async {
        for waitForWrite in [false, true] {
            await assertCancellationBeforeWrite(waitForWrite: waitForWrite)
        }
    }

    func testCancellationWaitsForStartedWriteAndCleansUpBeforeResuming() async {
        for result: Result<Void, Error> in [.success(()), .failure(CocoaError(.fileWriteUnknown))] {
            let cleanup = CleanupProbe()
            let state = PhotoLibraryService.ExportRequestState(waitForWriteCompletionOnCancellation: true) {
                cleanup.markCalled()
            }
            let writeStarted = expectation(description: "write started")
            let earlyCompletion = expectation(description: "caller remains suspended")
            earlyCompletion.isInverted = true
            let waiter = Task {
                await XCTAssertThrowsCancellation {
                    try await withCheckedThrowingContinuation { continuation in
                        XCTAssertTrue(state.bind(continuation: continuation))
                        XCTAssertTrue(state.beginWrite())
                        writeStarted.fulfill()
                    }
                }
                XCTAssertTrue(cleanup.wasCalled)
                earlyCompletion.fulfill()
            }
            await fulfillment(of: [writeStarted], timeout: 1)
            state.requestCancellation()
            state.requestCancellation()
            await fulfillment(of: [earlyCompletion], timeout: 0.05)
            XCTAssertFalse(cleanup.wasCalled)
            XCTAssertFalse(state.callerCanRemoveTemporaryFile)
            state.complete(result)
            await waiter.value
            state.complete(result)
            XCTAssertTrue(state.callerCanRemoveTemporaryFile)
            XCTAssertEqual(cleanup.callCount, 1)
        }
    }

    private func assertCancellationBeforeWrite(waitForWrite: Bool) async {
        let cleanup = CleanupProbe()
        let state = PhotoLibraryService.ExportRequestState(waitForWriteCompletionOnCancellation: waitForWrite) {
            cleanup.markCalled()
        }
        state.requestCancellation()

        await XCTAssertThrowsCancellation {
            try await withCheckedThrowingContinuation { continuation in
                guard state.bind(continuation: continuation) else {
                    continuation.resume(throwing: CancellationError())
                    return
                }
                XCTFail("A cancelled request must not bind")
            }
        }
        XCTAssertFalse(state.beginWrite())
        XCTAssertTrue(state.callerCanRemoveTemporaryFile)
        XCTAssertFalse(cleanup.wasCalled)
    }
}

private final class CleanupProbe: @unchecked Sendable {
    private let lock = NSLock()
    private var count = 0

    var wasCalled: Bool { lock.withLock { count > 0 } }
    var callCount: Int { lock.withLock { count } }

    func markCalled() {
        lock.withLock { count += 1 }
    }
}

private func XCTAssertThrowsCancellation(
    _ operation: () async throws -> Void,
    file: StaticString = #filePath,
    line: UInt = #line
) async {
    do {
        try await operation()
        XCTFail("Expected cancellation", file: file, line: line)
    } catch is CancellationError {
    } catch {
        XCTFail("Unexpected error: \(error)", file: file, line: line)
    }
}
