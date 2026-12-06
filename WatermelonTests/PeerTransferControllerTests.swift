import Foundation
import XCTest
@testable import Watermelon

@MainActor
final class PeerTransferControllerTests: XCTestCase {
    func testBusyFirstOfferLetsOppositeUploadFinish() async throws {
        let gate = TransferImportGate()
        let fixture = connectedPair(prepareReceiverAsset: { _, _ in
            await gate.wait()
            return try LibraryConnectionFixture.makeAsset()
        })
        addTeardownBlock { await gate.open() }
        fixture.sender.authorizeIncoming = { _ in true }
        try await fixture.seedBatches(bytesPerBundle: 32)
        let session = try XCTUnwrap(fixture.sender.sessionID)
        let reverse = Task { try await fixture.receiver.runOutgoing(identifiers: ["reverse"], allowNetworkAccess: false) }
        try await eventually { fixture.receiver.working }
        do {
            try await fixture.upload()
            XCTFail("Busy receiver accepted another upload")
        } catch PeerTransferError.initialOfferRejected(let message) {
            XCTAssertEqual(message, PeerTransferError.busy.localizedDescription)
        }
        XCTAssertEqual(fixture.chunks, 0)
        XCTAssertFalse(fixture.interrupted)
        await gate.open()
        try await reverse.value
        XCTAssertEqual(fixture.importedDates.count, 1)
        XCTAssertTrue(isFinished(fixture.receiver))
        XCTAssertEqual(fixture.sender.sessionID, session)
    }

    func testDecliningResumedFirstBundleStillDisconnects() async throws {
        let fixture = connectedPair()
        fixture.receiver.authorizeIncoming = { _ in true }
        let gate = TransferImportGate()
        fixture.checkpointGate = gate
        let windowBytes = PeerTransferProtocol.chunkBytes * PeerTransferProtocol.windowSize
        try await fixture.seedBatches(bytesPerBundle: 2 * windowBytes)
        let run = Task { try await fixture.upload() }
        try await eventually { fixture.checkpointAcks == 1 }
        let pause = try XCTUnwrap(fixture.sender.interruptTransfer(.pause))
        try await eventually { self.isPaused(fixture.receiver) }
        await gate.open()
        await pause.value
        do { try await run.value; XCTFail("Paused upload completed") } catch is CancellationError {}
        XCTAssertFalse(fixture.interrupted)
        let chunks = fixture.chunks
        fixture.receiver.authorizeIncoming = { _ in false }
        do {
            try await fixture.upload()
            XCTFail("Resumed upload completed after rejection")
        } catch PeerTransferError.remote(let message) {
            XCTAssertEqual(message, PeerTransferError.declined.localizedDescription)
        }
        XCTAssertTrue(fixture.interrupted)
        XCTAssertNil(fixture.sender.sessionID)
        XCTAssertEqual(fixture.chunks, chunks)
    }

    func testQueuedBundlesResumeWithoutResendingOrDuplicatingCommittedPhoto() async throws {
        let fixture = connectedPair()
        let manifests = try await fixture.seedBatches(count: PeerTransferProtocol.maximumInFlightBundles)
        let gate = TransferImportGate()
        fixture.importGate = gate
        fixture.receiver.authorizeIncoming = { _ in true }
        let run = Task { try await fixture.upload() }
        try await eventually { fixture.receivedBundles == PeerTransferProtocol.maximumInFlightBundles && fixture.importedDates.count == 1 }
        let session = try XCTUnwrap(fixture.sender.sessionID)
        let pause = fixture.sender.interruptTransfer(.pause)
        try await eventually { self.isPaused(fixture.receiver) }
        await gate.open()
        await pause?.value
        do { try await run.value; XCTFail("Paused run completed") } catch is CancellationError { }
        let stored = await fixture.senderDisk.outbox(sessionID: session)
        XCTAssertEqual(stored?.nextIndex, 0)
        XCTAssertEqual(stored?.batches.count, PeerTransferProtocol.maximumInFlightBundles)
        XCTAssertEqual(fixture.importedDates.count, 1)
        let chunks = fixture.chunks
        XCTAssertEqual(fixture.sender.sessionID, session)
        try await fixture.upload()
        XCTAssertEqual(fixture.chunks, chunks)
        XCTAssertEqual(fixture.readyOffsets.last, manifests[1].manifest.byteCount)
        XCTAssertEqual(fixture.importedDates.count, PeerTransferProtocol.maximumInFlightBundles)
        XCTAssertTrue(isFinished(fixture.sender))
        XCTAssertTrue(isFinished(fixture.receiver))
        XCTAssertEqual(fixture.receiver.completedItems, PeerTransferProtocol.maximumInFlightBundles)
    }

    func testPipelinedSenderStaysBoundedWhileDurableAcknowledgmentsAreDelayed() async throws {
        let fixture = connectedPair()
        let limit = PeerTransferProtocol.maximumInFlightWindows
        let chunks = PeerTransferProtocol.windowSize * limit + 1
        try await fixture.seedBatches(bytesPerBundle: chunks * PeerTransferProtocol.chunkBytes)
        let gate = TransferImportGate()
        fixture.checkpointGate = gate
        fixture.receiver.authorizeIncoming = { _ in true }
        let run = Task { try await fixture.upload() }
        try await eventually { fixture.chunks >= PeerTransferProtocol.windowSize * limit }
        for _ in 0..<20 { await Task.yield() }
        XCTAssertEqual(fixture.chunks, PeerTransferProtocol.windowSize * limit)
        XCTAssertEqual(fixture.importedDates.count, 0)
        XCTAssertEqual(fixture.sender.snapshot.sentItemPosition, 0)
        await gate.open()
        try await run.value
        XCTAssertEqual(fixture.checkpointAcks, limit + 1)
        XCTAssertEqual(fixture.importedDates.count, 1)
        XCTAssertTrue(fixture.importedAck)
    }

    func testStopDrainsPhotoCommitAndNextUploadUsesSameConnection() async throws {
        let fixture = connectedPair()
        let bundles = try await fixture.seedBatches(count: PeerTransferProtocol.maximumInFlightBundles)
        let session = try XCTUnwrap(fixture.receiver.sessionID)
        let jobDirectory = fixture.root.appendingPathComponent("receiver/incoming/\(session.uuidString)/\(bundles[0].manifest.jobID.uuidString)")
        let gate = TransferImportGate()
        fixture.importGate = gate
        fixture.receiver.authorizeIncoming = { _ in true }
        var stopped = false
        fixture.receiver.onIncomingEvent = { if case .stopped = $0 { stopped = true } }
        let run = Task { try await fixture.upload() }
        try await eventually { fixture.importedDates.count == 1 && fixture.receivedBundles == bundles.count }
        let stop = fixture.sender.interruptTransfer(.stop)
        try await eventually { self.isPaused(fixture.receiver) }
        XCTAssertFalse(stopped)
        XCTAssertFalse(fixture.interrupted)
        XCTAssertTrue(FileManager.default.fileExists(atPath: jobDirectory.appendingPathComponent(bundles[1].id).path))
        await gate.open()
        await stop?.value
        do { try await run.value; XCTFail("Stopped upload completed") } catch is CancellationError {}
        XCTAssertTrue(stopped)
        XCTAssertFalse(FileManager.default.fileExists(atPath: jobDirectory.path))
        XCTAssertEqual(fixture.receiver.sessionID, session)
        XCTAssertEqual(fixture.importedDates.count, 1)
        let senderSession = try XCTUnwrap(fixture.sender.sessionID)
        let stoppedOutbox = await fixture.senderDisk.outbox(sessionID: senderSession)
        XCTAssertNil(stoppedOutbox)
        XCTAssertFalse(FileManager.default.fileExists(atPath: fixture.root.appendingPathComponent("sender/outgoing/\(senderSession.uuidString)").path))
        try await fixture.seedBatches(bytesPerBundle: 256)
        try await fixture.upload()
        XCTAssertTrue(isFinished(fixture.sender))
        XCTAssertTrue(isFinished(fixture.receiver))
        XCTAssertFalse(fixture.interrupted)
    }

    func testReceiverStopDuringRemotePauseDiscardsPartialBundle() async throws {
        try await stopDuringPause(stoppedByReceiver: true)
    }

    func testSenderUpgradingPauseToStopDiscardsPartialBundle() async throws {
        try await stopDuringPause(stoppedByReceiver: false)
    }

    private func stopDuringPause(stoppedByReceiver: Bool) async throws {
        let fixture = connectedPair()
        fixture.receiver.authorizeIncoming = { _ in true }
        let gate = TransferImportGate()
        fixture.checkpointGate = gate
        let wireWindowBytes = PeerTransferProtocol.chunkBytes * PeerTransferProtocol.windowSize
        let batches = try await fixture.seedBatches(bytesPerBundle: 2 * wireWindowBytes)
        let manifest = try XCTUnwrap(batches.first).manifest
        let session = try XCTUnwrap(fixture.receiver.sessionID)
        let directory = fixture.root.appendingPathComponent("receiver/incoming/\(session.uuidString)/\(manifest.jobID.uuidString)")
        let run = Task { try await fixture.upload() }
        try await eventually { fixture.checkpointAcks == 1 }
        let pause = try XCTUnwrap(fixture.sender.interruptTransfer(.pause))
        try await eventually { self.isPaused(fixture.receiver) }
        XCTAssertTrue(FileManager.default.fileExists(atPath: directory.path))
        let senderSession = try XCTUnwrap(fixture.sender.sessionID)
        let pausedOutbox = await fixture.senderDisk.outbox(sessionID: senderSession)
        XCTAssertEqual(pausedOutbox?.jobID, manifest.jobID)
        let initiator = try XCTUnwrap(stoppedByReceiver ? fixture.receiver : fixture.sender)
        let stop = try XCTUnwrap(initiator.interruptTransfer(.stop))
        await gate.open()
        await pause.value
        await stop.value
        do { try await run.value; XCTFail("Stopped upload completed") } catch is CancellationError {}
        XCTAssertFalse(FileManager.default.fileExists(atPath: directory.path))
        let stoppedOutbox = await fixture.senderDisk.outbox(sessionID: senderSession)
        XCTAssertNil(stoppedOutbox)
        XCTAssertEqual(fixture.importedDates.count, 0)
        XCTAssertFalse(fixture.interrupted)
        XCTAssertEqual(fixture.receiver.sessionID, session)
        let responder = try XCTUnwrap(stoppedByReceiver ? fixture.sender : fixture.receiver)
        guard case .idle = responder.state else { return XCTFail("Peer did not receive Stop") }
    }

    func testHomeConsentDoesNotBypassPhotoPermission() async throws {
        let fixture = connectedPair()
        try await fixture.seedBatches(bytesPerBundle: 32)
        fixture.photoAccessAllowed = false
        fixture.receiver.authorizeIncoming = { _ in true }
        do { try await fixture.upload()
            XCTFail("Home consent bypassed Photos authorization")
        } catch { }
        guard case .failed(.incoming, let error) = fixture.receiver.state,
              case .photoAccess? = error as? PeerTransferError else {
            return XCTFail("Missing structured Photos access failure")
        }
        XCTAssertEqual(fixture.importedDates.count, 0)
    }

    func testRetransmissionPreservesOfferOrderAndImportsIdenticalContentAtBothDates() async throws {
        let fixture = connectedPair()
        let dates = [Date(timeIntervalSince1970: 1_735_689_600), Date(timeIntervalSince1970: 1_738_368_000)]
        let photo = Data(repeating: 1, count: 4096)
        let manifests = try await fixture.seedBatches(dates.map { (photo, $0) })
        XCTAssertEqual(manifests[0].manifest.items[0].id, manifests[1].manifest.items[0].id)
        let firstID = manifests[0].id
        let secondID = manifests[1].id
        let gate = TransferImportGate()
        fixture.exerciseRetryPriority = true
        fixture.importGate = gate
        fixture.receiver.authorizeIncoming = { _ in true }
        let run = Task { try await fixture.upload() }
        try await eventually { fixture.receivedBundles == 3 && fixture.importedDates.count == 1 }
        XCTAssertEqual(fixture.offeredBundleIDs, [firstID, secondID, firstID, secondID])
        XCTAssertEqual(fixture.chunks, 3)
        XCTAssertFalse(fixture.interrupted)
        await gate.open()
        try await run.value
        XCTAssertEqual(fixture.importedDates, dates.map(Optional.some))
        XCTAssertEqual(fixture.receiver.completedItems, 2)
        XCTAssertTrue(isFinished(fixture.sender))
        XCTAssertTrue(isFinished(fixture.receiver))
    }

    private func connectedPair(
        prepareReceiverAsset: (@Sendable (String, Bool) async throws -> PeerPreparedPhotoAsset)? = nil
    ) -> TransferPair {
        let pair = TransferPair(prepareReceiverAsset: prepareReceiverAsset)
        addTeardownBlock { try await pair.close() }
        pair.connect()
        return pair
    }

    private func isFinished(_ transfer: PeerTransferController) -> Bool {
        if case .finished = transfer.state { return true }
        return false
    }

    private func isPaused(_ transfer: PeerTransferController) -> Bool {
        if case .paused = transfer.state { return true }
        return false
    }

    private func eventually(_ condition: @MainActor () -> Bool) async throws {
        for _ in 0..<500 {
            if condition() { return }
            try await Task.sleep(for: .milliseconds(10))
        }
        XCTFail("Transfer did not reach expected state")
        throw PeerTransferError.timedOut
    }
}

private actor TransferImportGate {
    private var opened = false
    private var waiters: [CheckedContinuation<Void, Never>] = []
    func wait() async {
        if opened { return }
        await withCheckedContinuation { waiters.append($0) }
    }
    func open() {
        opened = true
        for waiter in waiters { waiter.resume() }
        waiters.removeAll()
    }
}

@MainActor
private final class TransferPair {
    typealias Wire = PeerTransferProtocol
    typealias Frame = PeerDeviceProtocol.Frame
    let root: URL
    let senderDisk: PeerTransferDiskStore
    let receiverDisk: PeerTransferDiskStore
    private(set) var importedDates: [Date?] = []
    var photoAccessAllowed = true
    var importGate: TransferImportGate?
    var checkpointGate: TransferImportGate?
    private var identifiers: [String] = []
    private var drains: [Task<Void, Never>] = []
    private(set) var sender: PeerTransferController!
    private(set) var receiver: PeerTransferController!
    var chunks = 0
    var checkpointAcks = 0
    var receivedBundles = 0
    var importedAck = false
    var readyOffsets: [Int64] = []
    var interrupted = false
    var exerciseRetryPriority = false
    private(set) var offeredBundleIDs: [String] = []
    private var delayedRetry: Frame?

    init(prepareReceiverAsset: (@Sendable (String, Bool) async throws -> PeerPreparedPhotoAsset)? = nil) {
        root = FileManager.default.temporaryDirectory.appendingPathComponent("peer-controller-\(UUID().uuidString)")
        senderDisk = PeerTransferDiskStore(root: root.appendingPathComponent("sender"))
        receiverDisk = PeerTransferDiskStore(root: root.appendingPathComponent("receiver"))
        let bridge = PeerPhotoLibraryBridge(fetchAssets: { _ in [] }, importer: { [weak self] _, date in
            guard let self else { throw CancellationError() }
            return await self.importPhoto(date)
        }, inspector: { _, planned in .init(instances: planned, modificationDateMs: nil) }, writeIndex: { _, _, _ in })
        sender = PeerTransferController(bridge: bridge, disk: senderDisk, authorization: { true })
        receiver = PeerTransferController(bridge: bridge, disk: receiverDisk, authorization: { [weak self] in self?.photoAccessAllowed ?? false },
            prepareAsset: prepareReceiverAsset)
    }

    private func importPhoto(_ date: Date?) async -> String {
        importedDates.append(date)
        let id = "photo-\(importedDates.count)"
        await importGate?.wait()
        return id
    }

    func upload() async throws {
        try await sender.runOutgoing(identifiers: identifiers, allowNetworkAccess: false)
    }

    func connect() {
        sender.connect(send: { [weak self] kind, id, data in
            guard let self else { throw PeerTransferError.disconnected }
            var data = data
            if kind == .transferChunk {
                self.chunks += 1
                if self.exerciseRetryPriority, self.chunks == 1 { data[data.index(before: data.endIndex)] ^= 1 }
            }
            if self.exerciseRetryPriority, kind == .transferRequest {
                let request = try Wire.decode(Wire.Request.self, data)
                if request.operation == .offer {
                    self.offeredBundleIDs.append(request.bundleID)
                    if self.offeredBundleIDs.count == 2 {
                        // Let the next offer reach the receiver before the retry reply reaches the sender.
                        for _ in 0..<100 where self.delayedRetry == nil { try await Task.sleep(for: .milliseconds(10)) }
                        guard self.delayedRetry != nil else { throw PeerTransferError.timedOut }
                    }
                }
            }
            self.receiver.receive(.init(kind: kind, requestID: id, payload: data))
        }, disconnect: { [weak self] in self?.interrupt() })
        receiver.connect(send: { [weak self] kind, id, data in
            guard let self else { throw PeerTransferError.disconnected }
            if kind != .transferReply {
                self.sender.receive(.init(kind: kind, requestID: id, payload: data))
                return
            }
            let reply = try Wire.decode(Wire.Reply.self, data)
            if reply.status == .ready { self.readyOffsets.append(reply.offset) }
            if reply.status == .imported { self.importedAck = true }
            if reply.status == .received { self.receivedBundles += 1 }
            if reply.status == .checkpoint {
                self.checkpointAcks += 1
                await self.checkpointGate?.wait()
            }
            let frame = Frame(kind: kind, requestID: id, payload: data)
            if self.exerciseRetryPriority, reply.status == .retryBundle {
                self.delayedRetry = frame
                return
            }
            self.sender.receive(frame)
            if reply.status == .deferredForRetry, let delayed = self.delayedRetry {
                self.delayedRetry = nil
                self.sender.receive(delayed)
            }
        }, disconnect: { [weak self] in self?.interrupt() })
    }

    func interrupt() {
        interrupted = true
        if let task = sender.disconnect() { drains.append(task) }
        if let task = receiver.disconnect() { drains.append(task) }
    }

    func close() async throws {
        interrupt()
        await checkpointGate?.open()
        await importGate?.open()
        for task in drains { await task.value }
        if FileManager.default.fileExists(atPath: root.path) {
            try FileManager.default.removeItem(at: root)
        }
    }

    @discardableResult
    func seedBatches(count: Int = 1, bytesPerBundle: Int = 4096) async throws -> [Wire.Bundle] {
        let inputs = (0..<count).map { (Data(repeating: UInt8($0 + 1), count: bytesPerBundle), nil as Date?) }
        return try await seedBatches(inputs)
    }

    func seedBatches(_ inputs: [(Data, Date?)]) async throws -> [Wire.Bundle] {
        let jobID = UUID()
        identifiers = inputs.indices.map { "\(jobID)-\($0)" }
        let session = try XCTUnwrap(sender.sessionID)
        let directory = root.appendingPathComponent("sender/outgoing/\(session.uuidString)")
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        var batches: [PeerTransferDiskStore.PreparedBatch] = []
        for (index, input) in inputs.enumerated() {
            let (bytes, date) = input
            let resource = Wire.Resource(role: ResourceTypeCode.photo, slot: 0, hashHex: Wire.digest(bytes),
                fileName: "photo-\(index).jpg", size: Int64(bytes.count), offset: 0)
            let manifest = Wire.Manifest(jobID: jobID, totalItems: inputs.count,
                items: [.init(id: Wire.Item.identifier([resource]), creationDate: date, resources: [resource])],
                byteCount: Int64(bytes.count), sourceStart: index, finalBatch: index + 1 == inputs.count)
            let bundle = try Wire.Bundle(manifest)
            try bytes.write(to: directory.appendingPathComponent(bundle.id + ".bin"))
            batches.append(try .init(bundle: bundle, sourceCount: 1))
        }
        try await senderDisk._testSetOutbox(.init(jobID: jobID, identifiers: identifiers,
            allowNetworkAccess: false, batches: batches), sessionID: session)
        return batches.map(\.bundle)
    }
}
