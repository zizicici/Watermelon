import Combine
import Foundation
import Photos
import UIKit

@MainActor
final class PeerTransferController: ObservableObject {
    typealias Wire = PeerTransferProtocol
    typealias Frame = PeerDeviceProtocol.Frame
    struct Offer {
        let id: UUID
    }
    enum Direction: Equatable { case outgoing, incoming }
    enum RunState {
        case idle, running(Direction), paused(Direction), finished(Direction), failed(Direction, Error)
    }
    struct ProgressSnapshot {
        let direction: Direction?
        let completedItems: Int
        let totalItems: Int
        let status: String
        var byteProgress: ByteProgress? = nil
        var sentItemPosition: Double = 0
    }
    struct ByteProgress: Equatable {
        let attemptID: UUID
        var transferredBytes: Int64 = 0
    }
    enum IncomingEvent {
        case started, progress(ProgressSnapshot), completed(ProgressSnapshot)
        case paused(ProgressSnapshot), stopped, failed(Error)
    }
    var authorizeIncoming: (@MainActor (Offer) async -> Bool)?
    var onIncomingEvent: (@MainActor (IncomingEvent) -> Void)?
    private(set) var state: RunState = .idle { didSet { publishSnapshot() } }
    @Published private(set) var snapshot = ProgressSnapshot(direction: nil,
        completedItems: 0, totalItems: 0, status: "")
    private var direction: Direction? {
        switch state {
        case .idle: nil
        case .running(let value), .paused(let value), .finished(let value), .failed(let value, _): value
        }
    }
    private var isPaused: Bool {
        if case .paused = state { return true }
        return false
    }
    private(set) var available = false
    private(set) var working = false {
        didSet {
            if working && !oldValue {
                previousIdleTimerState = UIApplication.shared.isIdleTimerDisabled
                UIApplication.shared.isIdleTimerDisabled = true
            } else if !working && oldValue, let previousIdleTimerState {
                UIApplication.shared.isIdleTimerDisabled = previousIdleTimerState
                self.previousIdleTimerState = nil
            }
        }
    }
    private(set) var status = "" { didSet { publishSnapshot() } }
    private(set) var completedItems = 0 { didSet { publishSnapshot() } }
    private(set) var totalItems = 0 { didSet { publishSnapshot() } }

    private let bridge: PeerPhotoLibraryBridge
    private let disk: PeerTransferDiskStore
    private let prepareAsset: @Sendable (String, Bool) async throws -> PeerPreparedPhotoAsset
    private let authorization: (@MainActor () async -> Bool)?
    private var previousIdleTimerState: Bool?
    private(set) var sessionID: UUID?
    private var sessionCleanupTask: Task<Void, Never>?
    private var generation = UUID()
    private var sendFrame: ((Frame.Kind, UInt64, Data) async throws -> Void)?
    private var sendFrames: (([Frame]) async throws -> Void)?
    private var closeConnection: (() -> Void)?
    private var nextRequest: UInt64 = 1
    private var lastOfferedJobID: UUID?
    private final class CompletionState {
        var isReady = false
        var needsRetransmission = false
    }
    private struct Pending {
        let continuation: AsyncThrowingStream<Wire.Reply, Error>.Continuation
        let timeout: Task<Void, Never>
        let allowsReceived: Bool
        let completionState: CompletionState?
        var received = false
    }
    private var pending: [UInt64: Pending] = [:]
    private var input: AsyncStream<Frame>.Continuation?
    private var inputTask: Task<Void, Never>?
    private var outgoingTask: Task<Void, Error>?
    private struct ReceivedItem: Hashable {
        let digest0: UInt64
        let digest1: UInt64
        let digest2: UInt64
        let digest3: UInt64
        let creationDateMs: Int64?

        init(_ item: Wire.Item) throws {
            guard let digest = Wire.decodeHash(item.id) else { throw PeerTransferError.invalidManifest }
            (digest0, digest1, digest2, digest3) = digest.withUnsafeBytes {
                ($0.loadUnaligned(fromByteOffset: 0, as: UInt64.self),
                 $0.loadUnaligned(fromByteOffset: 8, as: UInt64.self),
                 $0.loadUnaligned(fromByteOffset: 16, as: UInt64.self),
                 $0.loadUnaligned(fromByteOffset: 24, as: UInt64.self))
            }
            creationDateMs = PeerTransferImportIdentity.normalizedCreationDate(item.creationDate)
        }
    }

    private struct IncomingOffer {
        let bundle: Wire.Bundle
        let items: [ReceivedItem]
    }

    private struct ImportWork {
        let staged: PeerTransferDiskStore.SealedIncoming
        let items: [ReceivedItem]
        let requestID: UInt64
    }
    private var imports: [ImportWork] = []
    private var awaitingRetransmission: Wire.Bundle?
    private var importTask: Task<Void, Never>?
    private var finalBatchOffered = false
    private var finalBatchImported = false
    private var lastSnapshotAt: Double = 0
    private var pendingSnapshot: Task<Void, Never>?
    private var snapshotUpdatesSuspended = false
    private var drainTask: Task<Void, Never>?
    private var localResetTask: Task<Void, Never>?
    private var requestedInterruption: Wire.Interruption = .pause
    private var remoteReset: (reason: Wire.Interruption, task: Task<Void, Never>)?
    private var resetRequest: (id: UInt64, reason: Wire.Interruption)?
    private var consent: CheckedContinuation<Bool, Never>?
    private var incomingAuthorizationTask: Task<Void, Never>?
    // Pause keeps the staging owner while requiring fresh approval on resume.
    private var incomingJobID: UUID?
    private var approvedCount: Int?
    private var receivedItems = Set<ReceivedItem>()
    private var receiving: IncomingOffer?
    private var incomingWindow: (requestID: UInt64, chunkCount: Int)?
    private var byteProgress: ByteProgress?
    private var sentItemPosition = 0.0

    init(bridge: PeerPhotoLibraryBridge, disk: PeerTransferDiskStore, authorization: (@MainActor () async -> Bool)? = nil,
         prepareAsset: (@Sendable (String, Bool) async throws -> PeerPreparedPhotoAsset)? = nil) {
        self.bridge = bridge
        self.disk = disk
        self.authorization = authorization
        self.prepareAsset = prepareAsset ?? { try await bridge.prepareAsset(localIdentifier: $0, allowNetworkAccess: $1) }
    }

    func connect(send: @escaping (Frame.Kind, UInt64, Data) async throws -> Void,
                 sendBatch: (([Frame]) async throws -> Void)? = nil,
                 disconnect: @escaping () -> Void) {
        guard inputTask == nil, outgoingTask == nil, importTask == nil, drainTask == nil, sessionCleanupTask == nil else { disconnect(); return }
        generation = UUID()
        let token = generation
        sessionID = UUID()
        lastOfferedJobID = nil
        sendFrame = send
        sendFrames = sendBatch
        closeConnection = disconnect
        available = true
        byteProgress = nil
        sentItemPosition = 0
        state = .idle
        completedItems = 0
        totalItems = 0
        status = String(localized: "peer.transfer.ready")
        startReader(token: token)

    }

    private func startReader(token: UUID) {
        guard input == nil else { return }
        let stream = AsyncStream<Frame>.makeStream(bufferingPolicy: .bufferingOldest(Wire.windowSize * Wire.maximumInFlightWindows * 2))
        input = stream.continuation
        inputTask = Task { [weak self] in
            for await frame in stream.stream {
                guard let self, self.generation == token, !Task.isCancelled else { break }
                do { try await self.handle(frame, token: token) }
                catch {
                    guard self.generation == token else { break }
                    try? await self.reply(.init(status: .failed, message: error.localizedDescription), to: frame.requestID, token: token)
                    guard self.generation == token else { break }
                    self.state = .failed(.incoming, error)
                    self.closeConnection?()
                    _ = self.disconnect()
                    self.status = error.localizedDescription
                    self.onIncomingEvent?(.failed(error))
                    break
                }
            }
        }
    }

    func receive(_ frame: Frame) {
        guard available else { closeConnection?(); return }
        if frame.kind == .transferReset {
            guard let reason = Wire.Interruption(payload: frame.payload),
                  remoteReset == nil else { closeConnection?(); return }
            acknowledgeRemoteReset(frame.requestID, reason: reason)
            return
        }
        if frame.kind == .transferReply {
            do {
                let value = try Wire.decode(Wire.Reply.self, frame.payload)
                guard var request = pending[frame.requestID] else { return }
                if let resetRequest, resetRequest.id == frame.requestID {
                    guard value.status == .reset else { throw PeerTransferError.invalidManifest }
                    self.resetRequest = nil
                    if resetRequest.reason == requestedInterruption && remoteReset == nil { startReader(token: generation) }
                }
                if value.status == .received {
                    guard request.allowsReceived, !request.received else { throw PeerTransferError.invalidManifest }
                    request.received = true
                    pending[frame.requestID] = request
                    request.continuation.yield(value)
                    return
                }
                if value.status == .retryBundle {
                    guard request.received, let completion = request.completionState,
                          value.offset == 0, value.importedItems == 0 else { throw PeerTransferError.invalidManifest }
                    completion.needsRetransmission = true
                }
                pending.removeValue(forKey: frame.requestID)
                request.timeout.cancel()
                request.completionState?.isReady = true
                if value.status == .failed {
                    request.continuation.finish(throwing: PeerTransferError.remote(value.message ?? PeerTransferError.declined.localizedDescription))
                } else { request.continuation.yield(value); request.continuation.finish() }
            } catch { closeConnection?() }
            return
        }
        guard let input else { return }
        if case .dropped = input.yield(frame) { closeConnection?() }
    }

    @discardableResult
    func disconnect() -> Task<Void, Never>? {
        available = false
        sendFrame = nil
        sendFrames = nil
        closeConnection = nil
        localResetTask?.cancel()
        remoteReset?.task.cancel()
        localResetTask = nil
        remoteReset = nil
        resetRequest = nil
        incomingJobID = nil
        let endedSession = sessionID
        sessionID = nil
        let drain = drainTransfer(error: PeerTransferError.disconnected)
        guard let endedSession else { return sessionCleanupTask ?? drain }
        let cleanup = Task { [weak self, disk] in
            await drain?.value
            await disk.discardSession(endedSession)
            self?.sessionCleanupTask = nil
        }
        sessionCleanupTask = cleanup
        return cleanup
    }

    private func drainTransfer(error: Error) -> Task<Void, Never>? {
        let wasWorking = working
        let wasIncoming = direction == .incoming
        let shouldPause: Bool
        if case .running = state { shouldPause = true } else { shouldPause = false }
        generation = UUID()
        consent?.resume(returning: false)
        consent = nil
        incomingAuthorizationTask?.cancel()
        incomingAuthorizationTask = nil
        input?.finish()
        input = nil
        let reader = inputTask, writer = outgoingTask, importer = importTask
        inputTask = nil
        outgoingTask = nil
        importTask = nil
        imports.removeAll()
        awaitingRetransmission = nil
        outgoingBundles.removeAll()
        finalBatchOffered = false
        finalBatchImported = false
        importer?.cancel()
        reader?.cancel()
        writer?.cancel()
        for request in pending.values {
            request.timeout.cancel()
            request.completionState?.isReady = true
            request.continuation.finish(throwing: error)
        }
        pending.removeAll()
        incomingWindow = nil
        receiving = nil
        approvedCount = nil
        receivedItems.removeAll()
        working = false
        if wasWorking && shouldPause {
            status = String(localized: "peer.transfer.paused")
            state = .paused(wasIncoming ? .incoming : .outgoing)
        }
        guard reader != nil || writer != nil || importer != nil else { return drainTask }
        let task = Task { [weak self, disk] in
            await disk.cancelInputVerification()
            await reader?.value
            _ = try? await writer?.value
            await importer?.value
            await disk.releaseSealedIncoming()
            try? await disk.closeIncoming()
            await disk.closeOutgoing()
            self?.drainTask = nil
            if wasIncoming && shouldPause, let self { self.onIncomingEvent?(.paused(self.snapshot)) }
        }
        drainTask = task
        return task
    }

    func photoAccess() async -> Bool {
        if let authorization { return await authorization() }
        var authorization = PHPhotoLibrary.authorizationStatus(for: .readWrite)
        if authorization == .notDetermined { authorization = await PHPhotoLibrary.requestAuthorization(for: .readWrite) }
        guard authorization == .authorized || authorization == .limited else {
            status = String(localized: "peer.transfer.error.photoAccess")
            return false
        }
        return true
    }

    func runOutgoing(identifiers: [String], allowNetworkAccess: Bool) async throws {
        try Task.checkCancellation()
        guard available, let sessionID else { throw PeerTransferError.disconnected }
        guard !working, outgoingTask == nil, drainTask == nil, localResetTask == nil, remoteReset == nil else { throw PeerTransferError.busy }
        var seen = Set<String>()
        let identifiers = identifiers.filter { seen.insert($0).inserted }
        guard !identifiers.isEmpty else { throw PeerTransferError.missingSelection }
        guard identifiers.count <= Wire.maximumSelectedItems else { throw PeerTransferError.incompatible }
        let token = generation
        working = true
        let task = Task { [self, disk] in
            do {
                _ = try await disk.resumeOutbox(sessionID: sessionID, identifiers: identifiers, allowNetworkAccess: allowNetworkAccess)
                try ensureConnected(token)
            } catch {
                if generation == token {
                    working = false
                    outgoingTask = nil
                }
                throw error
            }
            snapshotUpdatesSuspended = true
            sentItemPosition = 0
            completedItems = 0
            totalItems = identifiers.count
            byteProgress = ByteProgress(attemptID: UUID())
            state = .running(.outgoing)
            status = String(localized: "peer.transfer.preparing")
            snapshotUpdatesSuspended = false
            publishSnapshot()
            do {
                try await sendOutbox(sessionID: sessionID, token: token)
                state = .finished(.outgoing)
                working = false
                outgoingTask = nil
            } catch {
                if generation != token, available, Task.isCancelled { throw CancellationError() }
                if generation == token {
                    let willPause: Bool
                    if case .stagingRetryFailed? = error as? PeerTransferError { willPause = true }
                    else { willPause = error is CancellationError }
                    state = willPause ? .paused(.outgoing) : .failed(.outgoing, error)
                    reportOutgoing(error, token: token)
                    working = false
                    outgoingTask = nil
                }
                throw error
            }
        }
        outgoingTask = task
        do {
            try await withTaskCancellationHandler {
                try await task.value
            } onCancel: {
                Task { @MainActor [weak self] in
                    guard let self, self.generation == token else { return }
                    await self.pauseOutgoing()
                }
            }
        } catch {
            await awaitDrain()
            if Task.isCancelled { throw CancellationError() }
            throw error
        }
    }

    func awaitDrain() async {
        await sessionCleanupTask?.value
        await drainTask?.value
        await localResetTask?.value
        await remoteReset?.task.value
    }

    func pauseOutgoing() async {
        await interruptTransfer(.pause)?.value
    }

    @discardableResult
    func interruptTransfer(_ reason: Wire.Interruption) -> Task<Void, Never>? {
        guard available else { return drainTask }
        if let localResetTask {
            if reason == .stop { requestedInterruption = .stop }
            return localResetTask
        }
        if let remoteReset, remoteReset.reason == .stop || reason == .pause { return remoteReset.task }
        guard working || (isPaused && reason == .stop) else { return remoteReset?.task }
        let stopsOutgoing = outgoingTask != nil || direction == .outgoing
        let incomingJob = !stopsOutgoing && direction == .incoming ? incomingJobID : nil
        let drain = remoteReset?.task ?? drainTransfer(error: CancellationError())
        let token = generation
        requestedInterruption = reason
        let task = Task { [weak self] in
            await drain?.value
            guard let self, self.generation == token else { return }
            defer { if self.generation == token { self.localResetTask = nil } }
            do {
                var reason: Wire.Interruption
                repeat {
                    reason = self.requestedInterruption
                    if reason == .stop {
                        try await self.discardStoppedTransfer(outgoing: stopsOutgoing, incomingJob: incomingJob, token: token)
                    }
                    self.resetRequest = (self.nextRequest, reason)
                    _ = try await self.request(kind: .transferReset, payload: Data([reason.rawValue]), timeout: 1800)
                    try self.ensureConnected(token)
                } while reason != self.requestedInterruption
                if reason == .stop, self.isPaused { self.state = .idle }
                if self.remoteReset == nil { self.startReader(token: token) }
            } catch {
                if self.generation == token { self.closeConnection?() }
            }
        }
        localResetTask = task
        return task
    }

    private func acknowledgeRemoteReset(_ id: UInt64, reason: Wire.Interruption) {
        let stopsJob = reason == .stop && (working || isPaused)
        let stopsOutgoing = outgoingTask != nil || direction == .outgoing
        let incomingJob = !stopsOutgoing && direction == .incoming ? incomingJobID : nil
        let drain = localResetTask == nil ? drainTransfer(error: CancellationError()) : drainTask
        let token = generation
        let task = Task { [weak self] in
            await drain?.value
            guard let self, self.generation == token else { return }
            do {
                if stopsJob {
                    try await self.discardStoppedTransfer(outgoing: stopsOutgoing, incomingJob: incomingJob, token: token)
                    self.state = .idle
                    self.onIncomingEvent?(.stopped)
                }
                if self.localResetTask == nil { self.startReader(token: token) }
                self.remoteReset = nil
                try await self.reply(.init(status: .reset), to: id, token: token)
            } catch {
                if self.generation == token { self.closeConnection?() }
            }
        }
        remoteReset = (reason, task)
    }

    private func discardStoppedTransfer(outgoing: Bool, incomingJob: UUID?, token: UUID) async throws {
        guard let sessionID else { return }
        if outgoing {
            try await disk.discardOutgoing(sessionID: sessionID)
            try ensureConnected(token)
        } else if let incomingJob {
            try await disk.discardIncoming(sessionID: sessionID, jobID: incomingJob)
            try ensureConnected(token)
            if incomingJobID == incomingJob { incomingJobID = nil }
        }
    }

    func discardOutgoing() async throws {
        guard let sessionID else { throw PeerTransferError.disconnected }
        if working || outgoingTask != nil { await pauseOutgoing() }
        await awaitDrain()
        try await disk.discardOutgoing(sessionID: sessionID)
        sentItemPosition = 0
        completedItems = 0
        totalItems = 0
        state = .idle
        status = String(localized: "peer.transfer.ready")
    }

    private struct SentBundle {
        let batch: PeerTransferDiskStore.PreparedBatch
        var manifest: Wire.Manifest { batch.bundle.manifest }
        var completion: AsyncThrowingStream<Wire.Reply, Error>.Iterator?
        let completionState: CompletionState?
        let isRetransmission: Bool
    }
    private var outgoingBundles: [SentBundle] = []

    private func sendOutbox(sessionID: UUID, token: UUID) async throws {
        outgoingBundles.removeAll()
        while true {
            try await retireReadyOutgoing(sessionID: sessionID, token: token)
            while outgoingBundles.count < Wire.maximumInFlightBundles {
                try ensureConnected(token)
                guard let job = await disk.outbox(sessionID: sessionID) else { break }
                totalItems = job.identifiers.count
                completedItems = job.nextIndex
                status = String(localized: "peer.transfer.preparing")
                let offeredIDs = Set(outgoingBundles.map { $0.batch.bundle.id })
                let prepared: PeerTransferDiskStore.PreparedBatch?
                do { prepared = try await disk.prepareBatch(sessionID: sessionID, excluding: offeredIDs, prepareAsset: prepareAsset) }
                catch where !outgoingBundles.isEmpty && PeerTransferDiskStore.isDiskSpaceError(error) {
                    try await retireFirstOutgoing(sessionID: sessionID, token: token)
                    continue
                }
                guard let batch = prepared else { break }
                if outgoingBundles.first?.completionState?.needsRetransmission == true {
                    try await retireReadyOutgoing(sessionID: sessionID, token: token)
                }
                let offered = try await offerBundle(batch, sessionID: sessionID, token: token)
                if offered.status == .deferredForRetry {
                    guard offered.offset == 0, offered.importedItems == 0,
                          !outgoingBundles.isEmpty else { throw PeerTransferError.invalidManifest }
                    try await retireFirstOutgoing(sessionID: sessionID, token: token)
                    continue
                }
                let sent = try await sendBundle(sessionID: sessionID, batch: batch, offered: offered, token: token)
                try ensureConnected(token)
                outgoingBundles.append(sent)
                try await retireReadyOutgoing(sessionID: sessionID, token: token)
            }
            guard !outgoingBundles.isEmpty else { break }
            try await retireFirstOutgoing(sessionID: sessionID, token: token)
        }
        try ensureConnected(token)
        guard await disk.outbox(sessionID: sessionID) == nil else { throw PeerTransferError.invalidManifest }
        status = String(localized: "peer.transfer.completed")
    }

    private func retireReadyOutgoing(sessionID: UUID, token: UUID, canRetransmit: Bool = true) async throws {
        try ensureConnected(token)
        while let first = outgoingBundles.first, first.completion == nil || first.completionState?.isReady == true {
            if first.completionState?.needsRetransmission == true {
                guard !first.isRetransmission else { throw PeerTransferError.stagingRetryFailed }
                if !canRetransmit { return }
            }
            try await retireFirstOutgoing(sessionID: sessionID, token: token)
        }
    }

    private func retireFirstOutgoing(sessionID: UUID, token: UUID) async throws {
        guard let sent = outgoingBundles.first else { return }
        if var completion = sent.completion {
            if sent.completionState?.isReady != true { status = String(localized: "peer.transfer.importingRemote") }
            guard let result = try await completion.next() else { throw PeerTransferError.invalidManifest }
            if result.status == .retryBundle {
                guard !sent.isRetransmission else { throw PeerTransferError.stagingRetryFailed }
                let offered = try await offerBundle(sent.batch, sessionID: sessionID, token: token)
                let retransmitted = try await sendBundle(sessionID: sessionID, batch: sent.batch, offered: offered,
                                                         token: token, isRetransmission: true)
                try ensureConnected(token)
                outgoingBundles[0] = retransmitted
                return
            }
            guard result.status == .imported,
                  result.offset == sent.manifest.byteCount, result.importedItems == sent.manifest.items.count else {
                throw PeerTransferError.invalidManifest
            }
        }
        try ensureConnected(token)
        let next = try await disk.completeOutgoing(sessionID: sessionID, bundleID: sent.batch.bundle.id)
        try ensureConnected(token)
        outgoingBundles.removeFirst()
        completedItems = next?.nextIndex ?? sent.manifest.totalItems
    }

    private func offerBundle(_ batch: PeerTransferDiskStore.PreparedBatch, sessionID: UUID, token: UUID) async throws -> Wire.Reply {
        try ensureConnected(token)
        let manifest = batch.bundle.manifest
        // A resumed job can offer its first bundle again after bytes have already been accepted.
        let firstOffer = manifest.sourceStart == 0 && lastOfferedJobID != manifest.jobID
        lastOfferedJobID = manifest.jobID
        status = String(localized: "peer.transfer.waiting")
        let reply = try await request(kind: .transferRequest,
            payload: batch.offerPayload, timeout: 1800)
        guard reply.status == .rejected else { return reply }
        try ensureConnected(token)
        guard reply.offset == 0, reply.importedItems == 0 else { throw PeerTransferError.invalidManifest }
        let message = reply.message ?? PeerTransferError.declined.localizedDescription
        guard firstOffer else { throw PeerTransferError.remote(message) }
        try await disk.discardOutgoing(sessionID: sessionID)
        try ensureConnected(token)
        throw PeerTransferError.initialOfferRejected(message)
    }

    private func sendBundle(sessionID: UUID, batch: PeerTransferDiskStore.PreparedBatch, offered: Wire.Reply, token: UUID,
                            isRetransmission: Bool = false) async throws -> SentBundle {
        let manifest = batch.bundle.manifest
        guard offered.status == .ready || offered.status == .imported,
              offered.offset >= 0, offered.offset <= manifest.byteCount else { throw PeerTransferError.invalidManifest }
        try ensureConnected(token)
        if isRetransmission, offered.status != .ready || offered.offset != 0 { throw PeerTransferError.invalidManifest }
        if offered.status == .imported {
            guard offered.offset == manifest.byteCount, offered.importedItems == manifest.items.count else {
                throw PeerTransferError.invalidManifest
            }
            sentItemPosition = manifest.sentItemPosition(at: offered.offset)
            return SentBundle(batch: batch, completion: nil, completionState: nil, isRetransmission: false)
        }
        if !isRetransmission { sentItemPosition = manifest.sentItemPosition(at: offered.offset) }
        status = String(localized: "peer.transfer.sending")
        var offset = offered.offset
        var windows: [(end: Int64, replies: AsyncThrowingStream<Wire.Reply, Error>)] = []
        while offset < manifest.byteCount || !windows.isEmpty {
            try ensureConnected(token)
            while offset < manifest.byteCount && windows.count < Wire.maximumInFlightWindows {
                var window: [(Int64, Data)] = []
                for _ in 0..<Wire.windowSize where offset < manifest.byteCount {
                    let count = Int(min(Int64(Wire.chunkBytes), manifest.byteCount - offset))
                    let data = try await disk.outgoingChunk(sessionID: sessionID, bundleID: batch.bundle.id, offset: offset, count: count)
                    window.append((offset, data))
                    offset += Int64(data.count)
                }
                windows.append((offset, try await beginChunkWindow(window, token: token)))
                recordTransferredBytes(window.reduce(0) { $0 + $1.1.count })
            }
            let finished = windows.removeFirst()
            var replies = finished.replies.makeAsyncIterator()
            guard let ack = try await replies.next(), ack.status == .checkpoint,
                  ack.offset == finished.end else {
                throw PeerTransferError.invalidManifest
            }
            try ensureConnected(token)
            sentItemPosition = max(sentItemPosition, manifest.sentItemPosition(at: ack.offset))
            publishSnapshot(throttled: true)
            // The receiver can only write one bundle at a time.
            if !isRetransmission { try await retireReadyOutgoing(sessionID: sessionID, token: token, canRetransmit: false) }
        }
        let completionState = CompletionState()
        let stream = try await beginRequest(kind: .transferRequest,
            payload: Wire.encode(Wire.Request(operation: .finish, manifest: nil, bundleID: batch.bundle.id)), timeout: 1800,
            allowsReceived: true, completionState: completionState)
        var completion = stream.makeAsyncIterator()
        guard let received = try await completion.next(), received.status == .received,
              received.offset == manifest.byteCount, received.importedItems == 0 else { throw PeerTransferError.invalidManifest }
        return SentBundle(batch: batch, completion: completion, completionState: completionState,
                          isRetransmission: isRetransmission)
    }

    private func handle(_ frame: Frame, token: UUID) async throws {
        try ensureConnected(token)
        guard let sessionID else { throw PeerTransferError.disconnected }
        if frame.kind == .transferChunk {
            guard let manifest = receiving?.bundle.manifest, frame.requestID > 0,
                  incomingWindow.map({ $0.requestID == frame.requestID }) ?? true else {
                throw PeerTransferError.invalidManifest
            }
            let (offset, bytes) = try Wire.decodeChunk(frame.payload)
            let written = try await disk.appendIncoming(offset: offset, bytes: bytes)
            try ensureConnected(token)
            recordTransferredBytes(bytes.count)
            let chunkCount = (incomingWindow?.chunkCount ?? 0) + 1
            if chunkCount == Wire.windowSize || written == manifest.byteCount {
                let checkpoint = try await disk.checkpoint()
                try ensureConnected(token)
                incomingWindow = nil
                try await reply(.init(status: .checkpoint, offset: checkpoint), to: frame.requestID, token: token)
            } else {
                incomingWindow = (frame.requestID, chunkCount)
            }
            return
        }
        guard frame.kind == .transferRequest else { throw PeerTransferError.invalidManifest }
        let request = try Wire.decode(Wire.Request.self, frame.payload)
        guard Wire.validHash(request.bundleID) else { throw PeerTransferError.invalidManifest }
        switch request.operation {
        case .offer:
            if shouldDeferOffer(request.bundleID) {
                try await reply(.init(status: .deferredForRetry), to: frame.requestID, token: token)
                return
            }
            let isRetransmission = awaitingRetransmission?.id == request.bundleID
            guard outgoingTask == nil, receiving == nil, isRetransmission || !finalBatchOffered,
                  imports.count < Wire.maximumInFlightBundles else {
                try await reply(.init(status: .rejected, message: PeerTransferError.busy.localizedDescription), to: frame.requestID, token: token)
                return
            }
            guard let manifest = request.manifest else { throw PeerTransferError.invalidManifest }
            let bundle: Wire.Bundle
            if let retry = awaitingRetransmission, isRetransmission {
                guard retry.manifest == manifest else { throw PeerTransferError.invalidManifest }
                bundle = retry
            } else {
                bundle = try Wire.Bundle(manifest, claimedID: request.bundleID)
            }
            if approvedCount != nil, incomingJobID != manifest.jobID {
                try await reply(.init(status: .rejected, message: PeerTransferError.busy.localizedDescription), to: frame.requestID, token: token)
                return
            }
            if approvedCount == nil {
                incomingJobID = manifest.jobID
                working = true
                byteProgress = ByteProgress(attemptID: UUID())
                completedItems = manifest.sourceStart
                totalItems = manifest.totalItems
                state = .running(.incoming)
                let offer = Offer(id: manifest.jobID)
                status = String(localized: "peer.transfer.incoming")
                let accepted: Bool
                if let authorizeIncoming {
                    accepted = await withCheckedContinuation { consent = $0
                        incomingAuthorizationTask = Task { [weak self] in
                            guard !Task.isCancelled else { return }
                            let result = await authorizeIncoming(offer)
                            guard let self, self.generation == token, !Task.isCancelled else { return }
                            self.consent?.resume(returning: result)
                            self.consent = nil
                            self.incomingAuthorizationTask = nil
                        }
                    }
                } else { accepted = false }
                try ensureConnected(token)
                guard accepted else {
                    try await reply(.init(status: .rejected, message: PeerTransferError.declined.localizedDescription), to: frame.requestID, token: token)
                    status = String(localized: "peer.transfer.ready")
                    working = false
                    state = .failed(.incoming, PeerTransferError.declined)
                    onIncomingEvent?(.failed(PeerTransferError.declined))
                    return
                }
                guard await photoAccess() else { throw PeerTransferError.photoAccess }
                try ensureConnected(token)
                approvedCount = manifest.totalItems
                receivedItems.removeAll()
                onIncomingEvent?(.started)
                try ensureConnected(token)
            }
            let items = try manifest.items.map(ReceivedItem.init)
            let queuedItems = Set(imports.lazy.flatMap(\.items))
            guard !imports.contains(where: { $0.staged.bundle.id == bundle.id }) else { throw PeerTransferError.busy }
            let queuedNewCount = queuedItems.count { !receivedItems.contains($0) }
            let newItemCount = items.count {
                !receivedItems.contains($0) && !queuedItems.contains($0)
            }
            guard let approvedCount, approvedCount == manifest.totalItems,
                  receivedItems.count + queuedNewCount <= approvedCount - newItemCount else { throw PeerTransferError.invalidManifest }
            let result: (offset: Int64, imported: Bool)
            do {
                do { result = try await disk.beginIncoming(sessionID: sessionID, bundle: bundle) }
                catch PeerTransferError.diskSpace where importTask != nil {
                    if shouldDeferOffer(request.bundleID) { throw PeerTransferDiskStore.DeferredForRetry() }
                    await importTask?.value
                    try ensureConnected(token)
                    result = try await disk.beginIncoming(sessionID: sessionID, bundle: bundle)
                }
            } catch is PeerTransferDiskStore.DeferredForRetry {
                try await reply(.init(status: .deferredForRetry), to: frame.requestID, token: token)
                return
            }
            try ensureConnected(token)
            if shouldDeferOffer(request.bundleID) {
                if !result.imported { try await disk.closeIncoming() }
                try await reply(.init(status: .deferredForRetry), to: frame.requestID, token: token)
                return
            }
            totalItems = manifest.totalItems
            if isRetransmission {
                guard !result.imported, result.offset == 0 else { throw PeerTransferError.invalidManifest }
            } else { finalBatchOffered = manifest.finalBatch }
            if result.imported {
                receivedItems.formUnion(items)
                completedItems = max(completedItems, manifest.sourceStart + manifest.items.count)
                try await reply(.init(status: .imported, offset: result.offset, importedItems: manifest.items.count), to: frame.requestID, token: token)
                if manifest.finalBatch { finalBatchImported = true }
                finishIncomingIfReady()
            } else {
                receiving = IncomingOffer(bundle: bundle, items: items)
                working = true
                status = String(localized: "peer.transfer.receiving")
                try await reply(.init(status: .ready, offset: result.offset), to: frame.requestID, token: token)
            }
        case .finish:
            guard request.manifest == nil, let offer = receiving, offer.bundle.id == request.bundleID, incomingWindow == nil else {
                throw PeerTransferError.invalidManifest
            }
            let manifest = offer.bundle.manifest
            let bundle = try await disk.sealIncoming(sessionID: sessionID, bundleID: offer.bundle.id)
            try ensureConnected(token)
            receiving = nil
            let work = ImportWork(staged: bundle, items: offer.items, requestID: frame.requestID)
            let isRetransmission = awaitingRetransmission?.id == request.bundleID
            if isRetransmission { imports.insert(work, at: 0) }
            else { imports.append(work) }
            status = String(localized: "peer.transfer.importing")
            try await reply(.init(status: .received, offset: manifest.byteCount), to: frame.requestID, token: token)
            try ensureConnected(token)
            if isRetransmission { awaitingRetransmission = nil }
            startImporting(sessionID: sessionID, token: token)
        }
    }

    private func shouldDeferOffer(_ bundleID: String) -> Bool {
        guard let awaitingRetransmission else { return false }
        return awaitingRetransmission.id != bundleID
    }

    private func startImporting(sessionID: UUID, token: UUID) {
        guard generation == token, available, importTask == nil, awaitingRetransmission == nil else { return }
        importTask = Task { [weak self, disk, bridge] in
            guard let self else { return }
            defer { if self.generation == token { self.importTask = nil } }
            while self.awaitingRetransmission == nil, let work = self.imports.first {
                let manifest = work.staged.bundle.manifest
                do {
                    try self.ensureConnected(token)
                    try await disk.importSealed(sessionID: sessionID, bundle: work.staged, bridge: bridge) { [weak self] count in
                        await self?.recordImportedCount(count, manifest: manifest, token: token)
                    }
                    try self.ensureConnected(token)
                    self.receivedItems.formUnion(work.items)
                    self.completedItems = max(self.completedItems, manifest.sourceStart + manifest.items.count)
                    self.imports.removeFirst()
                    if manifest.finalBatch { self.finalBatchImported = true }
                    self.finishIncomingIfReady()
                    try await self.reply(.init(status: .imported, offset: manifest.byteCount, importedItems: manifest.items.count),
                                         to: work.requestID, token: token)
                } catch is PeerTransferDiskStore.CorruptStaging {
                    guard self.generation == token, !Task.isCancelled else { return }
                    self.awaitingRetransmission = work.staged.bundle
                    self.imports.removeFirst()
                    do { try await self.reply(.init(status: .retryBundle), to: work.requestID, token: token) }
                    catch {
                        if self.generation == token { self.closeConnection?() }
                        return
                    }
                } catch {
                    guard self.generation == token else { return }
                    try? await self.reply(.init(status: .failed, message: error.localizedDescription), to: work.requestID, token: token)
                    guard self.generation == token else { return }
                    self.state = .failed(.incoming, error)
                    self.closeConnection?()
                    _ = self.disconnect()
                    self.status = error.localizedDescription
                    self.onIncomingEvent?(.failed(error))
                    return
                }
            }
        }
    }

    private func finishIncomingIfReady() {
        guard finalBatchImported, receiving == nil, imports.isEmpty, awaitingRetransmission == nil else { return }
        incomingJobID = nil
        approvedCount = nil
        receivedItems.removeAll()
        finalBatchOffered = false
        finalBatchImported = false
        completedItems = totalItems
        working = false
        status = String(localized: "peer.transfer.completed")
        finishIncoming()
    }

    private func publishSnapshot(throttled: Bool = false) {
        guard !snapshotUpdatesSuspended else { return }
        let now = ProcessInfo.processInfo.systemUptime
        let delay = 0.1 - (now - lastSnapshotAt)
        if throttled && delay > 0 {
            if pendingSnapshot == nil {
                pendingSnapshot = Task { [weak self] in
                    do { try await Task.sleep(for: .seconds(delay)) } catch { return }
                    self?.publishSnapshot()
                }
            }
            return
        }
        pendingSnapshot?.cancel()
        pendingSnapshot = nil
        lastSnapshotAt = now
        snapshot = ProgressSnapshot(direction: direction, completedItems: completedItems,
            totalItems: totalItems, status: status, byteProgress: byteProgress,
            sentItemPosition: direction == .outgoing ? max(Double(completedItems), sentItemPosition) : 0)
        if case .running(.incoming) = state { onIncomingEvent?(.progress(snapshot)) }
    }

    private func finishIncoming() {
        state = .finished(.incoming)
        onIncomingEvent?(.completed(snapshot))
    }

    private func recordTransferredBytes(_ count: Int) {
        guard var bytes = byteProgress else { return }
        let (total, overflow) = bytes.transferredBytes.addingReportingOverflow(Int64(count))
        bytes.transferredBytes = overflow ? .max : total
        byteProgress = bytes
        publishSnapshot(throttled: true)
    }

    private func request(kind: Frame.Kind, payload: Data, timeout: Int) async throws -> Wire.Reply {
        let stream = try await beginRequest(kind: kind, payload: payload, timeout: timeout)
        var iterator = stream.makeAsyncIterator()
        guard let reply = try await iterator.next() else { throw PeerTransferError.disconnected }
        return reply
    }

    private func recordImportedCount(_ count: Int, manifest: Wire.Manifest, token: UUID) {
        guard generation == token else { return }
        completedItems = max(completedItems, manifest.sourceStart + min(max(0, count), manifest.items.count))
    }

    private func beginRequest(kind: Frame.Kind, payload: Data, timeout: Int, allowsReceived: Bool = false, completionState: CompletionState? = nil) async throws -> AsyncThrowingStream<Wire.Reply, Error> {
        let (frame, stream) = try registerRequest(kind: kind, payload: payload, timeout: timeout, allowsReceived: allowsReceived, completionState: completionState)
        do { try await send([frame], token: generation) }
        catch { failRequest(frame.requestID, error: error); throw error }
        return stream
    }

    private func beginChunkWindow(_ window: [(Int64, Data)], token: UUID) async throws -> AsyncThrowingStream<Wire.Reply, Error> {
        guard let (firstOffset, firstBytes) = window.first else { throw PeerTransferError.invalidManifest }
        let (first, replies) = try registerRequest(kind: .transferChunk,
            payload: Wire.chunk(offset: firstOffset, bytes: firstBytes), timeout: 60)
        do {
            var frames = [first]
            for (offset, bytes) in window.dropFirst() {
                frames.append(.init(kind: .transferChunk, requestID: first.requestID,
                    payload: try Wire.chunk(offset: offset, bytes: bytes)))
            }
            try await send(frames, token: token)
            return replies
        } catch {
            failRequest(first.requestID, error: error)
            throw error
        }
    }

    private func send(_ frames: [Frame], token: UUID) async throws {
        try ensureConnected(token)
        if let sendFrames { try await sendFrames(frames) }
        else {
            guard let sendFrame else { throw PeerTransferError.disconnected }
            for frame in frames {
                try ensureConnected(token)
                try await sendFrame(frame.kind, frame.requestID, frame.payload)
            }
        }
    }

    private func registerRequest(kind: Frame.Kind, payload: Data, timeout: Int, allowsReceived: Bool = false, completionState: CompletionState? = nil) throws -> (Frame, AsyncThrowingStream<Wire.Reply, Error>) {
        try Task.checkCancellation()
        guard sendFrame != nil, available, nextRequest < UInt64.max else { throw PeerTransferError.disconnected }
        let id = nextRequest
        nextRequest += 1
        let token = generation
        let response = AsyncThrowingStream<Wire.Reply, Error>.makeStream(bufferingPolicy: .bufferingOldest(2))
        response.continuation.onTermination = { [weak self] reason in
            guard case .cancelled = reason else { return }
            Task { @MainActor [weak self] in
                guard let self, self.generation == token else { return }
                self.failRequest(id, error: CancellationError())
            }
        }
        let timer = Task { [weak self] in
            do { try await Task.sleep(for: .seconds(timeout)) } catch { return }
            guard let self, self.generation == token else { return }
            self.failRequest(id, error: PeerTransferError.timedOut)
        }
        pending[id] = Pending(continuation: response.continuation, timeout: timer, allowsReceived: allowsReceived, completionState: completionState)
        return (.init(kind: kind, requestID: id, payload: payload), response.stream)
    }

    private func failRequest(_ id: UInt64, error: Error) {
        guard let request = pending.removeValue(forKey: id) else { return }
        request.timeout.cancel()
        request.completionState?.isReady = true
        request.continuation.finish(throwing: error)
    }
    private func reply(_ value: Wire.Reply, to id: UInt64, token: UUID) async throws {
        try ensureConnected(token)
        guard let sendFrame else { throw PeerTransferError.disconnected }
        try await sendFrame(.transferReply, id, Wire.encode(value))
    }
    private func ensureConnected(_ token: UUID) throws {
        try Task.checkCancellation()
        guard generation == token, available else { throw PeerTransferError.disconnected }
    }
    private func reportOutgoing(_ error: Error, token: UUID) {
        guard generation == token else { return }
        if case .initialOfferRejected? = error as? PeerTransferError {
            status = error.localizedDescription
            return
        }
        closeConnection?()
        status = error is CancellationError ? String(localized: "peer.transfer.paused") : error.localizedDescription
    }
}
