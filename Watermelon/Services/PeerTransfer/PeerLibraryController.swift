import Foundation

@MainActor
final class PeerLibraryController {
    typealias Wire = PeerLibraryProtocol
    typealias Frame = PeerDeviceProtocol.Frame

    struct Provider: Sendable {
        let list: @Sendable (Wire.ListRequest) async throws -> Wire.Page
        let read: @Sendable (Wire.ReadRequest) async throws -> Wire.ReadChunk
        var releaseRead: (@Sendable (UUID) async -> Void)? = nil
        var prepareComparison: (@Sendable ([String]?) async throws -> Void)? = nil
        var requestExport: (@Sendable ([String], Wire.ExportPlan) async throws -> Void)? = nil
        var delete: (@Sendable ([Wire.DeleteTarget]) async throws -> Void)? = nil
        var close: (@Sendable () async -> Void)? = nil
    }
    var provider: Provider?
    var onInvalidated: (() -> Void)?
    var available: Bool { send != nil }
    private var generation = UUID()
    private var nextRequestID: UInt64 = 1
    private var lastIncomingRequestID: UInt64 = 0
    private var send: ((Frame.Kind, UInt64, Data) async throws -> Void)?
    private var closeConnection: (() -> Void)?
    private var drainTask: Task<Void, Never>?
    private struct Pending {
        let request: Wire.Request
        let continuation: CheckedContinuation<Wire.Reply, Error>
        let timeout: Task<Void, Never>
        var deadline: ContinuousClock.Instant
    }
    private var pending: [UInt64: Pending] = [:]
    private struct QueuedSend {
        let kind: Frame.Kind
        let requestID: UInt64
        let payload: Data
        let cancellationFor: UInt64?
        let completion: CheckedContinuation<Void, Error>?
    }
    private var sendQueue: [QueuedSend] = []
    private var activeSend: QueuedSend?
    private var sendTask: Task<Void, Never>?
    private var sendCapacityWaiters: [UUID: CheckedContinuation<Void, Error>] = [:]
    private var waitingReleaseCount = 0
    private var servers: [UInt64: Task<Void, Never>] = [:]
    private var serverReadIDs: [UInt64: UUID] = [:]
    private var readReleases: [UUID: Task<Void, Never>] = [:]
    private struct BusyReply { let requestID: UInt64; let operation: Wire.Operation }
    private var busyReplies: [BusyReply] = []
    private var activeBusyReplyID: UInt64?
    private var busyReplyTask: Task<Void, Never>?
    private var mutator: (id: UInt64, request: Wire.Request)?

    init(provider: Provider? = nil) {
        self.provider = provider
    }

    func connect(send: @escaping (Frame.Kind, UInt64, Data) async throws -> Void,
                 disconnect: @escaping () -> Void) {
        guard drainTask == nil, self.send == nil else { disconnect(); return }
        generation = UUID()
        lastIncomingRequestID = 0
        self.send = send
        closeConnection = disconnect
    }

    func list(_ request: Wire.ListRequest = .init()) async throws -> Wire.Page {
        try request.validate()
        let reply = try await rpc(.init(operation: .list, listing: request))
        guard let page = reply.page else { throw PeerLibraryError.invalidResponse }
        return page
    }
    func read(_ request: Wire.ReadRequest) async throws -> Wire.ReadChunk {
        try request.validate()
        let reply = try await rpc(.init(operation: .read, reading: request))
        guard let chunk = reply.chunk else { throw PeerLibraryError.invalidResponse }
        return chunk
    }
    func releaseRead(_ id: UUID) async throws {
        try Task.checkCancellation()
        guard available, send != nil else { throw PeerLibraryError.disconnected }
        let token = generation
        let payload = try Wire.encode(Wire.Event(releaseReadID: id))
        waitingReleaseCount += 1
        do {
            while true {
                try Task.checkCancellation()
                guard generation == token, available else { throw PeerLibraryError.disconnected }
                if queuedSendCount < Wire.maximumConcurrentRequests { break }
                let key = UUID()
                try await withTaskCancellationHandler {
                    try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
                        sendCapacityWaiters[key] = continuation
                        if Task.isCancelled { cancelSendCapacityWaiter(key) }
                    }
                } onCancel: {
                    Task { @MainActor [weak self] in self?.cancelSendCapacityWaiter(key) }
                }
            }
        } catch {
            if generation == token { waitingReleaseCount -= 1 }
            throw error
        }
        if generation == token { waitingReleaseCount -= 1 }
        try await withCheckedThrowingContinuation { continuation in
            enqueueSend(kind: .libraryChanged, id: 0, payload: payload, token: token, completion: continuation)
        }
    }
    func prepareComparison(handles: [String]? = nil) async throws {
        guard let handles else {
            _ = try await rpc(.init(operation: .prepareComparison))
            return
        }
        let token = generation
        var offset = 0
        while offset < handles.count {
            guard generation == token, available else { throw PeerLibraryError.disconnected }
            var count = min(Wire.maximumMutationHandles, handles.count - offset)
            while true {
                let request = Wire.Request(operation: .prepareComparison, handles: Array(handles[offset..<(offset + count)]))
                do { _ = try Wire.encode(request) }
                catch PeerLibraryError.tooLarge where count > 1 { count /= 2; continue }
                _ = try await rpc(request)
                offset += count
                break
            }
        }
    }

    func requestExport(_ handles: [String], plan: Wire.ExportPlan) async throws {
        try Wire.validateHandles(handles)
        _ = try await rpc(.init(operation: .requestExport, handles: handles, exportPlan: plan))
    }
    func recordExportActivity() {
        let now = ContinuousClock.now
        for id in pending.keys where pending[id]?.request.operation == .requestExport {
            guard var item = pending[id] else { continue }
            item.deadline = now.advanced(by: timeout(for: item.request))
            pending[id] = item
        }
    }
    func delete(_ targets: [Wire.DeleteTarget]) async throws {
        let token = generation
        var offset = 0
        while offset < targets.count {
            try Task.checkCancellation()
            guard generation == token, available else { throw PeerLibraryError.disconnected }
            var count = min(Wire.maximumMutationHandles, targets.count - offset)
            while true {
                let batch = Array(targets[offset..<(offset + count)])
                let request = Wire.Request(operation: .delete, deleteTargets: batch)
                do { _ = try Wire.encode(request) }
                catch PeerLibraryError.tooLarge where count > 1 { count /= 2; continue }
                if try await rpc(request).cancelled == true { throw CancellationError() }
                offset += count
                break
            }
        }
    }
    func invalidate() async throws {
        try await transmit(.libraryChanged, id: 0, payload: Data(), token: generation)
    }

    func receive(_ frame: Frame) async {
        guard available else { return }
        let token = generation
        do {
            switch frame.kind {
            case .libraryReply:
                guard frame.requestID > 0 else { throw PeerLibraryError.invalidResponse }
                guard let item = pending[frame.requestID] else { return }
                let reply = try Wire.decode(Wire.Reply.self, frame.payload)
                try reply.validate(for: item.request)
                if let error = reply.error {
                    finish(frame.requestID, result: .failure(error))
                    return
                }
                finish(frame.requestID, result: .success(reply))
            case .libraryChanged:
                guard frame.requestID == 0 else { throw PeerLibraryError.invalidRequest }
                if frame.payload.isEmpty { onInvalidated?(); return }
                let event = try Wire.decode(Wire.Event.self, frame.payload)
                try event.validate()
                if let id = event.cancelledRequestID {
                    servers[id]?.cancel()
                    busyReplies.removeAll { $0.requestID == id }
                } else if let id = event.releaseReadID {
                    for requestID in serverReadIDs.keys where serverReadIDs[requestID] == id { servers[requestID]?.cancel() }
                    let key = UUID()
                    let release = provider?.releaseRead
                    let task = Task { [weak self] in
                        await release?(id)
                        self?.readReleases[key] = nil
                    }
                    readReleases[key] = task
                    await task.value
                }
            case .libraryRequest:
                guard frame.requestID > lastIncomingRequestID else { throw PeerLibraryError.invalidRequest }
                lastIncomingRequestID = frame.requestID
                let request = try Wire.decode(Wire.Request.self, frame.payload)
                try request.validate()
                guard servers.count < Wire.maximumConcurrentRequests else {
                    rejectBusy(request, id: frame.requestID, token: token)
                    return
                }
                let isMutation = [.prepareComparison, .requestExport, .delete].contains(request.operation)
                var cancelledExport: Task<Void, Never>?
                if isMutation {
                    if let mutator {
                        guard let plan = request.exportPlan, plan == mutator.request.exportPlan,
                              request.handles == mutator.request.handles,
                              let previous = servers[mutator.id], previous.isCancelled else {
                            rejectBusy(request, id: frame.requestID, token: token)
                            return
                        }
                        cancelledExport = previous
                    }
                    mutator = (frame.requestID, request)
                }
                serverReadIDs[frame.requestID] = request.reading?.readID
                servers[frame.requestID] = Task { [weak self] in
                    guard let self else { return }
                    defer {
                        self.servers.removeValue(forKey: frame.requestID)
                        self.serverReadIDs.removeValue(forKey: frame.requestID)
                        if self.mutator?.id == frame.requestID { self.mutator = nil }
                    }
                    await cancelledExport?.value
                    guard self.generation == token, !Task.isCancelled else { return }
                    do {
                        let payload: Data
                        do { payload = try await self.serve(request) }
                        catch {
                            payload = try Wire.encode(Wire.Reply(operation: request.operation,
                                error: error as? PeerLibraryError ?? .failed))
                        }
                        if self.mutator?.id == frame.requestID { self.mutator = nil }
                        guard self.generation == token, !Task.isCancelled else { return }
                        try await self.transmit(.libraryReply, id: frame.requestID, payload: payload, token: token)
                    } catch { if self.generation == token { self.failConnection(error) } }
                }
            default: throw PeerLibraryError.invalidRequest
            }
        } catch { failConnection(error) }
    }

    @discardableResult
    func disconnect() -> Task<Void, Never>? {
        if send == nil, pending.isEmpty, servers.isEmpty, sendTask == nil, sendQueue.isEmpty,
           busyReplies.isEmpty, busyReplyTask == nil, readReleases.isEmpty { return drainTask }
        generation = UUID()
        send = nil
        closeConnection = nil
        let requests = servers.values.map { $0 }
        let releases = Array(readReleases.values)
        let transmissions = [sendTask, busyReplyTask].compactMap { $0 }
        let completions = sendQueue.compactMap(\.completion) + [activeSend?.completion].compactMap { $0 } +
            Array(sendCapacityWaiters.values)
        let cleanup = provider
        for id in Array(pending.keys) { finish(id, result: .failure(PeerLibraryError.disconnected)) }
        for task in requests + transmissions { task.cancel() }
        servers.removeAll()
        serverReadIDs.removeAll()
        readReleases.removeAll()
        sendQueue.removeAll()
        activeSend = nil
        sendTask = nil
        sendCapacityWaiters.removeAll()
        waitingReleaseCount = 0
        for continuation in completions { continuation.resume(throwing: PeerLibraryError.disconnected) }
        busyReplies.removeAll()
        busyReplyTask = nil
        activeBusyReplyID = nil
        mutator = nil
        let task = Task { [weak self] in
            for task in requests + transmissions + releases { await task.value }
            await cleanup?.close?()
            self?.drainTask = nil
        }
        drainTask = task
        return task
    }

    func awaitDrain() async { await drainTask?.value }

    private func rpc(_ request: Wire.Request) async throws -> Wire.Reply {
        try Task.checkCancellation()
        guard send != nil, drainTask == nil else { throw PeerLibraryError.disconnected }
        guard waitingReleaseCount == 0, pending.count + cancellationSendCount < Wire.maximumConcurrentRequests,
              queuedSendCount < Wire.maximumConcurrentRequests, nextRequestID < UInt64.max else {
            throw PeerLibraryError.busy
        }
        try request.validate()
        let payload = try Wire.encode(request)
        let id = nextRequestID
        nextRequestID += 1
        let token = generation
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                guard !Task.isCancelled else { continuation.resume(throwing: CancellationError()); return }
                let deadline = ContinuousClock.now.advanced(by: timeout(for: request))
                let timer = Task { [weak self] in
                    while self?.generation == token, let deadline = self?.pending[id]?.deadline {
                        do { try await ContinuousClock().sleep(until: deadline) } catch { return }
                        guard let self, self.generation == token, let current = self.pending[id] else { return }
                        if ContinuousClock.now >= current.deadline {
                            self.failConnection(PeerLibraryError.timeout)
                            return
                        }
                    }
                }
                pending[id] = .init(request: request, continuation: continuation, timeout: timer, deadline: deadline)
                enqueueSend(kind: .libraryRequest, id: id, payload: payload, token: token)
            }
        } onCancel: {
            Task { @MainActor [weak self] in
                guard let self, self.generation == token else { return }
                self.cancel(id)
            }
        }
    }

    private func timeout(for request: Wire.Request) -> Duration {
        switch request.operation {
        case .list: return .seconds(60)
        case .read:
            if let reading = request.reading, case .original = reading.target, reading.offset == 0 { return .seconds(600) }
            return .seconds(30)
        case .prepareComparison, .requestExport, .delete: return .seconds(1800)
        }
    }

    private func cancel(_ id: UInt64) {
        guard let item = pending[id] else { return }
        if item.request.operation == .delete {
            finish(id, result: .failure(CancellationError()))
            failConnection(CancellationError())
        } else {
            finish(id, result: .failure(CancellationError()))
            if let index = sendQueue.firstIndex(where: { $0.kind == .libraryRequest && $0.requestID == id }) {
                sendQueue.remove(at: index)
                wakeSendCapacityWaiters()
                return
            }
            do { enqueueSend(kind: .libraryChanged, id: 0,
                payload: try Wire.encode(Wire.Event(cancelledRequestID: id)), token: generation, cancellationFor: id) }
            catch { failConnection(error) }
        }
    }

    private var queuedSendCount: Int { sendQueue.count + (activeSend == nil ? 0 : 1) }
    private var cancellationSendCount: Int {
        sendQueue.filter { $0.cancellationFor != nil }.count + (activeSend?.cancellationFor == nil ? 0 : 1)
    }

    private func enqueueSend(kind: Frame.Kind, id: UInt64, payload: Data, token: UUID,
                             cancellationFor: UInt64? = nil, completion: CheckedContinuation<Void, Error>? = nil) {
        sendQueue.append(.init(kind: kind, requestID: id, payload: payload,
            cancellationFor: cancellationFor, completion: completion))
        guard sendTask == nil else { return }
        sendTask = Task { [weak self] in
            guard let self else { return }
            defer {
                if self.generation == token { self.activeSend = nil; self.sendTask = nil }
            }
            while self.generation == token, !Task.isCancelled, !self.sendQueue.isEmpty {
                let next = self.sendQueue.removeFirst()
                self.activeSend = next
                do { try await self.transmit(next.kind, id: next.requestID, payload: next.payload, token: token) }
                catch {
                    if self.generation == token { self.failConnection(error) }
                    return
                }
                if self.generation == token {
                    self.activeSend = nil
                    next.completion?.resume()
                    self.wakeSendCapacityWaiters()
                }
            }
        }
    }

    private func cancelSendCapacityWaiter(_ id: UUID) {
        sendCapacityWaiters.removeValue(forKey: id)?.resume(throwing: CancellationError())
    }

    private func wakeSendCapacityWaiters() {
        guard queuedSendCount < Wire.maximumConcurrentRequests else { return }
        let waiters = Array(sendCapacityWaiters.values)
        sendCapacityWaiters.removeAll()
        for waiter in waiters { waiter.resume() }
    }

    private func finish(_ id: UInt64, result: Result<Wire.Reply, Error>) {
        guard let item = pending.removeValue(forKey: id) else { return }
        item.timeout.cancel()
        item.continuation.resume(with: result)
    }
    private func transmit(_ kind: Frame.Kind, id: UInt64, payload: Data, token: UUID) async throws {
        try Task.checkCancellation()
        guard generation == token, let send else { throw PeerLibraryError.disconnected }
        try await send(kind, id, payload)
    }
    private func failConnection(_ error: Error) {
        for id in Array(pending.keys) { finish(id, result: .failure(error)) }
        let close = closeConnection
        _ = disconnect()
        close?()
    }
    private func rejectBusy(_ request: Wire.Request, id: UInt64, token: UUID) {
        guard busyReplies.count + (activeBusyReplyID == nil ? 0 : 1) < Wire.maximumConcurrentRequests else {
            failConnection(PeerLibraryError.busy)
            return
        }
        busyReplies.append(.init(requestID: id, operation: request.operation))
        guard busyReplyTask == nil else { return }
        busyReplyTask = Task { [weak self] in
            guard let self else { return }
            defer {
                if self.generation == token { self.activeBusyReplyID = nil; self.busyReplyTask = nil }
            }
            while self.generation == token, !Task.isCancelled, !self.busyReplies.isEmpty {
                let reply = self.busyReplies.removeFirst()
                self.activeBusyReplyID = reply.requestID
                do { try await self.transmit(.libraryReply, id: reply.requestID,
                    payload: Wire.encode(Wire.Reply(operation: reply.operation, error: .busy)), token: token) }
                catch { if self.generation == token { self.failConnection(error) }; return }
                if self.generation == token { self.activeBusyReplyID = nil }
            }
        }
    }

    private func serve(_ request: Wire.Request) async throws -> Data {
        guard let provider else { throw PeerLibraryError.unavailable }
        let reply: Wire.Reply
        switch request.operation {
        case .list:
            guard var listing = request.listing else { throw PeerLibraryError.invalidRequest }
            while true {
                try Task.checkCancellation()
                let page = try await provider.list(listing)
                let count = page.assets.count + (page.removedHandles?.count ?? 0)
                do {
                    return try await Self.encodePage(page, for: listing)
                } catch PeerLibraryError.tooLarge where count > 1 { listing.limit = count / 2 }
            }
        case .read:
            guard let reading = request.reading else { throw PeerLibraryError.invalidRequest }
            let chunk = try await provider.read(reading)
            try Task.checkCancellation()
            try chunk.validate(for: reading)
            reply = .init(operation: .read, chunk: chunk)
        case .prepareComparison:
            guard let prepare = provider.prepareComparison else { throw PeerLibraryError.denied }
            try await prepare(request.handles)
            try Task.checkCancellation()
            reply = .init(operation: .prepareComparison)
        case .requestExport:
            guard let callback = provider.requestExport, let handles = request.handles, let plan = request.exportPlan else { throw PeerLibraryError.denied }
            try await callback(handles, plan)
            try Task.checkCancellation()
            reply = .init(operation: .requestExport)
        case .delete:
            guard let callback = provider.delete, let targets = request.deleteTargets else { throw PeerLibraryError.denied }
            do { try await callback(targets) }
            catch is CancellationError where !Task.isCancelled {
                return try Wire.encode(Wire.Reply(operation: .delete, cancelled: true))
            }
            try Task.checkCancellation()
            reply = .init(operation: .delete)
        }
        return try Wire.encode(reply)
    }

    @concurrent private static func encodePage(_ page: Wire.Page, for request: Wire.ListRequest) async throws -> Data {
        try Task.checkCancellation()
        try page.validate(for: request)
        return try Wire.encode(Wire.Reply(operation: .list, page: page))
    }
}
