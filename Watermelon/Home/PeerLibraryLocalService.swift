import Foundation
import MoreKit
@preconcurrency import Photos
import UIKit

actor PeerLibraryLocalService {
    typealias Wire = PeerLibraryProtocol
    struct AssetUpdate: Sendable {
        let revision: UUID
        let isFull: Bool
        let assets: [Wire.Asset]
        var removed: Set<String> = []
        var photoChangedIDs: Set<String> = []
    }

    private struct Snapshot: Sendable {
        let epoch = UUID()
        var generation: UUID
        var sourceRevision: UUID
        var assets: [String: Wire.Asset]
        private var version: UInt64 = 0
        private var historyFloor: UInt64 = 0
        private var changes: [String: UInt64] = [:]
        var revision: String { "\(epoch.uuidString):\(version)" }

        init(generation: UUID, sourceRevision: UUID, assets: [String: Wire.Asset]) {
            self.generation = generation
            self.sourceRevision = sourceRevision
            self.assets = assets
        }

        mutating func apply(_ update: AssetUpdate, generation: UUID) {
            self.generation = generation
            sourceRevision = update.revision
            var touched = Set<String>()
            for asset in update.assets where assets[asset.handle] != asset || update.photoChangedIDs.contains(asset.handle) {
                assets[asset.handle] = asset
                touched.insert(asset.handle)
            }
            for handle in update.removed where assets.removeValue(forKey: handle) != nil { touched.insert(handle) }
            guard !touched.isEmpty else { return }
            version &+= 1
            for handle in touched { changes[handle] = version }
            if changes.count > 8_192 {
                let expired = changes.sorted { $0.value < $1.value }.prefix(changes.count - 4_096)
                for (handle, lastChange) in expired {
                    historyFloor = max(historyFloor, lastChange)
                    changes[handle] = nil
                }
            }
        }

        func changedHandles(since base: String) -> [String]? {
            let parts = base.split(separator: ":")
            guard parts.count == 2, parts[0] == epoch.uuidString,
                  let revision = UInt64(parts[1]), (historyFloor...version).contains(revision) else { return nil }
            return changes.compactMap { $0.value > revision ? $0.key : nil }.sorted()
        }

        func asset(for handle: String) -> Wire.Asset? { assets[handle] }
    }

    struct AssetState: Sendable {
        let modificationDateMs: Int64?
        var creationDateMs: Int64? = nil
    }

    private let loadAssets: @Sendable (UUID?) async throws -> AssetUpdate
    private let onCatalogClosed: (@Sendable () -> Void)?
    private let inspectAssets: @Sendable (Set<String>) async -> [String: AssetState]
    private let hasPhotoAccess: @Sendable () -> Bool
    private let fetchAssets: PeerPhotoLibraryBridge.FetchAssets
    private let prepareOriginal: @Sendable (Wire.Asset) async throws -> PeerPreparedPhotoAsset
    private let prepareComparison: @MainActor @Sendable ([String]?) async throws -> Void
    private let export: @MainActor @Sendable ([String], Wire.ExportPlan) async throws -> Void
    private let remove: @MainActor @Sendable ([Wire.DeleteTarget]) async throws -> Void
    private var snapshot: Snapshot?
    private var fullListing: (revision: String, handles: [String])?
    private var deltaListing: (revision: String, base: String, handles: [String])?
    private struct SnapshotLoad: Sendable {
        let id: UUID
        let task: Task<AssetUpdate, Error>
    }
    private var snapshotTask: SnapshotLoad?
    private var snapshotWaiters: [UUID: (loadID: UUID, continuation: CheckedContinuation<Snapshot, Error>)] = [:]
    private var catalogGeneration = UUID()
    private var generation = UUID()
    private var prepared: [String: PeerPreparedPhotoAsset] = [:]
    private struct Preparation {
        let id: UUID
        let task: Task<PeerPreparedPhotoAsset, Error>
    }
    private struct ReadLease {
        let key: String
        let revision: String
        let asset: Wire.Asset
        let target: Wire.ReadTarget
        var nextOffset: Int64
        var reading = false
    }
    private var preparations: [String: Preparation] = [:]
    private var leases: [UUID: ReadLease] = [:]
    private var releasedReadIDs: [UUID] = []
    private var idlePrepared: [String] = []
    private var thumbnails: [String: Data] = [:]

    init(bridge: PeerPhotoLibraryBridge,
         loadAssets: @escaping @Sendable (UUID?) async throws -> AssetUpdate,
         fetchAssets: @escaping PeerPhotoLibraryBridge.FetchAssets,
         prepareComparison: @escaping @MainActor @Sendable ([String]?) async throws -> Void = { _ in throw PeerLibraryError.denied },
         export: @escaping @MainActor @Sendable ([String], Wire.ExportPlan) async throws -> Void,
         remove: @escaping @MainActor @Sendable ([Wire.DeleteTarget]) async throws -> Void,
         inspectAssets: (@Sendable (Set<String>) async -> [String: AssetState])? = nil,
         onCatalogClosed: (@Sendable () -> Void)? = nil,
         hasPhotoAccess: @escaping @Sendable () -> Bool = {
             let status = PHPhotoLibrary.authorizationStatus(for: .readWrite)
             return status == .authorized || status == .limited
         }) {
        self.prepareOriginal = { item in
            try await Self.exportOriginal(item: item, bridge: bridge, fetchAssets: fetchAssets)
        }
        self.loadAssets = loadAssets
        self.onCatalogClosed = onCatalogClosed
        self.inspectAssets = inspectAssets ?? { handles in
            Dictionary(uniqueKeysWithValues: await fetchAssets(handles).map {
                ($0.localIdentifier, AssetState(modificationDateMs: LibraryCreationDate.optionalMilliseconds($0.modificationDate),
                    creationDateMs: LibraryCreationDate.optionalMilliseconds($0.creationDate)))
            })
        }
        self.hasPhotoAccess = hasPhotoAccess
        self.fetchAssets = fetchAssets
        self.prepareComparison = prepareComparison
        self.export = export
        self.remove = remove
    }

    nonisolated var provider: PeerLibraryController.Provider {
        .init(list: { [self] in try await list($0) }, read: { [self] in try await read($0) },
            releaseRead: { [self] in await releaseRead($0) },
            prepareComparison: { [self] handles in
                try await requireAccess()
                if let handles { try await validate(handles) }
                try await prepareComparison(handles)
                await invalidate()
            },
            requestExport: { [self] handles, plan in try await validate(handles); try await export(handles, plan) },
            delete: { [self] targets in
                try await validate(targets.map(\.handle), deleteTargets: targets)
                try await remove(targets)
            },
            close: { [self] in await close() })
    }

    func invalidate() async {
        catalogGeneration = UUID()
        thumbnails.removeAll()
        _ = discardIdlePrepared()
        guard hasPhotoAccess() else { await close(); return }
        let token = generation
        let handles = Set(leases.values.map { $0.asset.handle })
        guard !handles.isEmpty else { return }
        let visible = await inspectAssets(handles)
        guard generation == token else { return }
        guard hasPhotoAccess() else { await close(); return }
        let revoked = leases.filter { handles.contains($0.value.asset.handle) && visible[$0.value.asset.handle] == nil }
        for (id, _) in revoked { releaseRead(id) }
        for key in Set(revoked.values.map(\.key)) where !leases.values.contains(where: { $0.key == key }) {
            prepared.removeValue(forKey: key)?.removeTemporaryFiles()
            idlePrepared.removeAll { $0 == key }
        }
    }

    private func requireAccess() async throws {
        guard hasPhotoAccess() else { await close(); throw PeerLibraryError.denied }
    }

    private func loadSnapshot() async throws -> Snapshot {
        try Task.checkCancellation()
        try await requireAccess()
        if let snapshot, snapshot.generation == catalogGeneration { return snapshot }
        let load = snapshotTask ?? startSnapshotLoad()
        let waiterID = UUID()
        let result: Snapshot = try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Snapshot, Error>) in
                snapshotWaiters[waiterID] = (load.id, continuation)
                if Task.isCancelled { cancelSnapshotWaiter(waiterID) }
            }
        } onCancel: {
            Task { await self.cancelSnapshotWaiter(waiterID) }
        }
        try Task.checkCancellation()
        try await requireAccess()
        return result
    }

    private func startSnapshotLoad() -> SnapshotLoad {
        let token = catalogGeneration
        let baseRevision = snapshot?.sourceRevision
        let task = Task { [loadAssets] in
            try await Self.loadUpdate(since: baseRevision, loadAssets: loadAssets)
        }
        let load = SnapshotLoad(id: UUID(), task: task)
        snapshotTask = load
        Task {
            let update = await task.result
            let result: Result<Snapshot, Error>
            if snapshotTask?.id == load.id {
                snapshotTask = nil
                result = Result {
                    guard hasPhotoAccess() else { throw PeerLibraryError.denied }
                    let update = try update.get()
                    if update.isFull {
                        snapshot = .init(generation: token, sourceRevision: update.revision,
                            assets: Dictionary(uniqueKeysWithValues: update.assets.map { ($0.handle, $0) }))
                    } else {
                        guard snapshot?.sourceRevision == baseRevision, snapshot != nil else { throw PeerLibraryError.stale }
                        snapshot?.apply(update, generation: token)
                    }
                    guard let snapshot else { throw PeerLibraryError.stale }
                    if fullListing?.revision != snapshot.revision { fullListing = nil }
                    if deltaListing?.revision != snapshot.revision { deltaListing = nil }
                    return snapshot
                }
            } else { result = .failure(CancellationError()) }
            let ids = snapshotWaiters.compactMap { $0.value.loadID == load.id ? $0.key : nil }
            for id in ids { snapshotWaiters.removeValue(forKey: id)?.continuation.resume(with: result) }
        }
        return load
    }

    @concurrent private static func loadUpdate(since revision: UUID?,
        loadAssets: @Sendable (UUID?) async throws -> AssetUpdate) async throws -> AssetUpdate {
        let update = try await loadAssets(revision)
        var handles = update.removed
        for asset in update.assets {
            try Task.checkCancellation()
            try asset.validate()
            guard handles.insert(asset.handle).inserted else { throw PeerLibraryError.invalidResponse }
        }
        return update
    }

    private func cancelSnapshotWaiter(_ id: UUID) {
        guard let waiter = snapshotWaiters.removeValue(forKey: id) else { return }
        if !snapshotWaiters.values.contains(where: { $0.loadID == waiter.loadID }), snapshotTask?.id == waiter.loadID {
            snapshotTask?.task.cancel()
            snapshotTask = nil
        }
        waiter.continuation.resume(throwing: CancellationError())
    }

    private func cancelSnapshotLoad(error: Error) {
        snapshotTask?.task.cancel()
        snapshotTask = nil
        let waiters = snapshotWaiters.values.map(\.continuation)
        snapshotWaiters.removeAll()
        for waiter in waiters { waiter.resume(throwing: error) }
    }

    private func list(_ request: Wire.ListRequest) async throws -> Wire.Page {
        try await requireAccess()
        let token = generation
        let current: Snapshot
        if request.cursor == nil { current = try await loadSnapshot() }
        // An invalidation must leave the advertised revision available to in-flight pagination.
        else if let snapshot { current = snapshot }
        else { throw PeerLibraryError.stale }
        try Task.checkCancellation()
        guard token == generation else { throw PeerLibraryError.disconnected }
        if let revision = request.expectedRevision, revision != current.revision { throw PeerLibraryError.stale }
        let handles: [String]
        let baseRevision: String?
        if let base = request.sinceRevision, let changed = deltaHandles(in: current, since: base) {
            handles = changed
            baseRevision = base
        } else {
            if fullListing?.revision != current.revision { fullListing = (current.revision, current.assets.keys.sorted()) }
            handles = fullListing?.handles ?? []
            baseRevision = nil
        }
        let offset = request.cursor.flatMap(Int.init) ?? 0
        guard offset >= 0, offset <= handles.count,
              request.cursor == nil || String(offset) == request.cursor else { throw PeerLibraryError.invalidRequest }
        var page = Wire.Page(revision: current.revision, assets: [],
            baseRevision: baseRevision, removedHandles: baseRevision.map { _ in [] })
        var resourceCount = 0
        var end = offset
        while end < handles.count, end - offset < request.limit {
            let handle = handles[end]
            let asset = current.asset(for: handle)
            let nextResourceCount = resourceCount + (asset?.resources.count ?? 0)
            guard nextResourceCount <= Wire.maximumResourcesPerPage else { break }
            if let asset { page.assets.append(asset) }
            else { page.removedHandles?.append(handle) }
            resourceCount = nextResourceCount
            end += 1
        }
        guard end > offset || offset == handles.count else { throw PeerLibraryError.tooLarge }
        if current.generation != catalogGeneration {
            let handles = Set(page.assets.map(\.handle))
            let visible = await inspectAssets(handles)
            try Task.checkCancellation()
            guard token == generation else { throw PeerLibraryError.disconnected }
            try await requireAccess()
            guard handles.isSubset(of: visible.keys) else { throw PeerLibraryError.stale }
        }
        page.nextCursor = end < handles.count ? String(end) : nil
        return page
    }

    private func deltaHandles(in snapshot: Snapshot, since base: String) -> [String]? {
        let revision = snapshot.revision
        if let deltaListing, deltaListing.revision == revision, deltaListing.base == base { return deltaListing.handles }
        guard let handles = snapshot.changedHandles(since: base) else { return nil }
        deltaListing = (revision, base, handles)
        return handles
    }

    private func validate(_ handles: [String], deleteTargets: [Wire.DeleteTarget] = []) async throws {
        try Wire.validateHandles(handles)
        try await requireAccess()
        let token = generation
        let expected = Dictionary(uniqueKeysWithValues: handles.compactMap { handle in
            snapshot?.asset(for: handle).map { (handle, AssetState(modificationDateMs: $0.modificationDateMs)) }
        })
        let actual = await inspectAssets(Set(handles))
        try Task.checkCancellation()
        guard generation == token else { throw PeerLibraryError.disconnected }
        try await requireAccess()
        guard handles.allSatisfy({ actual[$0] != nil }) else { throw PeerLibraryError.notFound }
        for handle in handles {
            if let item = expected[handle], actual[handle]?.modificationDateMs != item.modificationDateMs {
                throw PeerLibraryError.stale
            }
        }
        guard deleteTargets.allSatisfy({ target in
            guard let state = actual[target.handle] else { return false }
            return target.matches(creationDateMs: state.creationDateMs, modificationDateMs: state.modificationDateMs)
        }) else { throw PeerLibraryError.stale }
    }

    private func read(_ request: Wire.ReadRequest) async throws -> Wire.ReadChunk {
        try await requireAccess()
        let item: Wire.Asset
        let revision: String
        if let id = request.readID, let lease = leases[id] {
            guard lease.revision == request.expectedRevision, lease.asset.handle == request.handle,
                  lease.target == request.target, lease.nextOffset == request.offset else { throw PeerLibraryError.invalidRequest }
            item = lease.asset
            revision = lease.revision
        } else {
            let current = try await loadSnapshot()
            guard current.generation == catalogGeneration, request.expectedRevision == current.revision else { throw PeerLibraryError.stale }
            guard let found = current.asset(for: request.handle) else { throw PeerLibraryError.notFound }
            item = found
            revision = current.revision
        }
        let token = generation
        let catalogToken = catalogGeneration
        let key = revision + ":" + request.handle
        switch request.target {
        case .thumbnail:
            let data: Data
            if let cached = thumbnails[key] { data = cached }
            else {
                guard let asset = await fetchAssets([request.handle]).first,
                      LibraryCreationDate.optionalMilliseconds(asset.modificationDate) == item.modificationDateMs else {
                    throw PeerLibraryError.stale
                }
                guard let image = await PhotoKitImageLoader.thumbnail(for: asset, allowNetworkAccess: false),
                      let encoded = image.jpegData(compressionQuality: 0.85) else { throw PeerLibraryError.unavailable }
                try Task.checkCancellation()
                guard token == generation,
                      let actual = await fetchAssets([request.handle]).first,
                      LibraryCreationDate.optionalMilliseconds(actual.modificationDate) == item.modificationDateMs else {
                    throw PeerLibraryError.stale
                }
                guard token == generation, catalogToken == catalogGeneration else { throw PeerLibraryError.stale }
                data = encoded
                if thumbnails.count >= 128 { thumbnails.removeAll(keepingCapacity: true) }
                thumbnails[key] = data
            }
            guard request.offset <= data.count else { throw PeerLibraryError.invalidRequest }
            let offset = Int(request.offset)
            let bytes = data.subdata(in: offset..<min(data.count, offset + request.count))
            return .init(revision: revision, offset: request.offset, totalBytes: Int64(data.count), bytes: bytes,
                         hashHex: PeerTransferProtocol.digest(data))
        case .original(let role, let slot):
            guard let id = request.readID, !releasedReadIDs.contains(id) else { throw PeerLibraryError.stale }
            guard item.resources.contains(where: { $0.role == role && $0.slot == slot }) else { throw PeerLibraryError.notFound }
            if let lease = leases[id] {
                guard lease.key == key, lease.target == request.target, lease.nextOffset == request.offset else {
                    throw PeerLibraryError.invalidRequest
                }
                guard !lease.reading else { throw PeerLibraryError.busy }
            } else {
                guard leases.count < Wire.maximumReadLeases else { throw PeerLibraryError.busy }
                let actual = await inspectAssets([request.handle])
                try Task.checkCancellation()
                guard generation == token, catalogGeneration == catalogToken else { throw PeerLibraryError.stale }
                try await requireAccess()
                guard let actual = actual[request.handle] else { throw PeerLibraryError.notFound }
                guard actual.modificationDateMs == item.modificationDateMs else { throw PeerLibraryError.stale }
                guard !releasedReadIDs.contains(id) else { throw PeerLibraryError.stale }
                guard leases[id] == nil, leases.count < Wire.maximumReadLeases else { throw PeerLibraryError.busy }
                leases[id] = ReadLease(key: key, revision: revision, asset: item, target: request.target, nextOffset: request.offset)
            }
            leases[id]?.reading = true
            idlePrepared.removeAll { $0 == key }
            do {
                let asset = try await withTaskCancellationHandler {
                    try await prepare(key: key, item: item)
                } onCancel: { Task { await self.releaseRead(id) } }
                try Task.checkCancellation()
                try await requireAccess()
                guard generation == token, leases[id]?.key == key else { throw PeerLibraryError.stale }
                guard let resource = asset.resources.first(where: { $0.role == role && $0.slot == slot }),
                      request.offset <= resource.size else { throw PeerLibraryError.invalidRequest }
                let handle = try FileHandle(forReadingFrom: resource.fileURL)
                defer { try? handle.close() }
                try handle.seek(toOffset: UInt64(request.offset))
                let data = try handle.read(upToCount: request.count) ?? Data()
                let nextOffset = request.offset + Int64(data.count)
                guard !data.isEmpty || nextOffset == resource.size else { throw PeerLibraryError.integrity }
                if nextOffset == resource.size { releaseRead(id) }
                else {
                    leases[id]?.nextOffset = nextOffset
                    leases[id]?.reading = false
                }
                return .init(revision: revision, offset: request.offset, totalBytes: resource.size,
                             bytes: data, hashHex: resource.hashHex)
            } catch {
                releaseRead(id)
                throw error
            }
        }
    }

    private func prepare(key: String, item: Wire.Asset) async throws -> PeerPreparedPhotoAsset {
        if let asset = prepared[key] { return asset }
        if let preparation = preparations[key] {
            if preparation.task.isCancelled {
                let token = generation
                _ = try? await preparation.task.value
                try Task.checkCancellation()
                guard generation == token else { throw PeerLibraryError.stale }
                return try await prepare(key: key, item: item)
            }
            return try await preparation.task.value
        }
        guard preparations.count < Wire.maximumReadLeases else { throw PeerLibraryError.busy }
        let token = generation
        let id = UUID()
        let task = Task { [self] in
            defer { if preparations[key]?.id == id { preparations[key] = nil } }
            let asset: PeerPreparedPhotoAsset
            do { asset = try await prepareOriginal(item) }
            catch {
                try Task.checkCancellation()
                guard generation == token, preparations[key]?.id == id,
                      leases.values.contains(where: { $0.key == key }) else { throw CancellationError() }
                guard PeerTransferDiskStore.isDiskSpaceError(error), discardIdlePrepared() else { throw error }
                asset = try await prepareOriginal(item)
            }
            do {
                try Task.checkCancellation()
                guard generation == token, preparations[key]?.id == id,
                      leases.values.contains(where: { $0.key == key }) else { throw CancellationError() }
                prepared[key] = asset
                return asset
            } catch { asset.removeTemporaryFiles(); throw error }
        }
        preparations[key] = Preparation(id: id, task: task)
        return try await task.value
    }

    private func discardIdlePrepared() -> Bool {
        let idle = idlePrepared
        idlePrepared.removeAll()
        var discarded = false
        for key in idle where !leases.values.contains(where: { $0.key == key }) {
            if let asset = prepared.removeValue(forKey: key) {
                asset.removeTemporaryFiles()
                discarded = true
            }
        }
        return discarded
    }

    private func releaseRead(_ id: UUID) {
        if !releasedReadIDs.contains(id) {
            releasedReadIDs.append(id)
            if releasedReadIDs.count > 256 { releasedReadIDs.removeFirst() }
        }
        guard let lease = leases.removeValue(forKey: id), !leases.values.contains(where: { $0.key == lease.key }) else { return }
        preparations[lease.key]?.task.cancel()
        if prepared[lease.key] != nil {
            idlePrepared.removeAll { $0 == lease.key }
            idlePrepared.append(lease.key)
        }
        while idlePrepared.count > 2 {
            prepared.removeValue(forKey: idlePrepared.removeFirst())?.removeTemporaryFiles()
        }
    }

    private static func exportOriginal(item: Wire.Asset, bridge: PeerPhotoLibraryBridge,
                                       fetchAssets: PeerPhotoLibraryBridge.FetchAssets) async throws -> PeerPreparedPhotoAsset {
        guard let asset = await fetchAssets([item.handle]).first,
              LibraryCreationDate.optionalMilliseconds(asset.modificationDate) == item.modificationDateMs else {
            throw PeerLibraryError.stale
        }
        let result = try await bridge.prepareAsset(localIdentifier: item.handle,
            allowNetworkAccess: ICloudPhotoBackupMode.getValue().allowsNetworkAccess)
        do {
            try Task.checkCancellation()
            guard let actual = await fetchAssets([item.handle]).first,
                  LibraryCreationDate.optionalMilliseconds(actual.modificationDate) == item.modificationDateMs else {
                throw PeerLibraryError.stale
            }
            for expected in item.resources {
                guard let resource = result.resources.first(where: { $0.role == expected.role && $0.slot == expected.slot }),
                      expected.hashHex.map({ $0 == resource.hashHex }) ?? true,
                      expected.size.map({ $0 == resource.size }) ?? true else { throw PeerLibraryError.integrity }
            }
            return result
        } catch { result.removeTemporaryFiles(); throw error }
    }

    private func close() async {
        if snapshot != nil || snapshotTask != nil { onCatalogClosed?() }
        generation = UUID()
        catalogGeneration = UUID()
        cancelSnapshotLoad(error: PeerLibraryError.disconnected)
        let tasks = preparations.values.map(\.task)
        let assets = Array(prepared.values)
        prepared.removeAll()
        preparations.removeAll()
        leases.removeAll()
        releasedReadIDs.removeAll()
        idlePrepared.removeAll()
        thumbnails.removeAll()
        snapshot = nil
        fullListing = nil
        deltaListing = nil
        for task in tasks { task.cancel() }
        for task in tasks { if let value = try? await task.value { value.removeTemporaryFiles() } }
        for asset in assets { asset.removeTemporaryFiles() }
    }
}
