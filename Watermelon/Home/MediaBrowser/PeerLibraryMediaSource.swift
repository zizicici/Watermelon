import AVFoundation
import CryptoKit
import Foundation
import ImageIO
import MoreKit
import ObjectiveC
@preconcurrency import Photos
import UIKit

actor PeerLibraryMaterializer {
    typealias Wire = PeerLibraryProtocol
    typealias Reader = @Sendable (Wire.ReadRequest) async throws -> Wire.ReadChunk
    struct File: Sendable { let url: URL; let isTemporary: Bool }

    fileprivate struct LiveResourceIdentity: Hashable, Sendable {
        let role: Int
        let slot: Int
        let name: String
        let size: Int64?
        let hash: String?

        init(_ resource: Wire.Resource) {
            role = resource.role
            slot = resource.slot
            name = resource.originalName
            size = resource.size
            hash = resource.hashHex
        }
    }

    fileprivate struct LivePairIdentity: Hashable, Sendable {
        let handle: String
        let revision: String?
        let photo: LiveResourceIdentity
        let video: LiveResourceIdentity
    }

    fileprivate final class LivePhotoFiles: Sendable {
        let photo: URL
        let video: URL
        private let directory: URL

        init(photo: URL, video: URL, directory: URL) {
            self.photo = photo
            self.video = video
            self.directory = directory
        }

        deinit {
            let directory = directory
            Task.detached(priority: .utility) { try? FileManager.default.removeItem(at: directory) }
        }
    }

    private struct LivePhotoRequest {
        let id: UUID
        let task: Task<LivePhotoFiles, Error>
        var waiters: Set<UUID> = []
    }

    private struct LivePhotoReference {
        weak var files: LivePhotoFiles?
    }

    private let read: Reader
    private let releaseRead: @Sendable (UUID) async -> Void
    private let cache: OriginalPhotoCache
    private let cacheLimit: @Sendable () -> Int64?
    let directory: URL
    private var temporary = Set<URL>()
    private var tasks: [UUID: Task<File, Error>] = [:]
    private var thumbnailTasks: [UUID: Task<Data, Error>] = [:]
    private var livePhotoRequests: [LivePairIdentity: LivePhotoRequest] = [:]
    private var activeLivePhotos: [LivePairIdentity: LivePhotoReference] = [:]
    private let requestGate = AsyncSemaphore(value: 3)
    private var closed = false

    init(read: @escaping Reader, releaseRead: @escaping @Sendable (UUID) async -> Void = { _ in },
         cache: OriginalPhotoCache = .shared, directory: URL? = nil,
         cacheLimit: @escaping @Sendable () -> Int64? = { OriginalPhotoCacheSizeLimit.getValue().maxBytes }) {
        self.read = read
        self.releaseRead = releaseRead
        self.cache = cache
        self.directory = directory ?? FileManager.default.temporaryDirectory.appendingPathComponent("PeerLibrary-\(UUID().uuidString)")
        self.cacheLimit = cacheLimit
    }

    func original(asset: Wire.Asset, resource: Wire.Resource, revision: String,
                  maxCacheEntryBytes: Int64? = nil) async throws -> File {
        guard !closed else { throw CancellationError() }
        let id = UUID()
        let task = Task { [self] in
            guard await requestGate.wait() else { throw CancellationError() }
            defer { requestGate.signal() }
            try Task.checkCancellation()
            return try await download(asset: asset, resource: resource, revision: revision, maxCacheEntryBytes: maxCacheEntryBytes)
        }
        tasks[id] = task
        defer { tasks[id] = nil }
        return try await withTaskCancellationHandler { try await task.value } onCancel: { task.cancel() }
    }

    fileprivate func activeLivePhoto(for identity: LivePairIdentity) -> LivePhotoFiles? {
        activeLivePhotos[identity]?.files
    }

    fileprivate func livePhotoFiles(asset: Wire.Asset, photo: Wire.Resource, video: Wire.Resource,
                                    revision: String, identity: LivePairIdentity) async throws -> LivePhotoFiles {
        try Task.checkCancellation()
        guard !closed else { throw CancellationError() }
        if let files = activeLivePhoto(for: identity) { return files }

        var request: LivePhotoRequest
        if let running = livePhotoRequests[identity] {
            if running.task.isCancelled {
                _ = try? await running.task.value
                return try await livePhotoFiles(asset: asset, photo: photo, video: video, revision: revision, identity: identity)
            }
            request = running
        } else {
            activeLivePhotos = activeLivePhotos.filter { $0.value.files != nil }
            let id = UUID()
            let task = Task {
                defer { if livePhotoRequests[identity]?.id == id { livePhotoRequests[identity] = nil } }
                let files = try await prepareLivePhoto(asset: asset, photo: photo, video: video, revision: revision)
                try Task.checkCancellation()
                guard !closed, livePhotoRequests[identity]?.id == id else { throw CancellationError() }
                activeLivePhotos[identity] = LivePhotoReference(files: files)
                return files
            }
            request = LivePhotoRequest(id: id, task: task)
        }
        let waiter = UUID()
        request.waiters.insert(waiter)
        livePhotoRequests[identity] = request
        let id = request.id
        let task = request.task
        return try await withTaskCancellationHandler {
            let files = try await task.value
            try Task.checkCancellation()
            return files
        } onCancel: {
            Task { await self.cancelLivePhotoWaiter(waiter, identity: identity, requestID: id) }
        }
    }

    private func cancelLivePhotoWaiter(_ waiter: UUID, identity: LivePairIdentity, requestID: UUID) {
        guard var request = livePhotoRequests[identity], request.id == requestID,
              request.waiters.remove(waiter) != nil else { return }
        if request.waiters.isEmpty { request.task.cancel() }
        livePhotoRequests[identity] = request
    }

    private func prepareLivePhoto(asset: Wire.Asset, photo: Wire.Resource, video: Wire.Resource,
                                  revision: String) async throws -> LivePhotoFiles {
        let still = try await original(asset: asset, resource: photo, revision: revision)
        defer { if still.isTemporary { release(still.url) } }
        let movie = try await original(asset: asset, resource: video, revision: revision,
            maxCacheEntryBytes: OriginalPhotoCache.videoCacheMaxEntryBytes)
        defer { if movie.isTemporary { release(movie.url) } }
        try Task.checkCancellation()
        guard !closed else { throw CancellationError() }
        // A playing Live Photo can outlive the materializer's working directory.
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent("PeerLibrary-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: false)
        let photoURL = directory.appendingPathComponent(still.url.lastPathComponent)
        let videoURL = directory.appendingPathComponent(movie.url.lastPathComponent)
        do {
            try stageLivePhotoFile(still, at: photoURL)
            try stageLivePhotoFile(movie, at: videoURL)
            return LivePhotoFiles(photo: photoURL, video: videoURL, directory: directory)
        } catch {
            try? FileManager.default.removeItem(at: directory)
            throw error
        }
    }

    private func stageLivePhotoFile(_ file: File, at destination: URL) throws {
        if file.isTemporary {
            try FileManager.default.moveItem(at: file.url, to: destination)
        } else {
            try Self.linkOrCopy(file.url, to: destination)
        }
    }

    private func download(asset: Wire.Asset, resource: Wire.Resource, revision: String,
                          maxCacheEntryBytes: Int64?) async throws -> File {
        try Task.checkCancellation()
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let cap = cacheLimit()
        if let cap, let hit = try cachedFile(resource: resource, cap: cap, maxCacheEntryBytes: maxCacheEntryBytes) {
            return hit
        }
        let readID = UUID()
        let result: File
        do {
            result = try await downloadOriginal(asset: asset, resource: resource, revision: revision,
                readID: readID, cap: cap, maxCacheEntryBytes: maxCacheEntryBytes)
        } catch {
            await Task.detached { [releaseRead] in await releaseRead(readID) }.value
            throw error
        }
        await Task.detached { [releaseRead] in await releaseRead(readID) }.value
        do { try Task.checkCancellation() }
        catch { release(result.url); throw error }
        return result
    }

    private func cachedFile(resource: Wire.Resource, cap: Int64, maxCacheEntryBytes: Int64?) throws -> File? {
        guard let expected = resource.hashHex, let source = cache.url(forKey: Self.cacheKey(expected)),
              let size = Self.fileSize(source), size <= cap, maxCacheEntryBytes.map({ size <= $0 }) ?? true else { return nil }
        let url = temporaryURL(originalName: resource.originalName)
        var keep = false
        defer { if !keep { try? FileManager.default.removeItem(at: url) } }
        do { try Self.linkOrCopy(source, to: url) }
        catch { return nil }
        guard try Self.digest(url) == expected, resource.size.map({ Self.fileSize(url) == $0 }) ?? true else {
            cache.remove(forKey: Self.cacheKey(expected))
            return nil
        }
        temporary.insert(url)
        keep = true
        return .init(url: url, isTemporary: true)
    }

    private func downloadOriginal(asset: Wire.Asset, resource: Wire.Resource, revision: String, readID: UUID,
                                  cap: Int64?, maxCacheEntryBytes: Int64?) async throws -> File {
        if let size = resource.size {
            guard size <= Wire.maximumResourceBytes else { throw PeerLibraryError.tooLarge }
            try PeerTransferDiskStore.requireSpace(at: directory, bytes: size)
        }
        let url = temporaryURL(originalName: resource.originalName)
        FileManager.default.createFile(atPath: url.path, contents: nil)
        let file = try FileHandle(forWritingTo: url)
        var keep = false
        defer { try? file.close(); if !keep { try? FileManager.default.removeItem(at: url) } }
        var offset: Int64 = 0
        var total: Int64?
        var expectedHash: String?
        var digest = SHA256()
        repeat {
            try Task.checkCancellation()
            let request = Wire.ReadRequest(handle: asset.handle, target: .original(role: resource.role, slot: resource.slot),
                expectedRevision: revision, offset: offset, count: Wire.chunkBytes, readID: readID)
            let chunk = try await read(request)
            try chunk.validate(for: request)
            guard let hash = chunk.hashHex else { throw PeerLibraryError.integrity }
            if let total, total != chunk.totalBytes { throw PeerLibraryError.integrity }
            if let expectedHash, expectedHash != hash { throw PeerLibraryError.integrity }
            if let expected = resource.hashHex, expected != hash { throw PeerLibraryError.integrity }
            if let expected = resource.size, expected != chunk.totalBytes { throw PeerLibraryError.integrity }
            if total == nil { try PeerTransferDiskStore.requireSpace(at: directory, bytes: chunk.totalBytes) }
            total = chunk.totalBytes
            expectedHash = hash
            try file.write(contentsOf: chunk.bytes)
            digest.update(data: chunk.bytes)
            offset += Int64(chunk.bytes.count)
        } while offset < (total ?? 0)
        try Task.checkCancellation()
        let actual = Data(digest.finalize()).hexString
        guard actual == expectedHash, offset == total else { throw PeerLibraryError.integrity }
        try file.close()
        if let cap, cap >= offset, maxCacheEntryBytes.map({ offset <= $0 }) ?? true {
            try cacheOriginal(at: url, hash: actual, size: offset, cap: cap)
        }
        try Task.checkCancellation()
        temporary.insert(url)
        keep = true
        return .init(url: url, isTemporary: true)
    }

    private func cacheOriginal(at url: URL, hash: String, size: Int64, cap: Int64) throws {
        let staging = directory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: staging) }
        do { try Self.linkOrCopy(url, to: staging) }
        catch { return }
        let key = Self.cacheKey(hash)
        if let stored = cache.store(movingFrom: staging, forKey: key), !stored.storedIncoming {
            let matches: Bool
            do { matches = try Self.digest(stored.url) == hash && Self.fileSize(stored.url) == size }
            catch is CancellationError { throw CancellationError() }
            catch { matches = false }
            if !matches {
                cache.remove(forKey: key)
                _ = cache.store(movingFrom: staging, forKey: key)
            }
        }
        try Task.checkCancellation()
        cache.enforceCap(maxBytes: cap)
    }

    private func temporaryURL(originalName: String) -> URL {
        let rawSuffix = (originalName as NSString).pathExtension
        let suffix = rawSuffix.utf8.count <= 32 ? rawSuffix : "bin"
        return directory.appendingPathComponent(UUID().uuidString).appendingPathExtension(suffix.isEmpty ? "bin" : suffix)
    }

    private static func linkOrCopy(_ source: URL, to destination: URL) throws {
        do { try FileManager.default.linkItem(at: source, to: destination) }
        catch {
            try PeerTransferDiskStore.requireSpace(at: destination.deletingLastPathComponent(), bytes: fileSize(source) ?? 0)
            try FileManager.default.copyItem(at: source, to: destination)
        }
    }

    func thumbnail(handle: String, revision: String) async throws -> Data {
        guard !closed else { throw CancellationError() }
        let id = UUID()
        let task = Task { [self] in
            guard await requestGate.wait() else { throw CancellationError() }
            defer { requestGate.signal() }
            try Task.checkCancellation()
            return try await downloadThumbnail(handle: handle, revision: revision)
        }
        thumbnailTasks[id] = task
        defer { thumbnailTasks[id] = nil }
        return try await withTaskCancellationHandler { try await task.value } onCancel: { task.cancel() }
    }
    private func downloadThumbnail(handle: String, revision: String) async throws -> Data {
        var data = Data()
        var offset: Int64 = 0
        var total: Int64?
        var hash: String?
        repeat {
            try Task.checkCancellation()
            let request = Wire.ReadRequest(handle: handle, target: .thumbnail, expectedRevision: revision, offset: offset, count: Wire.chunkBytes)
            let chunk = try await read(request)
            try chunk.validate(for: request)
            guard let expected = chunk.hashHex, total.map({ $0 == chunk.totalBytes }) ?? true,
                  hash.map({ $0 == expected }) ?? true else { throw PeerLibraryError.integrity }
            total = chunk.totalBytes
            hash = expected
            data.append(chunk.bytes)
            offset += Int64(chunk.bytes.count)
        } while offset < (total ?? 0)
        guard PeerTransferProtocol.digest(data) == hash else { throw PeerLibraryError.integrity }
        return data
    }

    func track(_ url: URL) { temporary.insert(url) }
    func release(_ url: URL) { temporary.remove(url); try? FileManager.default.removeItem(at: url) }
    func cancelAndDrain() async {
        closed = true
        let running = Array(tasks.values)
        let thumbnailReads = Array(thumbnailTasks.values)
        let liveReads = livePhotoRequests.values.map(\.task)
        for task in liveReads { task.cancel() }
        for task in running { task.cancel() }
        for task in thumbnailReads { task.cancel() }
        for task in running { _ = try? await task.value }
        for task in thumbnailReads { _ = try? await task.value }
        for task in liveReads { _ = try? await task.value }
    }
    func close() async {
        await cancelAndDrain()
        for url in temporary { try? FileManager.default.removeItem(at: url) }
        temporary.removeAll()
        try? FileManager.default.removeItem(at: directory)
    }
    static func cacheKey(_ hash: String) -> String { hash + "-peer" }
    private static func fileSize(_ url: URL) -> Int64? {
        (try? url.resourceValues(forKeys: [.fileSizeKey]))?.fileSize.map(Int64.init)
    }
    private static func digest(_ url: URL) throws -> String {
        let file = try FileHandle(forReadingFrom: url)
        defer { try? file.close() }
        var digest = SHA256()
        while true {
            try Task.checkCancellation()
            let finished = try autoreleasepool {
                let bytes = try file.read(upToCount: 1024 * 1024) ?? Data()
                if bytes.isEmpty { return true }
                digest.update(data: bytes)
                return false
            }
            if finished { break }
        }
        return Data(digest.finalize()).hexString
    }
}

final class PeerLibraryMediaSource: RemoteLibraryMediaSource, @unchecked Sendable {
    typealias Wire = PeerLibraryProtocol
    private typealias LivePairIdentity = PeerLibraryMaterializer.LivePairIdentity
    let mode: MediaBrowserMode = .remote
    private let catalog: PeerLibraryCatalog
    private let fetchAssets: PeerPhotoLibraryBridge.FetchAssets
    private let localHandles: @Sendable (Set<Data>, MonthGroupingTimeZonePreference) async -> [LibraryMonthKey: [Data: String]]
    private let localHandle: @Sendable (MediaBrowserItem, MonthGroupingTimeZonePreference) -> String?
    private let materializer: PeerLibraryMaterializer
    private let thumbnails = NSCache<NSString, UIImage>()
    @MainActor private static var livePhotoFilesKey: UInt8 = 0
    private struct ProjectedSection: Sendable {
        let revision: UUID
        let localHandles: [Data: String]
        let section: MediaBrowserSection
    }
    private let projectionLock = NSLock()
    private var projectionCache: (revision: UInt64, sections: [LibraryMonthKey: ProjectedSection])?

    init(catalog: PeerLibraryCatalog, library: PeerLibraryController,
         fetchAssets: @escaping PeerPhotoLibraryBridge.FetchAssets,
         localHandles: @escaping @Sendable (Set<Data>, MonthGroupingTimeZonePreference) async -> [LibraryMonthKey: [Data: String]] = { _, _ in [:] },
         currentLocalHandle: @escaping @Sendable (MediaBrowserItem, MonthGroupingTimeZonePreference) -> String? = { _, _ in nil },
         originalCache: OriginalPhotoCache = .shared) {
        self.catalog = catalog
        self.fetchAssets = fetchAssets
        self.localHandles = localHandles
        self.localHandle = currentLocalHandle
        materializer = .init(read: { try await library.read($0) },
            releaseRead: { try? await library.releaseRead($0) }, cache: originalCache)
        thumbnails.countLimit = 128
        thumbnails.totalCostLimit = 32 * 1024 * 1024
    }

    func load() async -> MediaBrowserLoadResult {
        guard let view = catalog.currentView() else { return .stale }
        return await load(view, fingerprints: nil)
    }
    @concurrent private func load(_ view: PeerLibraryCatalog.View, fingerprints: Set<Data>?) async -> MediaBrowserLoadResult {
        guard !Task.isCancelled else { return .cancelled }
        let handles = await localHandles(fingerprints ?? view.fingerprints, view.monthGroupingTimeZone)
        guard !Task.isCancelled else { return .cancelled }
        let previous = projectionLock.withLock { projectionCache?.sections ?? [:] }
        guard let projection = Self.projectSections(view: view, owner: catalog.owner, localHandles: handles,
            reusing: previous, shouldCancel: { Task.isCancelled }), !Task.isCancelled else { return .cancelled }
        let revision = view.snapshot.revision
        projectionLock.withLock {
            if projectionCache.map({ $0.revision <= revision }) ?? true {
                projectionCache = (revision, projection.cache)
            }
        }
        return .loaded(.init(sections: projection.sections, isCurrent: { [catalog] in
            catalog.isCurrent(revision: revision)
        }))
    }
    @concurrent func prepareForMerge() async -> RemoteMediaPreparation {
        guard !Task.isCancelled else { return .cancelled }
        guard let view = catalog.currentView() else { return .stale }
        let fingerprints = view.fingerprints
        return .ready(.init(fingerprints: fingerprints, fingerprintsByMonth: view.monthPresence.fingerprintsByMonth,
            monthGroupingTimeZone: view.monthGroupingTimeZone, load: { [self] in await load(view, fingerprints: fingerprints) }))
    }
    static func project(view: PeerLibraryCatalog.View, owner: String, localHandles: [LibraryMonthKey: [Data: String]],
                        shouldCancel: () -> Bool = { false }) -> MediaBrowserContent {
        guard let projection = projectSections(view: view, owner: owner, localHandles: localHandles, reusing: [:],
            shouldCancel: shouldCancel) else { return .empty }
        return .init(sections: projection.sections)
    }

    private static func projectSections(view: PeerLibraryCatalog.View, owner: String,
                                        localHandles: [LibraryMonthKey: [Data: String]],
                                        reusing previous: [LibraryMonthKey: ProjectedSection], shouldCancel: () -> Bool)
        -> (sections: [MediaBrowserSection], cache: [LibraryMonthKey: ProjectedSection])? {
        var sections: [MediaBrowserSection] = []
        var cache: [LibraryMonthKey: ProjectedSection] = [:]
        for month in view.browserMonths {
            guard !shouldCancel(), let revision = view.browserMonthRevision(month) else { return nil }
            let handles = localHandles[month] ?? [:]
            let projection: ProjectedSection
            if let old = previous[month], old.revision == revision, old.localHandles == handles {
                projection = old
            } else {
                guard let section = projectMonth(month, in: view, owner: owner, localHandles: handles,
                    shouldCancel: shouldCancel) else { return nil }
                projection = .init(revision: revision, localHandles: handles, section: section)
            }
            sections.append(projection.section)
            cache[month] = projection
        }
        return (sections, cache)
    }

    private static func projectMonth(_ month: LibraryMonthKey, in view: PeerLibraryCatalog.View, owner: String,
                                     localHandles: [Data: String], shouldCancel: () -> Bool) -> MediaBrowserSection? {
        var items: [MediaBrowserItem] = []
        for asset in view.browserAssets(in: month) {
            guard !shouldCancel() else { return nil }
            let date = LibraryCreationDate.normalized(milliseconds: asset.creationDateMs)
            let photo = preferred(asset.resources, roles: ResourceRole.photoSidePriority)
            let video = preferred(asset.resources, roles: ResourceRole.videoSidePriority)
            let fingerprint = PeerLibraryCatalog.digest(asset.fingerprintHex)
            let kind: AlbumMediaKind = asset.mediaKind == .video ? .video : (asset.mediaKind == .livePhoto ? .livePhoto : .photo)
            let reference = RemoteMediaReference(fingerprint: fingerprint, photoRelativePath: photo?.originalName,
                videoRelativePath: video?.originalName, photoContentHash: PeerLibraryCatalog.digest(photo?.hashHex),
                videoContentHash: PeerLibraryCatalog.digest(video?.hashHex), storageMonth: month,
                isIncomplete: asset.mediaKind == .livePhoto && !asset.resources.isEmpty && (photo == nil || video == nil),
                libraryOwner: owner, libraryHandle: asset.handle, libraryAssetRevision: view.assetRevision(for: asset.handle),
                libraryAssetCreationDateMs: asset.creationDateMs, libraryAssetModificationDateMs: asset.modificationDateMs)
            let item = MediaBrowserItem(kind: kind, creationDateMs: date.milliseconds,
                localIdentifier: fingerprint.flatMap { localHandles[$0] }, remote: reference, fileSize: PeerLibraryCatalog.size(asset))
            items.append(item)
        }
        items.sort {
            $0.creationDateMs == $1.creationDateMs ? $0.id < $1.id : $0.creationDateMs > $1.creationDateMs
        }
        return .init(month: month, items: items)
    }
    func currentLocalHandle(for item: MediaBrowserItem) -> String? {
        guard catalog.isCurrent, let view = catalog.view() else { return nil }
        return localHandle(item, view.monthGroupingTimeZone)
    }

    @concurrent private func localAsset(_ item: MediaBrowserItem) async -> PHAsset? {
        guard !Task.isCancelled else { return nil }
        guard let id = currentLocalHandle(for: item) else { return nil }
        let asset = await fetchAssets([id]).first
        guard !Task.isCancelled, currentLocalHandle(for: item) == id else { return nil }
        return asset
    }
    private func entry(_ item: MediaBrowserItem) -> (PeerLibraryCatalog.View, Wire.Asset)? {
        guard catalog.isCurrent, let view = catalog.view(),
              let asset = Self.resolveAsset(for: item, view: view, owner: catalog.owner) else { return nil }
        return (view, asset)
    }
    static func resolveAsset(for item: MediaBrowserItem, view: PeerLibraryCatalog.View, owner: String) -> Wire.Asset? {
        switch item.backing {
        case .local(let local, _):
            guard let fingerprint = local.fingerprint else { return nil }
            return view.handles(for: fingerprint, inMonthOf: item.creationDateMs).first.flatMap { view.asset(for: $0) }
        case .remote(let remote, _):
            guard remote.libraryOwner == owner, let handle = remote.libraryHandle,
                  let asset = view.asset(for: handle),
                  asset.creationDateMs == nil || LibraryCreationDate.normalized(milliseconds: asset.creationDateMs).milliseconds == item.creationDateMs,
                  PeerLibraryCatalog.digest(asset.fingerprintHex) == item.fingerprint,
                  item.fingerprint != nil || remote.libraryAssetRevision == view.assetRevision(for: handle) else { return nil }
            return asset
        }
    }
    @concurrent func thumbnail(for item: MediaBrowserItem) async -> UIImage? {
        if let asset = await localAsset(item), let image = await PhotoKitImageLoader.thumbnail(for: asset, allowNetworkAccess: false) { return image }
        guard let (view, asset) = entry(item), let assetRevision = view.assetRevision(for: asset.handle) else { return nil }
        let key = (assetRevision + ":" + asset.handle) as NSString
        if let image = thumbnails.object(forKey: key) { return image }
        guard let data = try? await materializer.thumbnail(handle: asset.handle, revision: view.wireRevision),
              !Task.isCancelled, let result = Self.decodeThumbnail(data) else { return nil }
        let cost = result.cgImage.map { $0.bytesPerRow * $0.height } ?? data.count
        thumbnails.setObject(result, forKey: key, cost: cost)
        return result
    }
    private static func decodeThumbnail(_ data: Data) -> UIImage? {
        guard let source = CGImageSourceCreateWithData(data as CFData, [kCGImageSourceShouldCache: false] as CFDictionary),
              let image = CGImageSourceCreateThumbnailAtIndex(source, 0, [kCGImageSourceCreateThumbnailFromImageAlways: true,
                kCGImageSourceThumbnailMaxPixelSize: ThumbnailSizing.maximumLongSide,
                kCGImageSourceCreateThumbnailWithTransform: true] as CFDictionary) else { return nil }
        return UIImage(cgImage: image)
    }
    @concurrent func photoImage(for item: MediaBrowserItem) async -> UIImage? {
        guard !Task.isCancelled else { return nil }
        if let (view, asset) = entry(item),
           let pair = Self.livePairResources(asset, revision: view.wireRevision),
           let files = await materializer.activeLivePhoto(for: pair.identity) {
            return withExtendedLifetime(files) {
                RemoteThumbnailService.downsampledImage(at: files.photo, maxPixel: MediaDisplay.maxPixel)
            }
        }
        if let asset = await localAsset(item) {
            let options = PHImageRequestOptions()
            options.isNetworkAccessAllowed = false
            options.version = .current
            options.deliveryMode = .highQualityFormat
            if let image = await PhotoKitImageLoader.requestImage(for: asset,
                targetSize: CGSize(width: MediaDisplay.maxPixel, height: MediaDisplay.maxPixel), contentMode: .aspectFit, options: options) { return image }
        }
        guard let file = await original(item, roles: ResourceRole.photoSidePriority) else { return nil }
        defer { if file.isTemporary { Task { await materializer.release(file.url) } } }
        return RemoteThumbnailService.downsampledImage(at: file.url, maxPixel: MediaDisplay.maxPixel)
    }
    private func original(_ item: MediaBrowserItem, roles: [Int]) async -> PeerLibraryMaterializer.File? {
        guard let (view, asset) = entry(item), let resource = Self.preferred(asset.resources, roles: roles) else { return nil }
        return try? await materializer.original(asset: asset, resource: resource, revision: view.wireRevision,
            maxCacheEntryBytes: ResourceRole.isVideoSide(resource.role) ? OriginalPhotoCache.videoCacheMaxEntryBytes : nil)
    }
    func video(for item: MediaBrowserItem) async -> MaterializedVideo? {
        if let asset = await localAsset(item) {
            let options = PHVideoRequestOptions()
            options.isNetworkAccessAllowed = false
            options.version = .current
            if let video = await PhotoKitImageLoader.requestVideoAsset(for: asset, options: options) as? AVURLAsset {
                return .init(url: video.url, isTemporary: false)
            }
        }
        guard let file = await original(item, roles: ResourceRole.videoSidePriority) else { return nil }
        guard let (_, asset) = entry(item), let resource = Self.preferred(asset.resources, roles: ResourceRole.videoSidePriority) else {
            await materializer.release(file.url)
            return nil
        }
        let ready = ImportReadyFile.make(url: file.url, type: .video, isTemporary: file.isTemporary, extensionFrom: resource.originalName)
        if ready.isTemporary { await materializer.track(ready.url) }
        return .init(url: ready.url, isTemporary: ready.isTemporary)
    }
    func livePhoto(for item: MediaBrowserItem, targetSize: CGSize) async -> PHLivePhoto? {
        if let asset = await localAsset(item) {
            let options = PHLivePhotoRequestOptions()
            options.isNetworkAccessAllowed = false
            options.version = .current
            if let live = await PhotoKitImageLoader.requestLivePhoto(for: asset, targetSize: targetSize,
                contentMode: .aspectFit, options: options) { return live }
        }
        guard let (view, asset) = entry(item),
              let pair = Self.livePairResources(asset, revision: view.wireRevision),
              let files = try? await materializer.livePhotoFiles(asset: asset, photo: pair.photo, video: pair.video,
                  revision: view.wireRevision, identity: pair.identity),
              !Task.isCancelled,
              let live = await PhotoKitImageLoader.requestLivePhoto(resourceFileURLs: [files.photo, files.video],
                  placeholderImage: nil, targetSize: targetSize, contentMode: .aspectFit) else { return nil }
        await Self.retainFiles(files, for: live)
        return live
    }
    private static func livePairResources(_ asset: Wire.Asset, revision: String)
        -> (identity: LivePairIdentity, photo: Wire.Resource, video: Wire.Resource)? {
        guard let photo = preferred(asset.resources, roles: ResourceRole.photoSidePriority),
              let video = preferred(asset.resources, roles: ResourceRole.pairedVideoRoles) else { return nil }
        let identity = LivePairIdentity(handle: asset.handle,
            revision: photo.hashHex == nil || video.hashHex == nil ? revision : nil,
            photo: .init(photo), video: .init(video))
        return (identity, photo, video)
    }
    @MainActor private static func retainFiles(_ files: PeerLibraryMaterializer.LivePhotoFiles, for live: PHLivePhoto) {
        objc_setAssociatedObject(live, &livePhotoFilesKey, files, .OBJC_ASSOCIATION_RETAIN_NONATOMIC)
    }
    func shareItems(for item: MediaBrowserItem) async -> [Any] {
        if item.isVideo, let file = await video(for: item) { return [file.url] }
        if let image = await photoImage(for: item) { return [image] }
        return []
    }
    func metadata(for item: MediaBrowserItem) async -> MediaMetadataDocument? {
        var localSummary: MediaMetadataDocument?
        if let local = await localAsset(item), let (_, remote) = entry(item),
           LibraryCreationDate.normalized(local.creationDate).milliseconds
                == LibraryCreationDate.normalized(milliseconds: remote.creationDateMs).milliseconds,
           let localDocument = await MediaMetadataLoader.localDocument(
               for: local, item: item, allowNetworkAccess: false),
           !Task.isCancelled, currentLocalHandle(for: item) == local.localIdentifier {
            if !localDocument.isSummaryOnly { return localDocument }
            localSummary = localDocument
        }
        guard !Task.isCancelled else { return nil }
        let roles = item.isVideo ? ResourceRole.videoSidePriority : ResourceRole.photoSidePriority
        if let file = await original(item, roles: roles) {
            defer { if file.isTemporary { Task { await materializer.release(file.url) } } }
            if let (_, asset) = entry(item), let resource = Self.preferred(asset.resources, roles: roles) {
                if item.isVideo { return await MediaMetadataLoader.remoteVideoDocument(at: file.url, item: item, relativePath: resource.originalName) }
                return MediaMetadataLoader.remoteImageDocument(at: file.url, item: item, relativePath: resource.originalName)
            }
        }
        guard !Task.isCancelled else { return nil }
        if let localSummary { return localSummary }
        guard let (_, asset) = entry(item) else { return nil }
        return MediaMetadataParser.summaryDocument(.init(fileName: Self.preferred(asset.resources, roles: roles)?.originalName,
            fileType: nil, fileSize: PeerLibraryCatalog.size(asset), pixelWidth: asset.width > 0 ? asset.width : nil,
            pixelHeight: asset.height > 0 ? asset.height : nil, creationDate: asset.creationDateMs.map { Date(timeIntervalSince1970: Double($0) / 1000) },
            duration: asset.durationMs.map { Double($0) / 1000 }, latitude: nil, longitude: nil, altitude: nil,
            mediaType: item.isLivePhoto ? "Live Photo" : (item.isVideo ? "Video" : "Photo")))
    }
    func shutdown() async { thumbnails.removeAllObjects(); await materializer.cancelAndDrain() }
    deinit { let materializer = materializer; Task { await materializer.close() } }
    private static func preferred(_ resources: [Wire.Resource], roles: [Int]) -> Wire.Resource? {
        for role in roles { if let resource = resources.filter({ $0.role == role }).min(by: { $0.slot < $1.slot }) { return resource } }
        return nil
    }
}
