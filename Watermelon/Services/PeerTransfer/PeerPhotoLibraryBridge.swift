import CryptoKit
import Foundation
@preconcurrency import Photos
import UniformTypeIdentifiers

struct PeerPhotoResourceFile: Sendable, Equatable {
    let role: Int
    let slot: Int
    let hashHex: String
    let fileName: String
    let size: Int64
    let fileURL: URL
}

struct PeerPreparedPhotoAsset: Sendable {
    let creationDate: Date?
    let resources: [PeerPhotoResourceFile]

    func removeTemporaryFiles() {
        for resource in resources { try? FileManager.default.removeItem(at: resource.fileURL) }
    }
}

enum PeerPhotoBridgeError: Error, LocalizedError {
    case missingAsset(String)
    case changedAsset(String)
    case invalidResources
    case incompleteLivePhoto
    case unsupportedResourceCombination
    case photoLibraryRejected(underlying: Error)

    var errorDescription: String? {
        switch self {
        case .missingAsset: String(localized: "peer.transfer.error.missingAsset")
        case .changedAsset: String(localized: "peer.transfer.error.changedAsset")
        case .invalidResources: String(localized: "peer.transfer.error.integrity")
        case .incompleteLivePhoto: String(localized: "peer.transfer.error.incompleteLivePhoto")
        case .unsupportedResourceCombination: String(localized: "peer.transfer.error.resourceCombination")
        case .photoLibraryRejected(let error): error.localizedDescription
        }
    }
}

final class PeerPhotoLibraryBridge: @unchecked Sendable {
    typealias PreparedResource = PeerPhotoResourceFile
    typealias FetchAssets = @Sendable (Set<String>) async -> [PHAsset]
    typealias Importer = @Sendable (
        [(RemoteAssetResourceInstance, URL)], Date?
    ) async throws -> String
    typealias Inspector = @Sendable (String, [RemoteAssetResourceInstance]) async throws -> RestoreService.ImportedAssetSnapshot
    typealias CandidateFinder = @Sendable ([RemoteAssetResourceInstance]) throws -> [String]
    typealias IndexWriter = @Sendable (String, [RemoteAssetResourceInstance], Int64?) throws -> Void

    struct ImportItem: Sendable {
        let downloaded: [(RemoteAssetResourceInstance, URL)]
        let creationDate: Date?

        init(resources: [PreparedResource], creationDate: Date?,
             verifiedFiles: Set<URL>) throws {
            try Task.checkCancellation()
            let instances = try PeerPhotoLibraryBridge.descriptors(resources: resources,
                creationDateMs: PeerTransferImportIdentity.normalizedCreationDate(creationDate))
            let files = resources.map(\.fileURL)
            guard files.allSatisfy(verifiedFiles.contains) else { throw PeerTransferError.integrity }
            self.downloaded = Array(zip(instances, files))
            self.creationDate = creationDate
        }
    }

    private struct AssetInspection: Sendable {
        let localID: String
        let planned: [RemoteAssetResourceInstance]
        var expectedCreationDateMs: Int64? = nil
    }

    private enum CandidateInspectionError: Error { case creationDateMismatch }
    private typealias InspectionResult = Result<RestoreService.ImportedAssetSnapshot, Error>
    private typealias InspectionBatch = (results: [InspectionResult], verifiedAt: Date?)

    private let photoLibraryService: PhotoLibraryService
    private let fetchAssets: FetchAssets
    private let importPublication: PeerImportPublication?
    private let importer: @Sendable ([ImportItem], BackupCancellationController,
                                     @escaping @Sendable (String) -> Void) async throws -> [Result<String, Error>]
    private let batchInspector: @Sendable ([AssetInspection]) async -> InspectionBatch
    private let writeIndex: @Sendable (String, [RemoteAssetResourceInstance], Int64?, Date?) throws -> Void
    private let findCandidates: CandidateFinder

    init(photoLibraryService: PhotoLibraryService, repository: ContentHashIndexRepository,
         fetchAssets: @escaping FetchAssets, importPublication: PeerImportPublication? = nil) {
        self.photoLibraryService = photoLibraryService
        self.fetchAssets = fetchAssets
        self.importPublication = importPublication
        findCandidates = { planned in
            let fingerprint = BackupAssetResourcePlanner.assetFingerprint(resourceRoleSlotHashes: planned.map {
                (role: $0.role, slot: $0.slot, contentHash: $0.resourceHash)
            })
            return try repository.fetchAssetIDsByFingerprints([fingerprint])[fingerprint] ?? []
        }
        importer = Self.importIntoPhotos
        batchInspector = { requests in
            await Self.inspectImportedAssets(requests, fetchAssets: fetchAssets)
        }
        writeIndex = { localID, instances, modificationDate, verifiedAt in
            try repository.writeHashIndex(assetLocalIdentifier: localID, instances: instances,
                                          modificationDateMs: modificationDate, verifiedAt: verifiedAt)
        }
    }

    init(photoLibraryService: PhotoLibraryService = PhotoLibraryService(),
         fetchAssets: @escaping FetchAssets, importer: @escaping Importer,
         inspector: @escaping Inspector, writeIndex: @escaping IndexWriter,
         findCandidates: @escaping CandidateFinder = { _ in [] }) {
        self.photoLibraryService = photoLibraryService
        self.fetchAssets = fetchAssets
        self.importPublication = nil
        self.importer = { items, cancellation, _ in
            var results: [Result<String, Error>] = []
            for item in items {
                do {
                    try cancellation.throwIfCancelled()
                    results.append(.success(try await importer(item.downloaded, item.creationDate)))
                } catch {
                    results.append(.failure(error))
                }
            }
            return results
        }
        self.batchInspector = { requests in
            var results: [InspectionResult] = []
            for request in requests {
                do { results.append(.success(try await inspector(request.localID, request.planned))) }
                catch { results.append(.failure(error)) }
            }
            return (results, nil)
        }
        self.writeIndex = { localID, instances, modificationDate, _ in try writeIndex(localID, instances, modificationDate) }
        self.findCandidates = findCandidates
    }

    @concurrent func prepareAsset(localIdentifier: String, allowNetworkAccess: Bool = false) async throws -> PeerPreparedPhotoAsset {
        try Task.checkCancellation()
        guard let asset = await fetchAssets([localIdentifier]).first,
              asset.localIdentifier == localIdentifier else { throw PeerPhotoBridgeError.missingAsset(localIdentifier) }
        let modificationDate = asset.modificationDate
        let selected = BackupAssetResourcePlanner.orderedResourcesWithRoleSlot(from: PHAssetResource.assetResources(for: asset))
        if asset.mediaSubtypes.contains(.photoLive), !Self.hasLivePhotoResources(selected.map(\.role)) {
            throw PeerPhotoBridgeError.incompleteLivePhoto
        }
        guard !selected.isEmpty else { throw PeerPhotoBridgeError.invalidResources }
        var resources: [PeerPhotoResourceFile] = []
        do {
            for entry in selected {
                try Task.checkCancellation()
                let exported = try await photoLibraryService.exportResourceToTempFileAndDigest(
                    entry.resource, allowNetworkAccess: allowNetworkAccess, waitForWriteCompletionOnCancellation: true
                )
                resources.append(PeerPhotoResourceFile(role: entry.role, slot: entry.slot,
                    hashHex: exported.contentHash.hexString,
                    fileName: Self.transferFileName(PhotoLibraryService.safeOriginalFilename(for: entry.resource)),
                    size: exported.fileSize, fileURL: exported.fileURL))
            }
            _ = try Self.descriptors(resources: resources,
                creationDateMs: PeerTransferImportIdentity.normalizedCreationDate(asset.creationDate))
            try Task.checkCancellation()
            guard let current = await fetchAssets([localIdentifier]).first,
                  current.localIdentifier == localIdentifier, current.modificationDate == modificationDate else {
                throw PeerPhotoBridgeError.changedAsset(localIdentifier)
            }
            return PeerPreparedPhotoAsset(creationDate: asset.creationDate, resources: resources)
        } catch {
            for resource in resources { try? FileManager.default.removeItem(at: resource.fileURL) }
            throw error
        }
    }

    @concurrent func importAssets(_ items: [ImportItem]) async throws {
        var pending: [ImportItem] = []
        for item in items {
            if try await needsImport(item) { pending.append(item) }
        }
        try Task.checkCancellation()
        try await commitImports(pending)
    }

    private func needsImport(_ item: ImportItem) async throws -> Bool {
        let planned = item.downloaded.map(\.0)
        try Task.checkCancellation()
        let candidates = try findCandidates(planned)
        let expectedDateMs = PeerTransferImportIdentity.normalizedCreationDate(item.creationDate)
        var candidateFailure: Error?
        for candidateID in candidates {
            try Task.checkCancellation()
            let actual: RestoreService.ImportedAssetSnapshot
            let verifiedAt: Date?
            do {
                let request = AssetInspection(localID: candidateID, planned: planned, expectedCreationDateMs: expectedDateMs)
                let batch = await batchInspector([request])
                actual = try batch.results[0].get()
                verifiedAt = batch.verifiedAt
            }
            catch is CancellationError { throw CancellationError() }
            catch CandidateInspectionError.creationDateMismatch { continue }
            catch {
                try Task.checkCancellation()
                if case PeerPhotoBridgeError.missingAsset(let missingID) = error, missingID == candidateID { continue }
                if case PeerPhotoBridgeError.incompleteLivePhoto = error { continue }
                candidateFailure = candidateFailure ?? error
                continue
            }
            try Task.checkCancellation()
            guard !actual.instances.isEmpty else {
                candidateFailure = candidateFailure ?? PeerPhotoBridgeError.invalidResources
                continue
            }
            guard Self.resourceIdentities(actual.instances) == Self.resourceIdentities(planned),
                  Self.matchesCreationDate(actual.instances, creationDate: item.creationDate) else { continue }
            try writeIndex(candidateID, actual.instances, actual.modificationDateMs, verifiedAt)
            return false
        }
        if let candidateFailure { throw candidateFailure }
        return true
    }

    private func commitImports(_ items: [ImportItem]) async throws {
        guard !items.isEmpty else { return }
        let cancellation = BackupCancellationController()
        try await withTaskCancellationHandler {
            try await settleImports(items, cancellation: cancellation)
        } onCancel: {
            cancellation.cancel()
        }
    }

    private func settleImports(_ items: [ImportItem], cancellation: BackupCancellationController) async throws {
        let importer = importer, batchInspector = batchInspector, writeIndex = writeIndex
        let publication = importPublication
        // Once Photos may commit, settle every submitted asset even if the caller stops.
        try await Task.detached(priority: .userInitiated) {
            let batch = UUID()
            defer { publication?.finish(batch) }
            let results = try await importer(items, cancellation) { localID in
                publication?.hold(localID, batch: batch)
            }
            guard results.count == items.count else { throw PeerPhotoBridgeError.invalidResources }
            let inspections = zip(items, results).compactMap { item, outcome -> AssetInspection? in
                guard case .success(let id) = outcome, !id.isEmpty else { return nil }
                return .init(localID: id, planned: item.downloaded.map(\.0))
            }
            let readback = await batchInspector(inspections)
            var inspected = readback.results.makeIterator()
            var firstFailure: Error?
            for (item, result) in zip(items, results) {
                do {
                    let localID = try result.get()
                    guard !localID.isEmpty, let inspection = inspected.next() else {
                        throw PeerPhotoBridgeError.invalidResources
                    }
                    let actual = try inspection.get()
                    guard !actual.instances.isEmpty else { throw PeerPhotoBridgeError.invalidResources }
                    try writeIndex(localID, actual.instances, actual.modificationDateMs, readback.verifiedAt)
                    guard Self.resourceIdentities(actual.instances) == Self.resourceIdentities(item.downloaded.map(\.0)),
                          Self.matchesCreationDate(actual.instances, creationDate: item.creationDate) else {
                        throw PeerPhotoBridgeError.invalidResources
                    }
                } catch {
                    if firstFailure == nil { firstFailure = error }
                }
            }
            if let firstFailure { throw firstFailure }
        }.value
    }

    static func hasLivePhotoResources(_ roles: [Int]) -> Bool {
        roles.contains(where: ResourceRole.isPhotoSide) && roles.contains(where: ResourceRole.isPairedVideoSide)
    }

    static func verifyInputFile(at url: URL, fileName: String, size: Int64, hash: Data) throws {
        guard url.isFileURL else { throw PeerPhotoBridgeError.invalidResources }
        let values = try url.resourceValues(forKeys: [.isRegularFileKey, .isSymbolicLinkKey, .fileSizeKey])
        guard values.isRegularFile == true, values.isSymbolicLink != true,
              values.fileSize.map(Int64.init) == size else { throw PeerPhotoBridgeError.invalidResources }
        let actualHash = try AssetProcessor.contentHash(of: url)
        guard actualHash == hash else {
            throw RestoreIntegrityError.contentHashMismatch(fileName: fileName, expectedHashHex: hash.hexString,
                                                          actualHashHex: actualHash.hexString)
        }
    }

    static func transferFileName(_ originalName: String) -> String {
        let normalized = RestoreService.safeOriginalFileName(originalName)
        guard normalized.utf8.count > 255 else { return normalized }
        let fileExtension = (normalized as NSString).pathExtension
        let suffix = !fileExtension.isEmpty && fileExtension.utf8.count <= 64 ? "." + fileExtension : ""
        let stem = suffix.isEmpty ? normalized : String(normalized.dropLast(suffix.count))
        let limit = 255 - suffix.utf8.count
        var prefix = ""
        var bytes = 0
        for character in stem {
            let count = character.utf8.count
            guard bytes + count <= limit else { break }
            prefix.append(character)
            bytes += count
        }
        return (prefix.isEmpty ? String("resource".prefix(limit)) : prefix) + suffix
    }

    private static func descriptors(resources: [PreparedResource], creationDateMs: Int64?) throws -> [RemoteAssetResourceInstance] {
        guard !resources.isEmpty, resources.count <= 64 else { throw PeerPhotoBridgeError.invalidResources }
        var identities = Set<String>()
        let instances = try resources.map { resource in
            guard resource.role > 0, resource.slot >= 0, resource.slot < 64, resource.size >= 0,
                  resource.fileName == RestoreService.safeOriginalFileName(resource.fileName),
                  identities.insert("\(resource.role)|\(resource.slot)").inserted,
                  let hash = PeerTransferProtocol.decodeHash(resource.hashHex) else { throw PeerPhotoBridgeError.invalidResources }
            return RemoteAssetResourceInstance(role: resource.role, slot: resource.slot,
                resourceHash: hash, fileName: resource.fileName, fileSize: resource.size,
                remoteRelativePath: "peer/\(resource.role)/\(resource.slot)",
                creationDateMs: creationDateMs)
        }
        let roles = instances.map(\.role)
        if roles.contains(where: ResourceRole.isPairedVideoSide), !Self.hasLivePhotoResources(roles) {
            throw PeerPhotoBridgeError.incompleteLivePhoto
        }
        let accepted = RestoreService.acceptedDownloadedResources(from: Array(zip(instances, resources.map(\.fileURL))))
        guard accepted.count == instances.count, Set(accepted.map(\.0)) == Set(instances),
              ResourceRole.containsRealMedia(accepted.map { $0.0.role }) else {
            throw PeerPhotoBridgeError.unsupportedResourceCombination
        }
        return instances
    }

    private static func resourceIdentities(_ instances: [RemoteAssetResourceInstance]) -> [String] {
        instances.map { "\($0.role)|\($0.slot)|\($0.contentHashHex)|\($0.fileSize)" }.sorted()
    }

    private static func matchesCreationDate(_ instances: [RemoteAssetResourceInstance], creationDate: Date?) -> Bool {
        instances.allSatisfy {
            PeerTransferImportIdentity.matchesCreationDate(source: creationDate, actualMilliseconds: $0.creationDateMs)
        }
    }

    private static func inspectImportedAssets(_ requests: [AssetInspection], fetchAssets: FetchAssets) async -> InspectionBatch {
        guard !requests.isEmpty else { return ([], nil) }
        let ids = Set(requests.map(\.localID))
        let initial = await fetchInspectionAssets(ids, fetchAssets: fetchAssets)
        let originalDates = initial.mapValues(\.modificationDate)
        var inspected: [InspectionResult] = []
        for request in requests {
            guard let asset = initial[request.localID] else {
                inspected.append(.failure(PeerPhotoBridgeError.missingAsset(request.localID)))
                continue
            }
            guard PeerTransferImportIdentity.matchesCreationDate(sourceMilliseconds: request.expectedCreationDateMs,
                actualMilliseconds: PeerTransferImportIdentity.normalizedCreationDate(asset.creationDate)) else {
                inspected.append(.failure(CandidateInspectionError.creationDateMismatch))
                continue
            }
            do {
                let instances = try await Self.inspectResources(of: asset, planned: request.planned)
                let modificationDate = originalDates[request.localID] ?? nil
                inspected.append(.success(.init(instances: instances, modificationDateMs: modificationDate?.millisecondsSinceEpoch)))
            } catch {
                inspected.append(.failure(error))
            }
        }
        guard inspected.contains(where: { result in
            if case .success = result { return true }
            return false
        }) else { return (inspected, nil) }
        let verifiedAt = Date()
        let current = await fetchInspectionAssets(ids, fetchAssets: fetchAssets)
        let results = zip(requests, inspected).map { request, result -> InspectionResult in
            guard case .success = result else { return result }
            guard let asset = current[request.localID], asset.modificationDate == (originalDates[request.localID] ?? nil) else {
                return .failure(PeerPhotoBridgeError.changedAsset(request.localID))
            }
            return result
        }
        return (results, verifiedAt)
    }

    private static func fetchInspectionAssets(_ ids: Set<String>, fetchAssets: FetchAssets) async -> [String: PHAsset] {
        let assets = await fetchAssets(ids)
        return Dictionary(assets.map { ($0.localIdentifier, $0) }, uniquingKeysWith: { first, _ in first })
    }

    private static func inspectResources(of asset: PHAsset, planned: [RemoteAssetResourceInstance]) async throws -> [RemoteAssetResourceInstance] {
        let selected = BackupAssetResourcePlanner.orderedResourcesWithRoleSlot(from: PHAssetResource.assetResources(for: asset))
        if planned.contains(where: { ResourceRole.isPairedVideoSide($0.role) }),
           !asset.mediaSubtypes.contains(.photoLive) || !Self.hasLivePhotoResources(selected.map(\.role)) {
            throw PeerPhotoBridgeError.incompleteLivePhoto
        }
        var actual: [RemoteAssetResourceInstance] = []
        for entry in selected {
            let digest = try await Self.digestResource(entry.resource)
            actual.append(RemoteAssetResourceInstance(role: entry.role, slot: entry.slot,
                resourceHash: digest.hash,
                fileName: PhotoLibraryService.safeOriginalFilename(for: entry.resource), fileSize: digest.size,
                remoteRelativePath: planned.first(where: { $0.role == entry.role && $0.slot == entry.slot })?.remoteRelativePath ?? "peer/\(entry.role)/\(entry.slot)",
                creationDateMs: PeerTransferImportIdentity.normalizedCreationDate(asset.creationDate)))
        }
        return actual
    }

    private static func digestResource(_ resource: PHAssetResource) async throws -> ResourceDigestRequest.Digest {
        try Task.checkCancellation()
        let manager = PHAssetResourceManager.default()
        let options = PHAssetResourceRequestOptions()
        options.isNetworkAccessAllowed = false
        let request = ResourceDigestRequest()
        let digest = try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                guard request.begin(continuation) else {
                    continuation.resume(throwing: CancellationError())
                    return
                }
                let id = manager.requestData(for: resource, options: options,
                    dataReceivedHandler: { request.receive($0) },
                    completionHandler: { request.complete($0) })
                if request.registerID(id) {
                    manager.cancelDataRequest(id)
                }
            }
        } onCancel: {
            if let id = request.cancel() {
                manager.cancelDataRequest(id)
            }
        }
        try Task.checkCancellation()
        return digest
    }

    static func importContentTypeIdentifier(for instance: RemoteAssetResourceInstance, fileURL: URL) -> String? {
        if let preferred = RestoreService.restoreContentTypeIdentifier(for: instance, fileURL: fileURL) { return preferred }
        let name = RestoreService.safeOriginalFileName(instance.fileName)
        let originalExtension = (name as NSString).pathExtension
        let fileExtension = originalExtension.isEmpty ? fileURL.pathExtension : originalExtension
        return UTType(filenameExtension: fileExtension)?.identifier
    }

    private static func importIntoPhotos(_ items: [ImportItem], cancellation: BackupCancellationController,
                                         holdPublication: @escaping @Sendable (String) -> Void) async throws -> [Result<String, Error>] {
        var temporaryURLs: [URL] = []
        defer { for url in temporaryURLs { try? FileManager.default.removeItem(at: url) } }
        let prepared: [[(instance: RemoteAssetResourceInstance, url: URL, contentType: String?)]]
        do {
            prepared = try items.map { item in
                try cancellation.throwIfCancelled()
                return try item.downloaded.map { instance, url in
                    let type = Self.importContentTypeIdentifier(for: instance, fileURL: url)
                    let importURL = try RestoreService.makePhotoKitImportURL(fileURL: url, contentTypeIdentifier: type)
                    if importURL != url { temporaryURLs.append(importURL) }
                    return (instance, importURL, type)
                }
            }
        } catch is CancellationError {
            throw CancellationError()
        } catch {
            throw PeerPhotoBridgeError.photoLibraryRejected(underlying: error)
        }
        let states = items.map { _ in ImportState() }
        try cancellation.throwIfCancelled()
        return try await withCheckedThrowingContinuation { continuation in
            PHPhotoLibrary.shared().performChanges {
                guard !cancellation.isCancelled else { return }
                for (index, item) in items.enumerated() {
                    let request = PHAssetCreationRequest.forAsset()
                    request.creationDate = item.creationDate
                    if let id = request.placeholderForCreatedAsset?.localIdentifier {
                        holdPublication(id)
                        states[index].set(id)
                    }
                    for (instance, url, type) in prepared[index] {
                        guard let resourceType = instance.resourceType else { continue }
                        let options = PHAssetResourceCreationOptions()
                        options.originalFilename = RestoreService.safeOriginalFileName(instance.fileName)
                        options.shouldMoveFile = false
                        if let type {
                            if #available(iOS 26.0, *) { options.contentType = UTType(type) }
                            else { options.uniformTypeIdentifier = type }
                        }
                        request.addResource(with: resourceType, fileURL: url, options: options)
                    }
                }
            } completionHandler: { success, error in
                let results: [Result<String, Error>] = states.map { state in
                    if success, error == nil, let id = state.snapshot() { return .success(id) }
                    if let error { return .failure(PeerPhotoBridgeError.photoLibraryRejected(underlying: error)) }
                    if cancellation.isCancelled { return .failure(CancellationError()) }
                    return .failure(PeerPhotoBridgeError.invalidResources)
                }
                continuation.resume(returning: results)
            }
        }
    }

    private final class ResourceDigestRequest: @unchecked Sendable {
        typealias Digest = (hash: Data, size: Int64)
        typealias Continuation = CheckedContinuation<Digest, Error>

        private enum Phase {
            case waiting
            case reading(Continuation, PHAssetResourceDataRequestID?)
            case finished
            case cancelled
        }

        private let lock = NSLock()
        private var phase: Phase = .waiting
        private var hasher = SHA256()
        private var size: Int64 = 0

        func begin(_ continuation: Continuation) -> Bool {
            lock.withLock {
                guard case .waiting = phase else { return false }
                phase = .reading(continuation, nil)
                return true
            }
        }

        func registerID(_ id: PHAssetResourceDataRequestID) -> Bool {
            lock.withLock {
                if case .cancelled = phase { return true }
                if case .reading(let continuation, _) = phase {
                    phase = .reading(continuation, id)
                }
                return false
            }
        }

        func receive(_ chunk: Data) {
            lock.withLock {
                guard case .reading = phase else { return }
                hasher.update(data: chunk)
                size += Int64(chunk.count)
            }
        }

        func complete(_ error: Error?) {
            let completed: (Continuation, Result<Digest, Error>)? = lock.withLock {
                guard case .reading(let continuation, _) = phase else { return nil }
                phase = .finished
                if let error { return (continuation, .failure(error)) }
                return (continuation, .success((hash: Data(hasher.finalize()), size: size)))
            }
            if let (continuation, result) = completed {
                continuation.resume(with: result)
            }
        }

        func cancel() -> PHAssetResourceDataRequestID? {
            let cancelled: (Continuation, PHAssetResourceDataRequestID?)? = lock.withLock {
                switch phase {
                case .waiting:
                    phase = .cancelled
                    return nil
                case .reading(let continuation, let id):
                    phase = .cancelled
                    return (continuation, id)
                case .finished, .cancelled:
                    return nil
                }
            }
            guard let (continuation, id) = cancelled else { return nil }
            continuation.resume(throwing: CancellationError())
            return id
        }
    }

    private final class ImportState: @unchecked Sendable {
        private let lock = NSLock()
        private var localID: String?
        func set(_ value: String) { lock.withLock { localID = value } }
        func snapshot() -> String? { lock.withLock { localID } }
    }
}
