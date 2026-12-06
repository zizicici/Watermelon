import Darwin
import Foundation
import Photos
import os

actor PeerTransferDiskStore {
    typealias Wire = PeerTransferProtocol
    struct PreparedBatch: Sendable {
        let bundle: Wire.Bundle
        let sourceCount: Int
        let offerPayload: Data

        init(bundle: Wire.Bundle, sourceCount: Int) throws {
            self.bundle = bundle
            self.sourceCount = sourceCount
            self.offerPayload = try bundle.offerPayload()
        }
    }
    fileprivate struct DeferredAsset: Sendable {
        let asset: PeerPreparedPhotoAsset
        let directory: URL

        func remove() { try? FileManager.default.removeItem(at: directory) }
    }
    struct Outbox: Sendable {
        let jobID: UUID
        let identifiers: [String]
        var allowNetworkAccess: Bool
        var nextIndex = 0
        var batches: [PreparedBatch] = []
        fileprivate var deferredAsset: DeferredAsset? = nil
        var preparedIndex: Int { nextIndex + batches.reduce(0) { $0 + $1.sourceCount } }
    }
    struct SealedIncoming: Sendable {
        let directory: URL
        let bundle: Wire.Bundle
        fileprivate let verification: Task<Set<URL>, Error>
    }

    struct CorruptStaging: LocalizedError {
        let cause: Error
        var errorDescription: String? { cause.localizedDescription }
    }

    struct DeferredForRetry: Error {}

    private actor InputVerifier {
        func verify(resources: [Wire.Resource], directory: URL, checkpoints: AsyncStream<Int>) async throws -> Set<URL> {
            var verified = Set<URL>()
            var index = 0
            for await limit in checkpoints {
                while index < limit {
                    try Task.checkCancellation()
                    let resource = resources[index]
                    let url = PeerTransferDiskStore.incomingResourceURL(directory: directory, resource: resource)
                    guard let hash = Wire.decodeHash(resource.hashHex) else { throw PeerTransferError.integrity }
                    do {
                        try PeerPhotoLibraryBridge.verifyInputFile(at: url, fileName: resource.fileName,
                                                                   size: resource.size, hash: hash)
                    } catch {
                        if case .contentHashMismatch? = error as? RestoreIntegrityError { throw CorruptStaging(cause: error) }
                        if case .invalidResources? = error as? PeerPhotoBridgeError { throw CorruptStaging(cause: error) }
                        if PeerTransferDiskStore.isMissingFile(error) { throw CorruptStaging(cause: error) }
                        throw error
                    }
                    verified.insert(url)
                    index += 1
                }
            }
            try Task.checkCancellation()
            return verified
        }
    }

    private struct IncomingVerification: Sendable {
        let checkpoints: AsyncStream<Int>.Continuation
        let task: Task<Set<URL>, Error>

        func cancel() {
            task.cancel()
            checkpoints.finish()
        }
    }

    private struct SharedRoot {
        var removedStaleSessions = false
        var directory: URL?
    }

    private static let sharedRoot = OSAllocatedUnfairLock(initialState: SharedRoot())
    static let rootDirectory = URL.applicationSupportDirectory.appendingPathComponent("PeerTransfers", isDirectory: true)

    private struct Checkpoint {
        var offset: Int64 = 0
        var importedItems: Int = 0
    }

    private let importer = PeerTransferImportWorker()
    private let inputVerifier = InputVerifier()
    private var sessionID: UUID?
    private var stagingLeases: [LocalCacheFileAccess.Lease] = []
    private var outgoing: Outbox?
    private var preparingOutbox = false
    private var openingIncoming = false
    private var incomingJob: UUID?
    private var checkpoints: [String: Checkpoint] = [:]
    private var importedBundles: [String] = []
    private var sealedIncoming: [String: SealedIncoming] = [:]
    private var importingIncoming = Set<String>()
    private var prioritizedRetryPath: String?
    private struct Incoming: Sendable {
        let directory: URL
        let bundle: Wire.Bundle
        let resources: [Wire.Resource]
        var written: Int64
        var resourceIndex: Int
        var confirmedResourceCount: Int
        let verification: IncomingVerification
        var file: FileHandle?
    }

    private let rootOverride: URL?
    private var root: URL?
    private var incoming: Incoming?
    private struct OutgoingReader {
        let bundleID: String
        let byteCount: Int64
        let file: FileHandle
    }
    private var outgoingReader: OutgoingReader?

    init(root: URL? = nil) {
        rootOverride = root
    }

    static func cleanupStaleSessions() {
        try? sharedRoot.withLock { try removeStaleSessions(from: &$0) }
    }

    private static func removeStaleSessions(from state: inout SharedRoot) throws {
        guard !state.removedStaleSessions else { return }
        do { try FileManager.default.removeItem(at: rootDirectory) }
        catch where isMissingFile(error) {}
        state.removedStaleSessions = true
    }

    private func prepareRoot() throws -> URL {
        if let root { return root }
        let directory: URL
        if let rootOverride {
            try FileManager.default.createDirectory(at: rootOverride, withIntermediateDirectories: true)
            directory = rootOverride
        } else {
            directory = try Self.sharedRoot.withLock { state in
                if let directory = state.directory { return directory }
                try Self.removeStaleSessions(from: &state)
                var url = Self.rootDirectory
                try FileManager.default.createDirectory(at: url, withIntermediateDirectories: true)
                var values = URLResourceValues()
                values.isExcludedFromBackup = true
                try url.setResourceValues(values)
                state.directory = url
                return url
            }
        }
        root = directory
        return directory
    }

    deinit {
        incoming?.verification.cancel()
        let verifiers = sealedIncoming.values.map(\.verification) + (incoming.map { [$0.verification.task] } ?? [])
        for task in verifiers { task.cancel() }
        if let sessionID, let root {
            Task.detached { [stagingLeases] in
                defer { withExtendedLifetime(stagingLeases) {} }
                for task in verifiers { _ = try? await task.value }
                for name in ["incoming", "outgoing"] {
                    try? FileManager.default.removeItem(at: root.appendingPathComponent(name).appendingPathComponent(sessionID.uuidString))
                }
            }
        }
    }

    private func bind(_ sessionID: UUID) throws {
        guard self.sessionID == nil || self.sessionID == sessionID else { throw PeerTransferError.disconnected }
        guard self.sessionID == nil else { return }
        let directory = rootOverride ?? Self.rootDirectory
        let access = LocalCacheFileAccess.shared
        stagingLeases = [access.protect(outgoingDirectory(sessionID, at: directory)),
                         access.protect(incomingRoot(sessionID, at: directory))]
        self.sessionID = sessionID
    }

    func outbox(sessionID: UUID) -> Outbox? {
        self.sessionID == sessionID ? outgoing : nil
    }

    func resumeOutbox(sessionID: UUID, identifiers: [String], allowNetworkAccess: Bool) throws -> Outbox {
        try bind(sessionID)
        closeOutgoing()
        if var job = outgoing {
            guard job.identifiers == identifiers else { throw PeerTransferError.selectionChanged }
            job.allowNetworkAccess = allowNetworkAccess
            outgoing = job
            return job
        }
        var seen = Set<String>()
        let identifiers = identifiers.filter { seen.insert($0).inserted }
        guard !identifiers.isEmpty, identifiers.count <= Wire.maximumSelectedItems,
              identifiers.allSatisfy({ !$0.isEmpty && $0.utf8.count <= 1024 }) else { throw PeerTransferError.missingSelection }
        let job = Outbox(jobID: UUID(), identifiers: identifiers, allowNetworkAccess: allowNetworkAccess)
        outgoing = job
        return job
    }

    #if DEBUG
    func _testSetOutbox(_ job: Outbox, sessionID: UUID) throws {
        try bind(sessionID)
        _ = try prepareRoot()
        outgoing = job
    }
    #endif

    func prepareBatch(sessionID: UUID, excluding: Set<String> = [],
                      prepareAsset: @Sendable (String, Bool) async throws -> PeerPreparedPhotoAsset) async throws -> PreparedBatch? {
        guard let job = outbox(sessionID: sessionID) else { return nil }
        if let ready = job.batches.first(where: { !excluding.contains($0.bundle.id) }) { return ready }
        guard job.batches.count < Wire.maximumInFlightBundles, job.preparedIndex < job.identifiers.count else { return nil }
        guard !preparingOutbox else { throw PeerTransferError.busy }
        preparingOutbox = true
        defer { preparingOutbox = false }
        let sourceStart = job.preparedIndex
        let emptyOfferSize = try Wire.Manifest.emptyOfferSize(jobID: job.jobID, totalItems: job.identifiers.count,
                                                              sourceStart: sourceStart)
        let directory = outgoingDirectory(sessionID, at: try prepareRoot())
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let destination = directory.appendingPathComponent("bundle-\(UUID().uuidString).partial")
        defer { try? FileManager.default.removeItem(at: destination) }
        var output: FileHandle?
        defer { try? output?.close() }
        func bundleOutput() throws -> FileHandle {
            if let output { return output }
            FileManager.default.createFile(atPath: destination.path, contents: nil)
            let file = try FileHandle(forWritingTo: destination)
            output = file
            return file
        }
        var items: [Wire.Item] = []
        var identitiesByContentID: [String: PeerTransferImportIdentity] = [:]
        var encodedItemsSize = 0
        var offset: Int64 = 0
        var resourceCount = 0
        var consumed = 0
        var newAsset: PeerPreparedPhotoAsset?
        defer { newAsset?.removeTemporaryFiles() }
        var firstResource: PeerPhotoResourceFile?
        var retainedAsset: PeerPreparedPhotoAsset?
        defer { retainedAsset?.removeTemporaryFiles() }
        for identifier in job.identifiers.dropFirst(sourceStart) {
            try Task.checkCancellation()
            let asset: PeerPreparedPhotoAsset
            if consumed == 0, let deferred = job.deferredAsset {
                asset = deferred.asset
            } else {
                asset = try await prepareAsset(identifier, job.allowNetworkAccess)
                newAsset = asset
            }
            try Task.checkCancellation()
            guard !asset.resources.isEmpty, asset.resources.count <= Wire.maximumResources else {
                throw PeerTransferError.invalidManifest
            }
            if !items.isEmpty && resourceCount + asset.resources.count > Wire.maximumResources { break }
            if try !Self.resourceBytesFitBatch(asset.resources.map(\.size), offset: offset) { break }
            var resources: [Wire.Resource] = []
            var nextOffset = offset
            for resource in asset.resources {
                guard resource.size > 0, resource.size <= Wire.maximumBundleBytes - nextOffset else {
                    throw PeerTransferError.invalidManifest
                }
                resources.append(.init(role: resource.role, slot: resource.slot, hashHex: resource.hashHex,
                                       fileName: resource.fileName, size: resource.size, offset: nextOffset))
                nextOffset += resource.size
            }
            let item = Wire.Item(id: Wire.Item.identifier(resources), creationDate: asset.creationDate, resources: resources)
            let identity = item.importIdentity
            if let previous = identitiesByContentID[item.id] {
                if previous != identity { break }
            } else {
                do {
                    _ = try item.validatedEndOffset(from: offset, byteCount: nextOffset)
                    let itemSize = try Wire.encode(item).count + (items.isEmpty ? 0 : 1)
                    // The empty offer already includes the single digit for byteCount and the array brackets.
                    let offerSize = emptyOfferSize + String(nextOffset).utf8.count - 1 + encodedItemsSize + itemSize
                    guard offerSize <= PeerDeviceProtocol.maximumPayload else { throw PeerTransferError.invalidManifest }
                    encodedItemsSize += itemSize
                } catch {
                    if items.isEmpty { throw error }
                    break
                }
                if items.isEmpty, asset.resources.count == 1 {
                    firstResource = asset.resources[0]
                    retainedAsset = newAsset
                    newAsset = nil
                } else {
                    try Self.requireSpace(at: directory, bytes: nextOffset - (firstResource == nil ? offset : 0))
                    let output = try bundleOutput()
                    if let resource = firstResource {
                        try Self.copy(resource.fileURL, to: output, count: resource.size)
                        firstResource = nil
                        retainedAsset?.removeTemporaryFiles()
                        retainedAsset = nil
                    }
                    for resource in asset.resources { try Self.copy(resource.fileURL, to: output, count: resource.size) }
                }
                items.append(item)
                identitiesByContentID[item.id] = identity
                offset = nextOffset
                resourceCount += resources.count
            }
            consumed += 1
            newAsset?.removeTemporaryFiles()
            newAsset = nil
            if offset >= Wire.targetBundleBytes || resourceCount == Wire.maximumResources { break }
        }
        try Task.checkCancellation()
        let manifest = Wire.Manifest(jobID: job.jobID, totalItems: job.identifiers.count,
                                     items: items, byteCount: offset, sourceStart: sourceStart,
                                     finalBatch: sourceStart + consumed == job.identifiers.count)
        let batch = try PreparedBatch(bundle: Wire.Bundle(manifest), sourceCount: consumed)
        let bundleURL = directory.appendingPathComponent(batch.bundle.id + ".bin")
        guard var current = outbox(sessionID: sessionID), current.jobID == job.jobID,
              current.preparedIndex == sourceStart, current.nextIndex == job.nextIndex else { throw CancellationError() }
        if let resource = firstResource, !Self.linkResource(resource, at: destination) {
            try Self.requireSpace(at: directory, bytes: resource.size)
            try Self.copy(resource.fileURL, to: bundleOutput(), count: resource.size)
        }
        try output?.close()
        output = nil
        try Task.checkCancellation()
        let deferred = try newAsset.map { try Self.stageDeferredAsset($0, in: directory) }
        do {
            try Task.checkCancellation()
            try FileManager.default.moveItem(at: destination, to: bundleURL)
        } catch {
            deferred?.remove()
            throw error
        }
        let previous = current.deferredAsset
        current.deferredAsset = deferred
        current.batches.append(batch)
        outgoing = current
        previous?.remove()
        return batch
    }

    private static func stageDeferredAsset(_ asset: PeerPreparedPhotoAsset, in directory: URL) throws -> DeferredAsset {
        let staging = directory.appendingPathComponent("asset-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: staging, withIntermediateDirectories: false)
        do {
            let resources = try asset.resources.enumerated().map { index, resource in
                let file = staging.appendingPathComponent(String(index))
                try FileManager.default.moveItem(at: resource.fileURL, to: file)
                return PeerPhotoResourceFile(role: resource.role, slot: resource.slot, hashHex: resource.hashHex,
                    fileName: resource.fileName, size: resource.size, fileURL: file)
            }
            return DeferredAsset(asset: .init(creationDate: asset.creationDate,
                resources: resources), directory: staging)
        } catch {
            try? FileManager.default.removeItem(at: staging)
            throw error
        }
    }

    private static func linkResource(_ resource: PeerPhotoResourceFile, at destination: URL) -> Bool {
        guard let values = try? resource.fileURL.resourceValues(forKeys: [.isRegularFileKey, .fileSizeKey]),
              values.isRegularFile == true, values.fileSize.map(Int64.init) == resource.size else { return false }
        do {
            try FileManager.default.linkItem(at: resource.fileURL, to: destination)
            return true
        } catch {
            return false
        }
    }

    func outgoingChunk(sessionID: UUID, bundleID: String, offset: Int64, count: Int) throws -> Data {
        guard self.sessionID == sessionID else { throw PeerTransferError.disconnected }
        if outgoingReader?.bundleID != bundleID {
            closeOutgoing()
            guard let root, let batch = outgoing?.batches.first(where: { $0.bundle.id == bundleID }) else {
                throw PeerTransferError.invalidManifest
            }
            outgoingReader = OutgoingReader(bundleID: bundleID, byteCount: batch.bundle.manifest.byteCount,
                file: try FileHandle(forReadingFrom: outgoingDirectory(sessionID, at: root).appendingPathComponent(bundleID + ".bin")))
        }
        guard let reader = outgoingReader, offset >= 0,
              count > 0, count <= Wire.chunkBytes, offset <= reader.byteCount - Int64(count) else {
            throw PeerTransferError.invalidManifest
        }
        let file = reader.file
        try file.seek(toOffset: UInt64(offset))
        let data = try file.read(upToCount: count) ?? Data()
        guard data.count == count else { throw PeerTransferError.integrity }
        return data
    }

    func completeOutgoing(sessionID: UUID, bundleID: String) throws -> Outbox? {
        guard let root, var job = outbox(sessionID: sessionID), job.batches.first?.bundle.id == bundleID else {
            throw PeerTransferError.invalidManifest
        }
        if outgoingReader?.bundleID == bundleID { closeOutgoing() }
        job.nextIndex += job.batches.removeFirst().sourceCount
        let directory = outgoingDirectory(sessionID, at: root)
        if job.nextIndex == job.identifiers.count {
            outgoing = nil
            try? FileManager.default.removeItem(at: directory)
            return nil
        }
        outgoing = job
        try? FileManager.default.removeItem(at: directory.appendingPathComponent(bundleID + ".bin"))
        return job
    }

    func discardOutgoing(sessionID: UUID) throws {
        guard self.sessionID == sessionID else { return }
        guard !preparingOutbox else { throw PeerTransferError.busy }
        closeOutgoing()
        outgoing = nil
        if let root {
            do { try FileManager.default.removeItem(at: outgoingDirectory(sessionID, at: root)) }
            catch where Self.isMissingFile(error) {}
        }
    }

    func beginIncoming(sessionID: UUID, bundle: Wire.Bundle) async throws -> (offset: Int64, imported: Bool) {
        try bind(sessionID)
        guard !openingIncoming else { throw PeerTransferError.busy }
        openingIncoming = true
        defer { openingIncoming = false }
        try await closeIncoming()
        try Task.checkCancellation()
        let manifest = bundle.manifest
        let sessionDirectory = incomingRoot(sessionID, at: try prepareRoot())
        let directory = sessionDirectory.appendingPathComponent(manifest.jobID.uuidString).appendingPathComponent(bundle.id)
        while let retryPath = prioritizedRetryPath, retryPath != directory.path {
            guard let retry = sealedIncoming[retryPath] else { throw DeferredForRetry() }
            do { _ = try await retry.verification.value }
            catch is CorruptStaging { throw DeferredForRetry() }
            try Task.checkCancellation()
            if prioritizedRetryPath == retryPath { prioritizedRetryPath = nil }
        }
        guard sealedIncoming[directory.path] == nil else { throw PeerTransferError.busy }
        try setIncomingJob(manifest.jobID, in: sessionDirectory)
        if importedBundles.contains(bundle.id) { return (manifest.byteCount, true) }
        var offset = checkpoints[bundle.id]?.offset ?? 0
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let resources = manifest.items.flatMap(\.resources)
        let resourceIndex: Int
        do {
            guard (0...manifest.byteCount).contains(offset) else { throw PeerTransferError.integrity }
            resourceIndex = try Self.restoreIncomingResources(resources, directory: directory, offset: offset)
        } catch PeerTransferError.integrity {
            try discardCorruptStaging(bundle, at: directory)
            try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
            offset = 0
            resourceIndex = 0
        }
        let required = remainingImportBytes(bundle)
        let reserved = sealedIncoming.values.reduce(Int64(0)) { total, pending in
            total + remainingImportBytes(pending.bundle)
        }
        let bytes = manifest.byteCount - offset + required + reserved
        if bytes > 0 { try Self.requireSpace(at: directory, bytes: bytes) }
        let (stream, checkpoints) = AsyncStream<Int>.makeStream(bufferingPolicy: .bufferingNewest(1))
        let task = Task.detached(priority: .utility) { [inputVerifier] in
            try await inputVerifier.verify(resources: resources, directory: directory, checkpoints: stream)
        }
        incoming = Incoming(directory: directory, bundle: bundle, resources: resources,
                            written: offset, resourceIndex: resourceIndex, confirmedResourceCount: resourceIndex,
                            verification: IncomingVerification(checkpoints: checkpoints, task: task))
        if resourceIndex > 0 { checkpoints.yield(resourceIndex) }
        return (offset, false)
    }

    static func incomingResourceURL(directory: URL, resource: Wire.Resource) -> URL {
        directory.appendingPathComponent("resource-\(resource.offset)")
    }

    private static func restoreIncomingResources(_ resources: [Wire.Resource], directory: URL, offset: Int64) throws -> Int {
        let storedNames = Set(try FileManager.default.contentsOfDirectory(atPath: directory.path))
        if storedNames.isEmpty {
            guard offset == 0 else { throw PeerTransferError.integrity }
            return 0
        }
        for resource in resources {
            let url = incomingResourceURL(directory: directory, resource: resource)
            let retained = min(resource.size, max(0, offset - resource.offset))
            guard retained > 0 else {
                if storedNames.contains(url.lastPathComponent) { try FileManager.default.removeItem(at: url) }
                continue
            }
            guard storedNames.contains(url.lastPathComponent) else { throw PeerTransferError.integrity }
            do {
                let values = try url.resourceValues(forKeys: [.isRegularFileKey, .isSymbolicLinkKey, .fileSizeKey])
                guard values.isRegularFile == true, values.isSymbolicLink != true,
                      let size = values.fileSize.map(Int64.init), size >= retained, size <= resource.size else {
                    throw PeerTransferError.integrity
                }
                if size > retained {
                    let file = try FileHandle(forUpdating: url)
                    defer { try? file.close() }
                    try file.truncate(atOffset: UInt64(retained))
                }
            } catch where isMissingFile(error) {
                throw PeerTransferError.integrity
            }
        }
        return resources.firstIndex { $0.offset + $0.size > offset } ?? resources.count
    }

    func appendIncoming(offset: Int64, bytes: Data) async throws -> Int64 {
        guard var current = incoming, offset == current.written, !bytes.isEmpty,
              bytes.count <= Wire.chunkBytes, Int64(bytes.count) <= current.bundle.manifest.byteCount - offset else {
            throw PeerTransferError.invalidManifest
        }
        var cursor = bytes.startIndex
        do {
            while cursor < bytes.endIndex {
                let resource = current.resources[current.resourceIndex]
                let resourceOffset = current.written - resource.offset
                let count = min(bytes.endIndex - cursor, Int(resource.size - resourceOffset))
                let file = try current.file ?? Self.openIncomingResource(directory: current.directory, resource: resource, offset: resourceOffset)
                current.file = file
                let end = cursor + count
                try file.write(contentsOf: cursor == bytes.startIndex && end == bytes.endIndex ? bytes : bytes[cursor..<end])
                current.written += Int64(count)
                cursor = end
                if current.written == resource.offset + resource.size {
                    try file.close()
                    current.file = nil
                    current.resourceIndex += 1
                }
            }
        } catch {
            incoming = current
            try? await closeIncoming()
            throw error
        }
        incoming = current
        return current.written
    }

    private static func openIncomingResource(directory: URL, resource: Wire.Resource, offset: Int64) throws -> FileHandle {
        let url = incomingResourceURL(directory: directory, resource: resource)
        let flags = O_WRONLY | O_NOFOLLOW | (offset == 0 ? O_CREAT | O_EXCL : 0)
        let descriptor = Darwin.open(url.path, flags, 0o600)
        guard descriptor >= 0 else { throw NSError(domain: NSPOSIXErrorDomain, code: Int(errno)) }
        let file = FileHandle(fileDescriptor: descriptor, closeOnDealloc: true)
        if offset > 0 {
            do { try file.seek(toOffset: UInt64(offset)) }
            catch { try? file.close(); throw error }
        }
        return file
    }

    func checkpoint() throws -> Int64 {
        guard var current = incoming else { throw PeerTransferError.invalidManifest }
        checkpoints[current.bundle.id, default: Checkpoint()].offset = current.written
        if current.resourceIndex > current.confirmedResourceCount {
            current.confirmedResourceCount = current.resourceIndex
            current.verification.checkpoints.yield(current.confirmedResourceCount)
        }
        incoming = current
        return current.written
    }

    func sealIncoming(sessionID: UUID, bundleID: String) throws -> SealedIncoming {
        guard self.sessionID == sessionID, let current = incoming, current.bundle.id == bundleID,
              current.written == current.bundle.manifest.byteCount, current.resourceIndex == current.resources.count,
              current.file == nil, sealedIncoming.count < Wire.maximumInFlightBundles else {
            throw PeerTransferError.integrity
        }
        _ = try checkpoint()
        guard let checkpointed = incoming else { throw PeerTransferError.integrity }
        incoming = nil
        checkpointed.verification.checkpoints.finish()
        let bundle = SealedIncoming(directory: checkpointed.directory, bundle: checkpointed.bundle,
                                    verification: checkpointed.verification.task)
        sealedIncoming[bundle.directory.path] = bundle
        return bundle
    }

    func importSealed(sessionID: UUID, bundle staged: SealedIncoming, bridge: PeerPhotoLibraryBridge,
                      onItem: @escaping @Sendable (Int) async -> Void) async throws {
        guard self.sessionID == sessionID, let sealed = sealedIncoming[staged.directory.path],
              sealed.bundle.id == staged.bundle.id,
              importingIncoming.insert(staged.directory.path).inserted else { throw PeerTransferError.integrity }
        defer {
            importingIncoming.remove(staged.directory.path)
            sealedIncoming.removeValue(forKey: staged.directory.path)
        }
        let verification = sealed.verification
        let verified: Set<URL>
        do {
            verified = try await withTaskCancellationHandler {
                try await verification.value
            } onCancel: {
                verification.cancel()
            }
        } catch let error as CorruptStaging {
            // Hold new offers before removing the damaged files and freeing their disk space.
            prioritizedRetryPath = sealed.directory.path
            try discardCorruptStaging(sealed.bundle, at: sealed.directory)
            throw error
        }
        try Task.checkCancellation()
        if prioritizedRetryPath == sealed.directory.path { prioritizedRetryPath = nil }
        let bundleID = sealed.bundle.id
        let importedItems = checkpoints[bundleID]?.importedItems ?? 0
        try await importer.run(bundle: sealed, startingAt: importedItems, verifiedFiles: verified, bridge: bridge) { count in
            await self.recordImportedItems(count, bundleID: bundleID)
            await onItem(count)
        }
        checkpoints[bundleID] = nil
        importedBundles.append(bundleID)
        if importedBundles.count > Wire.maximumInFlightBundles { importedBundles.removeFirst() }
        try? FileManager.default.removeItem(at: staged.directory)
    }

    private func recordImportedItems(_ count: Int, bundleID: String) {
        checkpoints[bundleID, default: Checkpoint()].importedItems = count
    }

    private func remainingImportBytes(_ bundle: Wire.Bundle) -> Int64 {
        let imported = checkpoints[bundle.id]?.importedItems ?? 0
        return bundle.manifest.items.dropFirst(imported).reduce(0) { total, item in
            total + item.resources.reduce(0) { $0 + $1.size }
        }
    }

    func discardSession(_ sessionID: UUID) {
        guard self.sessionID == sessionID else { return }
        try? discardOutgoing(sessionID: sessionID)
        checkpoints.removeAll()
        importedBundles.removeAll()
        incomingJob = nil
        self.sessionID = nil
        if let root { try? FileManager.default.removeItem(at: incomingRoot(sessionID, at: root)) }
        stagingLeases.removeAll()
    }

    func cancelInputVerification() {
        incoming?.verification.cancel()
        for bundle in sealedIncoming.values { bundle.verification.cancel() }
    }

    func releaseSealedIncoming() async {
        prioritizedRetryPath = nil
        let paths = sealedIncoming.keys.filter { !importingIncoming.contains($0) }
        let bundles = paths.compactMap { sealedIncoming.removeValue(forKey: $0) }
        for bundle in bundles { bundle.verification.cancel() }
        for bundle in bundles {
            await finishVerifying(bundle.verification, bundle: bundle.bundle, directory: bundle.directory)
        }
    }

    func closeIncoming() async throws {
        guard let previous = incoming else { return }
        incoming = nil
        previous.verification.cancel()
        let closeResult = Result { try previous.file?.close() }
        await finishVerifying(previous.verification.task, bundle: previous.bundle, directory: previous.directory)
        try closeResult.get()
    }

    private func finishVerifying(_ task: Task<Set<URL>, Error>, bundle: Wire.Bundle, directory: URL) async {
        do { _ = try await task.value }
        catch is CorruptStaging { try? discardCorruptStaging(bundle, at: directory) }
        catch {}
    }

    private func discardCorruptStaging(_ bundle: Wire.Bundle, at directory: URL) throws {
        // A verified Photos prefix can survive a restart of the damaged byte stream.
        checkpoints[bundle.id]?.offset = 0
        do { try FileManager.default.removeItem(at: directory) }
        catch where Self.isMissingFile(error) {}
    }

    private static func isMissingFile(_ error: Error) -> Bool {
        let error = error as NSError
        return (error.domain == NSCocoaErrorDomain && [NSFileNoSuchFileError, NSFileReadNoSuchFileError].contains(error.code))
            || (error.domain == NSPOSIXErrorDomain && error.code == Int(ENOENT))
    }

    func closeOutgoing() {
        try? outgoingReader?.file.close()
        outgoingReader = nil
    }

    static func resourceBytesFitBatch(_ sizes: [Int64], offset: Int64) throws -> Bool {
        guard offset >= 0, offset <= Wire.maximumBundleBytes, !sizes.isEmpty else { throw PeerTransferError.invalidManifest }
        var total: Int64 = 0
        for size in sizes {
            guard size > 0, size <= Wire.maximumBundleBytes - total else { throw PeerTransferError.invalidManifest }
            total += size
        }
        return total <= Wire.maximumBundleBytes - offset
    }

    private func outgoingDirectory(_ sessionID: UUID, at root: URL) -> URL {
        root.appendingPathComponent("outgoing").appendingPathComponent(sessionID.uuidString)
    }

    private func incomingRoot(_ sessionID: UUID, at root: URL) -> URL {
        root.appendingPathComponent("incoming").appendingPathComponent(sessionID.uuidString)
    }

    func discardIncoming(sessionID: UUID, jobID: UUID) throws {
        guard self.sessionID == sessionID, incomingJob == jobID, let root else { return }
        guard !openingIncoming else { throw PeerTransferError.busy }
        try setIncomingJob(nil, in: incomingRoot(sessionID, at: root))
    }

    private func setIncomingJob(_ jobID: UUID?, in sessionDirectory: URL) throws {
        if let previous = incomingJob, previous != jobID {
            guard incoming == nil, sealedIncoming.isEmpty else { throw PeerTransferError.busy }
            let directory = sessionDirectory.appendingPathComponent(previous.uuidString)
            do { try FileManager.default.removeItem(at: directory) }
            catch where Self.isMissingFile(error) {}
            checkpoints.removeAll()
            importedBundles.removeAll()
            prioritizedRetryPath = nil
        }
        incomingJob = jobID
    }

    static func requireSpace(at url: URL, bytes: Int64) throws {
        guard bytes >= 0, bytes <= Int64.max - Wire.diskReserve else { throw PeerTransferError.diskSpace }
        guard try availableSpace(at: url) >= bytes + Wire.diskReserve else { throw PeerTransferError.diskSpace }
    }

    static func availableSpace(at url: URL) throws -> Int64 {
        let values = try url.resourceValues(forKeys: [.volumeAvailableCapacityForImportantUsageKey, .volumeAvailableCapacityKey])
        return values.volumeAvailableCapacityForImportantUsage ?? values.volumeAvailableCapacity.map(Int64.init) ?? 0
    }

    nonisolated static func isDiskSpaceError(_ error: Error) -> Bool {
        var current = error
        for _ in 0..<16 {
            if case .diskSpace? = current as? PeerTransferError { return true }
            let ns = current as NSError
            if ns.domain == NSCocoaErrorDomain, ns.code == NSFileWriteOutOfSpaceError { return true }
            if ns.domain == NSPOSIXErrorDomain, ns.code == Int(ENOSPC) || ns.code == Int(EDQUOT) { return true }
            if ns.domain == PHPhotosErrorDomain, ns.code == PHPhotosError.notEnoughSpace.rawValue { return true }
            guard let underlying = ns.userInfo[NSUnderlyingErrorKey] as? Error else { return false }
            current = underlying
        }
        return false
    }

    private static func copy(_ source: URL, to output: FileHandle, count: Int64) throws {
        let input = try FileHandle(forReadingFrom: source)
        defer { try? input.close() }
        var remaining = count
        while remaining > 0 {
            try Task.checkCancellation()
            let copied = try autoreleasepool {
                let bytes = try input.read(upToCount: Int(min(1024 * 1024, remaining))) ?? Data()
                guard !bytes.isEmpty else { throw PeerTransferError.integrity }
                try output.write(contentsOf: bytes)
                return bytes.count
            }
            remaining -= Int64(copied)
        }
    }

}
