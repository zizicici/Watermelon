import Foundation

enum PeerLibraryError: String, Error, Codable, LocalizedError, Sendable {
    case unavailable, invalidRequest, invalidResponse, tooLarge, stale
    case busy, denied, notFound, integrity, failed, disconnected, timeout

    var errorDescription: String? {
        switch self {
        case .unavailable: String(localized: "peer.library.error.unavailable")
        case .invalidRequest: String(localized: "peer.library.error.invalidRequest")
        case .invalidResponse: String(localized: "peer.library.error.invalidResponse")
        case .tooLarge: String(localized: "peer.library.error.tooLarge")
        case .stale: String(localized: "peer.library.error.stale")
        case .busy: String(localized: "peer.library.error.busy")
        case .denied: String(localized: "peer.library.error.denied")
        case .notFound: String(localized: "peer.library.error.notFound")
        case .integrity: String(localized: "peer.library.error.integrity")
        case .failed: String(localized: "peer.library.error.failed")
        case .disconnected: String(localized: "peer.library.error.disconnected")
        case .timeout: String(localized: "peer.library.error.timeout")
        }
    }
}

enum PeerLibraryProtocol {
    static let maximumAssetsPerPage = 64
    static let maximumResourcesPerAsset = 64
    static let maximumResourcesPerPage = 256
    static let maximumMutationHandles = 128
    static let maximumConcurrentRequests = 8
    static let maximumReadLeases = 8
    static let chunkBytes = 32 * 1024
    static let maximumThumbnailBytes: Int64 = 8 * 1024 * 1024
    static let maximumResourceBytes: Int64 = 64 * 1024 * 1024 * 1024
    static let maximumMetadataResourceBytes: Int64 = 1 << 50

    enum MediaKind: String, Codable, Sendable { case photo, video, livePhoto }
    enum IndexState: String, Codable, Sendable { case pending, ready }

    struct Resource: Codable, Equatable, Sendable {
        let role: Int
        let slot: Int
        let originalName: String
        let size: Int64?
        let hashHex: String?

        func validate() throws {
            guard (1...255).contains(role), (0..<maximumResourcesPerAsset).contains(slot),
                  !originalName.isEmpty, originalName.utf8.count <= 255,
                  !originalName.contains("/"), !originalName.contains("\\"), !originalName.contains("\0"),
                  originalName != ".", originalName != "..",
                  size.map({ $0 >= 0 && $0 <= maximumMetadataResourceBytes }) ?? true,
                  hashHex.map(PeerTransferProtocol.validHash) ?? true else { throw PeerLibraryError.invalidResponse }
        }
    }

    struct Asset: Codable, Equatable, Sendable {
        let handle: String
        let creationDateMs: Int64?
        let mediaKind: MediaKind
        let width: Int
        let height: Int
        let durationMs: Int64?
        let fingerprintHex: String?
        let resources: [Resource]
        let indexState: IndexState
        var totalSizeBytes: Int64? = nil
        var modificationDateMs: Int64? = nil

        func validate() throws {
            guard validHandle(handle), creationDateMs.map(validDateMilliseconds) ?? true,
                  modificationDateMs.map(validDateMilliseconds) ?? true, width >= 0, width <= 1_000_000, height >= 0, height <= 1_000_000,
                  durationMs.map({ $0 >= 0 }) ?? true,
                  fingerprintHex.map(PeerTransferProtocol.validHash) ?? true,
                  totalSizeBytes.map({ $0 >= 0 && $0 <= maximumMetadataResourceBytes * Int64(maximumResourcesPerAsset) }) ?? true,
                  indexState != .pending || fingerprintHex == nil,
                  resources.count <= maximumResourcesPerAsset,
                  Set(resources.map { "\($0.role):\($0.slot)" }).count == resources.count else {
                throw PeerLibraryError.invalidResponse
            }
            for resource in resources { try resource.validate() }
            if indexState == .ready {
                guard fingerprintHex != nil, !resources.isEmpty,
                      resources.allSatisfy({ $0.hashHex != nil && $0.size != nil }) else {
                    throw PeerLibraryError.invalidResponse
                }
                if let totalSizeBytes {
                    guard totalSizeBytes == resources.reduce(0, { $0 + ($1.size ?? 0) }) else { throw PeerLibraryError.integrity }
                }
                let tokens = resources.filter { $0.role != ResourceTypeCode.adjustmentData }
                    .map { "\($0.role)|\($0.slot)|\($0.hashHex!)" }.sorted().joined(separator: "\n")
                guard !tokens.isEmpty, PeerTransferProtocol.digest(Data(tokens.utf8)) == fingerprintHex else {
                    throw PeerLibraryError.integrity
                }
            }
        }
    }

    struct ListRequest: Codable, Equatable, Sendable {
        var cursor: String? = nil
        var expectedRevision: String? = nil
        var limit: Int = maximumAssetsPerPage
        var sinceRevision: String? = nil

        func validate() throws {
            guard (1...maximumAssetsPerPage).contains(limit),
                  cursor.map({ validToken($0, maximum: 256) }) ?? true,
                  expectedRevision.map(validRevision) ?? true,
                  sinceRevision.map(validRevision) ?? true,
                  cursor == nil || expectedRevision != nil else { throw PeerLibraryError.invalidRequest }
        }
    }

    struct Page: Codable, Equatable, Sendable {
        let revision: String
        var assets: [Asset]
        var nextCursor: String? = nil
        var baseRevision: String? = nil
        var removedHandles: [String]? = nil

        func validate(for request: ListRequest) throws {
            let removed = removedHandles ?? []
            guard validRevision(revision), assets.count + removed.count <= request.limit,
                  baseRevision == nil ? removedHandles == nil : baseRevision == request.sinceRevision,
                  nextCursor.map({ validToken($0, maximum: 256) }) ?? true,
                  nextCursor == nil || nextCursor != request.cursor,
                  removed.allSatisfy(validHandle),
                  Set(assets.map(\.handle) + removed).count == assets.count + removed.count else {
                throw PeerLibraryError.invalidResponse
            }
            guard assets.reduce(0, { $0 + $1.resources.count }) <= maximumResourcesPerPage else { throw PeerLibraryError.tooLarge }
            if let expected = request.expectedRevision, expected != revision { throw PeerLibraryError.stale }
            for asset in assets { try asset.validate() }
        }
    }

    enum ReadTarget: Codable, Equatable, Sendable {
        case thumbnail
        case original(role: Int, slot: Int)
    }

    struct ReadRequest: Codable, Equatable, Sendable {
        let handle: String
        let target: ReadTarget
        let expectedRevision: String
        let offset: Int64
        let count: Int
        var readID: UUID? = nil

        func validate() throws {
            guard validHandle(handle), validRevision(expectedRevision), offset >= 0,
                  offset <= maximumResourceBytes, (1...chunkBytes).contains(count) else {
                throw PeerLibraryError.invalidRequest
            }
            if case .thumbnail = target, offset > maximumThumbnailBytes || readID != nil { throw PeerLibraryError.invalidRequest }
            if case .original(let role, let slot) = target {
                guard readID != nil, (1...255).contains(role), (0..<maximumResourcesPerAsset).contains(slot) else {
                    throw PeerLibraryError.invalidRequest
                }
            }
        }
    }

    struct ReadChunk: Codable, Equatable, Sendable {
        let revision: String
        let offset: Int64
        let totalBytes: Int64
        let bytes: Data
        var hashHex: String? = nil

        func validate(for request: ReadRequest) throws {
            guard revision == request.expectedRevision else { throw PeerLibraryError.stale }
            if case .thumbnail = request.target, totalBytes > maximumThumbnailBytes { throw PeerLibraryError.tooLarge }
            guard offset == request.offset, totalBytes >= 0, totalBytes <= maximumResourceBytes,
                  offset <= totalBytes, bytes.count <= request.count,
                  Int64(bytes.count) <= totalBytes - offset,
                  !bytes.isEmpty || offset == totalBytes,
                  hashHex.map(PeerTransferProtocol.validHash) ?? true else { throw PeerLibraryError.invalidResponse }
        }
    }

    enum Operation: String, Codable, Sendable { case list, read, prepareComparison, requestExport, delete }
    struct ExportPlan: Codable, Equatable, Sendable {
        let id: UUID
        let offset: Int

        func validate() throws {
            guard offset >= 0, offset < PeerTransferProtocol.maximumSelectedItems else { throw PeerLibraryError.invalidRequest }
        }
    }

    struct DeleteTarget: Codable, Sendable {
        let handle: String
        let creationDateMs: Int64?
        let modificationDateMs: Int64?

        func matches(creationDateMs: Int64?, modificationDateMs: Int64?) -> Bool {
            self.creationDateMs == creationDateMs && self.modificationDateMs == modificationDateMs
        }
    }

    struct Request: Codable, Sendable {
        let operation: Operation
        var listing: ListRequest? = nil
        var reading: ReadRequest? = nil
        var handles: [String]? = nil
        var exportPlan: ExportPlan? = nil
        var deleteTargets: [DeleteTarget]? = nil

        func validate() throws {
            guard deleteTargets == nil || operation == .delete else { throw PeerLibraryError.invalidRequest }
            switch operation {
            case .list:
                guard let listing, reading == nil, handles == nil, exportPlan == nil else { throw PeerLibraryError.invalidRequest }
                try listing.validate()
            case .read:
                guard let reading, listing == nil, handles == nil, exportPlan == nil else { throw PeerLibraryError.invalidRequest }
                try reading.validate()
            case .prepareComparison:
                guard listing == nil, reading == nil, exportPlan == nil else { throw PeerLibraryError.invalidRequest }
                if let handles { try validateHandles(handles) }
            case .requestExport:
                guard listing == nil, reading == nil, let handles, let exportPlan else { throw PeerLibraryError.invalidRequest }
                try validateHandles(handles)
                try exportPlan.validate()
            case .delete:
                guard listing == nil, reading == nil, exportPlan == nil, handles == nil,
                      let deleteTargets, deleteTargets.allSatisfy({
                        ($0.creationDateMs.map(validDateMilliseconds) ?? true)
                            && ($0.modificationDateMs.map(validDateMilliseconds) ?? true)
                      }) else { throw PeerLibraryError.invalidRequest }
                try validateHandles(deleteTargets.map(\.handle))
            }
        }
    }

    struct Reply: Codable, Sendable {
        let operation: Operation
        var error: PeerLibraryError? = nil
        var page: Page? = nil
        var chunk: ReadChunk? = nil
        var cancelled: Bool? = nil

        func validate(for request: Request) throws {
            guard operation == request.operation,
                  cancelled == nil || (cancelled == true && operation == .delete && request.deleteTargets != nil) else {
                throw PeerLibraryError.invalidResponse
            }
            if error != nil {
                guard page == nil, chunk == nil, cancelled == nil else { throw PeerLibraryError.invalidResponse }
                return
            }
            switch operation {
            case .list:
                guard let page, let listing = request.listing, chunk == nil else { throw PeerLibraryError.invalidResponse }
                try page.validate(for: listing)
            case .read:
                guard let chunk, let reading = request.reading, page == nil else { throw PeerLibraryError.invalidResponse }
                try chunk.validate(for: reading)
            case .prepareComparison, .requestExport, .delete:
                guard page == nil, chunk == nil else { throw PeerLibraryError.invalidResponse }
            }
        }
    }

    struct Event: Codable, Sendable {
        var cancelledRequestID: UInt64? = nil
        var releaseReadID: UUID? = nil

        func validate() throws {
            guard (cancelledRequestID == nil) != (releaseReadID == nil),
                  cancelledRequestID.map({ $0 > 0 }) ?? true else { throw PeerLibraryError.invalidRequest }
        }
    }

    static func validDateMilliseconds(_ value: Int64) -> Bool {
        (-62_135_596_800_000...253_402_300_799_999).contains(value)
    }
    static func validHandle(_ value: String) -> Bool { validToken(value, maximum: 512) }
    static func validRevision(_ value: String) -> Bool { validToken(value, maximum: 128) }
    static func validToken(_ value: String, maximum: Int) -> Bool {
        !value.isEmpty && value.utf8.count <= maximum && !value.contains("\0")
    }
    static func validateHandles(_ handles: [String]) throws {
        guard !handles.isEmpty, handles.count <= maximumMutationHandles,
              handles.allSatisfy(validHandle), Set(handles).count == handles.count else {
            throw PeerLibraryError.invalidRequest
        }
    }
    static func encode<T: Encodable>(_ value: T) throws -> Data {
        let encoder = JSONEncoder()
        encoder.outputFormatting = .withoutEscapingSlashes
        let data = try encoder.encode(value)
        guard data.count <= PeerDeviceProtocol.maximumPayload else { throw PeerLibraryError.tooLarge }
        return data
    }
    static func decode<T: Decodable>(_ type: T.Type, _ data: Data) throws -> T {
        guard data.count <= PeerDeviceProtocol.maximumPayload else { throw PeerLibraryError.tooLarge }
        do { return try JSONDecoder().decode(type, from: data) }
        catch { throw PeerLibraryError.invalidRequest }
    }
}
