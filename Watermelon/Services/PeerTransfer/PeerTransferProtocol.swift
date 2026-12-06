import CryptoKit
import Foundation

enum PeerTransferError: LocalizedError {
    case invalidManifest, integrity, diskSpace, busy, declined, disconnected, timedOut, incompatible, missingSelection, selectionChanged, photoAccess
    case stagingRetryFailed
    case remote(String), initialOfferRejected(String)

    var errorDescription: String? {
        switch self {
        case .invalidManifest: String(localized: "peer.transfer.error.manifest")
        case .integrity: String(localized: "peer.transfer.error.integrity")
        case .stagingRetryFailed: String(localized: "peer.transfer.error.stagingRetryFailed")
        case .diskSpace: String(localized: "peer.transfer.error.space")
        case .busy: String(localized: "peer.transfer.error.busy")
        case .declined: String(localized: "peer.transfer.error.declined")
        case .disconnected: String(localized: "peer.error.disconnected")
        case .timedOut: String(localized: "peer.error.timeout")
        case .incompatible: String(localized: "peer.error.incompatible")
        case .missingSelection: String(localized: "peer.transfer.error.selection")
        case .selectionChanged: String(localized: "peer.transfer.error.selectionChanged")
        case .photoAccess: String(localized: "peer.transfer.error.photoAccess")
        case .remote(let value), .initialOfferRejected(let value): String(value.prefix(300))
        }
    }
}

enum PeerTransferProtocol {
    enum Interruption: UInt8 {
        case pause, stop

        init?(payload: Data) {
            guard payload.count == 1, let byte = payload.first else { return nil }
            self.init(rawValue: byte)
        }
    }
    static let targetBundleBytes: Int64 = 128 * 1024 * 1024
    static let maximumBundleBytes: Int64 = 64 * 1024 * 1024 * 1024
    static let maximumResources = 128
    static let maximumSelectedItems = 1_000_000
    static let chunkBytes = 48 * 1024
    static let windowSize = 16
    static let maximumInFlightWindows = 8
    static let maximumInFlightBundles = 8
    static let diskReserve: Int64 = 256 * 1024 * 1024
    struct Resource: Codable, Equatable, Sendable {
        let role: Int
        let slot: Int
        let hashHex: String
        let fileName: String
        let size: Int64
        let offset: Int64
    }

    struct Item: Codable, Equatable, Sendable {
        let id: String
        let creationDate: Date?
        let resources: [Resource]

        var importIdentity: PeerTransferImportIdentity {
            .init(contentID: id, creationDate: creationDate)
        }

        static func identifier(_ resources: [Resource]) -> String {
            digest(Data(resources.map { "\($0.role)|\($0.slot)|\($0.hashHex)" }.sorted().joined(separator: "\n").utf8))
        }

        func validatedEndOffset(from start: Int64, byteCount: Int64) throws -> Int64 {
            guard !resources.isEmpty,
                  creationDate.map({ $0.timeIntervalSince1970.isFinite && abs($0.timeIntervalSince1970) < Double(Int64.max / 1_000) }) ?? true,
                  Set(resources.map { "\($0.role):\($0.slot)" }).count == resources.count else {
                throw PeerTransferError.invalidManifest
            }
            var offset = start
            for resource in resources {
                guard resource.role > 0, resource.role <= 255,
                      resource.slot >= 0, resource.slot < maximumResources, validHash(resource.hashHex),
                      !resource.fileName.isEmpty, resource.fileName.utf8.count <= 255,
                      !resource.fileName.contains("/"), !resource.fileName.contains("\\"),
                      !resource.fileName.contains("\0"), resource.fileName != ".", resource.fileName != "..",
                      resource.offset == offset, resource.size > 0, resource.size <= byteCount - offset else {
                    throw PeerTransferError.invalidManifest
                }
                offset += resource.size
            }
            return offset
        }
    }

    struct Manifest: Codable, Equatable, Sendable {
        let jobID: UUID
        let totalItems: Int
        let items: [Item]
        let byteCount: Int64
        var sourceStart = 0
        var finalBatch = false

        func sentItemPosition(at offset: Int64) -> Double {
            if finalBatch && offset == byteCount { return Double(totalItems) }
            var position = Double(sourceStart)
            for item in items {
                guard let first = item.resources.first, let last = item.resources.last else { break }
                let end = last.offset + last.size
                if offset < end {
                    return position + Double(offset - first.offset) / Double(end - first.offset)
                }
                position += 1
            }
            return position
        }

        static func emptyOfferSize(jobID: UUID, totalItems: Int, sourceStart: Int) throws -> Int {
            let empty = Manifest(jobID: jobID, totalItems: totalItems, items: [], byteCount: 0, sourceStart: sourceStart)
            return try PeerTransferProtocol.encode(Request(operation: .offer, manifest: empty,
                                                            bundleID: String(repeating: "0", count: 64))).count
        }

        fileprivate func validateLayout() throws {
            guard totalItems > 0, totalItems <= maximumSelectedItems,
                  sourceStart >= 0, sourceStart <= totalItems - items.count,
                  !items.isEmpty, items.count <= totalItems, items.count <= maximumResources,
                  Set(items.map(\.id)).count == items.count,
                  byteCount > 0, byteCount <= maximumBundleBytes else { throw PeerTransferError.invalidManifest }
            var offset: Int64 = 0
            var count = 0
            for item in items {
                count += item.resources.count
                guard count <= maximumResources, validHash(item.id), item.id == Item.identifier(item.resources) else {
                    throw PeerTransferError.invalidManifest
                }
                offset = try item.validatedEndOffset(from: offset, byteCount: byteCount)
            }
            guard offset == byteCount else { throw PeerTransferError.invalidManifest }
        }
    }

    struct Bundle: Equatable, Sendable {
        let manifest: Manifest
        let id: String

        init(_ manifest: Manifest, claimedID: String? = nil) throws {
            try manifest.validateLayout()
            let id = PeerTransferProtocol.digest(try PeerTransferProtocol.encode(manifest))
            guard claimedID == nil || claimedID == id else { throw PeerTransferError.invalidManifest }
            self.manifest = manifest
            self.id = id
        }

        func offerPayload() throws -> Data {
            try PeerTransferProtocol.encode(Request(operation: .offer, manifest: manifest, bundleID: id))
        }
    }

    struct Request: Codable, Sendable {
        enum Operation: String, Codable { case offer, finish }
        let operation: Operation
        let manifest: Manifest?
        let bundleID: String
    }

    struct Reply: Codable, Sendable {
        enum Status: String, Codable { case ready, checkpoint, received, imported, rejected, failed, reset, retryBundle, deferredForRetry }
        let status: Status
        var offset: Int64 = 0
        var importedItems: Int = 0
        var message: String?
    }

    static func encode<T: Encodable>(_ value: T) throws -> Data {
        let encoder = JSONEncoder()
        encoder.outputFormatting = .sortedKeys
        let data = try encoder.encode(value)
        guard data.count <= PeerDeviceProtocol.maximumPayload else { throw PeerTransferError.invalidManifest }
        return data
    }

    static func decode<T: Decodable>(_ type: T.Type, _ data: Data) throws -> T {
        guard data.count <= PeerDeviceProtocol.maximumPayload else { throw PeerTransferError.invalidManifest }
        do { return try JSONDecoder().decode(type, from: data) }
        catch { throw PeerTransferError.invalidManifest }
    }

    static func chunk(offset: Int64, bytes: Data) throws -> Data {
        guard offset >= 0, !bytes.isEmpty, bytes.count <= chunkBytes else { throw PeerTransferError.invalidManifest }
        var result = Data((0..<8).reversed().map { UInt8(truncatingIfNeeded: UInt64(offset) >> ($0 * 8)) })
        result.append(bytes)
        return result
    }

    static func decodeChunk(_ data: Data) throws -> (Int64, Data) {
        guard data.count > 8, data.count <= chunkBytes + 8 else { throw PeerTransferError.invalidManifest }
        let offset = data.prefix(8).reduce(UInt64(0)) { ($0 << 8) | UInt64($1) }
        guard offset <= UInt64(Int64.max) else { throw PeerTransferError.invalidManifest }
        return (Int64(offset), Data(data.dropFirst(8)))
    }

    static func digest(_ data: Data) -> String { SHA256.hash(data: data).map { String(format: "%02x", $0) }.joined() }
    static func validHash(_ value: String) -> Bool {
        value.utf8.count == 64 && value.utf8.allSatisfy { (48...57).contains($0) || (97...102).contains($0) }
    }

    static func decodeHash(_ hex: String) -> Data? {
        guard hex.utf8.count == 64 else { return nil }
        func nibble(_ byte: UInt8) -> UInt8? {
            switch byte {
            case 48...57: return byte - 48
            case 97...102: return byte - 97 + 10
            default: return nil
            }
        }
        var result = Data(count: 32)
        let valid = result.withUnsafeMutableBytes { (output: UnsafeMutableRawBufferPointer) in
            var input = hex.utf8.makeIterator()
            for index in output.indices {
                guard let first = input.next(), let second = input.next(),
                      let high = nibble(first), let low = nibble(second) else { return false }
                output[index] = (high << 4) | low
            }
            return true
        }
        return valid ? result : nil
    }
}
