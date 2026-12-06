import Foundation
import XCTest
@testable import Watermelon

final class PeerTransferDiskStoreTests: XCTestCase {
    private typealias Wire = PeerTransferProtocol
    private let session = UUID()

    func testManifestRejectsGapsDuplicateSlotsUnsafeNamesAndOversizedTotals() throws {
        let valid = manifest()
        XCTAssertNoThrow(try Wire.Bundle(valid).offerPayload())
        XCTAssertThrowsError(try Wire.Bundle(valid, claimedID: String(repeating: "1", count: 64)))
        for resource in [resource(offset: 1), resource(fileName: "../photo.jpg"), resource(size: 0),
                         resource(size: Wire.maximumBundleBytes + 1)] {
            XCTAssertThrowsError(try Wire.Bundle(manifest(resources: [resource])))
        }
        XCTAssertThrowsError(try Wire.Bundle(manifest(resources: [resource(), resource(offset: 4)])))
        let excessive = Wire.Manifest(jobID: UUID(), totalItems: Wire.maximumSelectedItems + 1,
                                      items: valid.items, byteCount: valid.byteCount)
        XCTAssertThrowsError(try Wire.Bundle(excessive))
    }

    func testCorruptBundleCannotReachImporterOrImportedReceipt() async throws {
        let root = try directory()
        defer { try? FileManager.default.removeItem(at: root) }
        let store = PeerTransferDiskStore(root: root)
        let payloads = [Data([1, 2, 3, 4]), Data([5, 6, 7, 8]), Data([9, 10, 11, 12])]
        let items = payloads.enumerated().map { index, bytes in
            let resource = Wire.Resource(role: ResourceTypeCode.photo, slot: 0, hashHex: Wire.digest(bytes),
                fileName: "photo-\(index).jpg", size: Int64(bytes.count), offset: Int64(index * 4))
            return Wire.Item(id: Wire.Item.identifier([resource]), creationDate: nil, resources: [resource])
        }
        let offer = try Wire.Bundle(.init(jobID: UUID(), totalItems: items.count + 1, items: items, byteCount: 12))
        _ = try await store.beginIncoming(sessionID: session, bundle: offer)
        _ = try await store.appendIncoming(offset: 0, bytes: Data([1, 2, 3, 4, 5, 6]))
        let checkpoint = try await store.checkpoint()
        XCTAssertEqual(checkpoint, 6)
        _ = try await store.appendIncoming(offset: 6, bytes: Data([255, 255, 255]))
        try await store.closeIncoming()
        let partial = try await store.beginIncoming(sessionID: session, bundle: offer)
        XCTAssertEqual(partial.offset, 6)
        _ = try await store.appendIncoming(offset: partial.offset, bytes: Data([7, 8, 9, 10, 11, 255]))
        let bridge = PeerPhotoLibraryBridge(fetchAssets: { _ in [] }, importer: { _, _ in
            XCTFail("Corrupt resource reached Photos seam")
            throw PeerTransferError.integrity
        }, inspector: { _, planned in .init(instances: planned, modificationDateMs: nil) }, writeIndex: { _, _, _ in
            XCTFail("Corrupt resource was indexed")
        })
        let bundle = try await store.sealIncoming(sessionID: session, bundleID: offer.id)
        for (item, expected) in zip(items, [payloads[0], payloads[1], Data([9, 10, 11, 255])]) {
            let resource = try XCTUnwrap(item.resources.first)
            let file = PeerTransferDiskStore.incomingResourceURL(directory: bundle.directory, resource: resource)
            XCTAssertEqual(try Data(contentsOf: file), expected)
        }
        let nextPayload = Data([13, 14, 15, 16])
        let nextResource = Wire.Resource(role: ResourceTypeCode.photo, slot: 0, hashHex: Wire.digest(nextPayload),
                                         fileName: "next.jpg", size: Int64(nextPayload.count), offset: 0)
        let nextItem = Wire.Item(id: Wire.Item.identifier([nextResource]), creationDate: nil, resources: [nextResource])
        let next = try Wire.Bundle(.init(jobID: offer.manifest.jobID, totalItems: offer.manifest.totalItems,
            items: [nextItem], byteCount: nextResource.size, sourceStart: items.count, finalBatch: true))
        _ = try await store.beginIncoming(sessionID: session, bundle: next)
        _ = try await store.appendIncoming(offset: 0, bytes: Data(nextPayload.prefix(2)))
        _ = try await store.checkpoint()
        try await store.closeIncoming()

        do {
            try await store.importSealed(sessionID: session, bundle: bundle, bridge: bridge) { _ in
                XCTFail("Corrupt resource counted as imported")
            }
            XCTFail("Corrupt resource accepted")
        } catch let error as PeerTransferDiskStore.CorruptStaging {
            guard case let .contentHashMismatch(name, expected, actual)? = error.cause as? RestoreIntegrityError else {
                return XCTFail("Expected a failed resource hash, got \(error.cause)")
            }
            XCTAssertEqual(name, "photo-2.jpg")
            XCTAssertEqual(expected, Wire.digest(payloads[2]))
            XCTAssertEqual(actual, Wire.digest(Data([9, 10, 11, 255])))
        }
        XCTAssertFalse(FileManager.default.fileExists(atPath: bundle.directory.path))
        do {
            _ = try await store.beginIncoming(sessionID: session, bundle: next)
            XCTFail("Later bundle resumed before retransmission was verified")
        } catch is PeerTransferDiskStore.DeferredForRetry {}

        let resumed = try await store.beginIncoming(sessionID: session, bundle: offer)
        XCTAssertEqual(resumed.offset, 0)
        XCTAssertFalse(resumed.imported)
        _ = try await store.appendIncoming(offset: 0, bytes: Data(payloads.joined()))
        let retransmitted = try await store.sealIncoming(sessionID: session, bundleID: offer.id)
        let recovery = PeerPhotoLibraryBridge(fetchAssets: { _ in [] }, importer: { _, _ in
            return "recovered-photo"
        }, inspector: { _, planned in .init(instances: planned, modificationDateMs: nil) }, writeIndex: { _, _, _ in })
        try await store.importSealed(sessionID: session, bundle: retransmitted, bridge: recovery) { _ in }

        let nextResume = try await store.beginIncoming(sessionID: session, bundle: next)
        XCTAssertEqual(nextResume.offset, 2)
        try await store.closeIncoming()

        let nextDirectory = bundle.directory.deletingLastPathComponent().appendingPathComponent(next.id)
        try Data(nextPayload.prefix(1)).write(to: PeerTransferDiskStore.incomingResourceURL(directory: nextDirectory,
                                                                                            resource: nextResource))
        let rebuilt = try await store.beginIncoming(sessionID: session, bundle: next)
        XCTAssertEqual(rebuilt.offset, 0)
        XCTAssertFalse(rebuilt.imported)
        _ = try await store.appendIncoming(offset: 0, bytes: Data(nextPayload.prefix(2)))
        _ = try await store.checkpoint()
        try await store.closeIncoming()
        await store.discardSession(session)
        let fresh = try await store.beginIncoming(sessionID: UUID(), bundle: next)
        XCTAssertEqual(fresh.offset, 0)
        XCTAssertFalse(fresh.imported)
        try await store.closeIncoming()
    }

    func testDeferredAssetIsReusedAcrossBundleBoundaryWithinSession() async throws {
        let root = try directory()
        defer { try? FileManager.default.removeItem(at: root) }
        let transferDirectory = root.appendingPathComponent("transfers")
        let store = PeerTransferDiskStore(root: transferDirectory)
        let bytes = Data([1])
        let prepare: @Sendable (String, Bool) async throws -> PeerPreparedPhotoAsset = { identifier, _ in
            let url = root.appendingPathComponent(UUID().uuidString)
            try bytes.write(to: url)
            let date = Date(timeIntervalSince1970: identifier == "deferred" ? 100 : 200)
            return .init(creationDate: date, resources: [
                .init(role: ResourceTypeCode.photo, slot: 0, hashHex: Wire.digest(bytes),
                    fileName: "photo.jpg", size: Int64(bytes.count), fileURL: url)
            ])
        }
        _ = try await store.resumeOutbox(sessionID: session, identifiers: ["first", "deferred"], allowNetworkAccess: false)
        XCTAssertFalse(FileManager.default.fileExists(atPath: transferDirectory.path))
        let first = try await store.prepareBatch(sessionID: session, prepareAsset: prepare)
        XCTAssertTrue(FileManager.default.fileExists(atPath: transferDirectory.path))
        let sealed = try XCTUnwrap(first)
        let original = try await store.outgoingChunk(sessionID: session, bundleID: sealed.bundle.id, offset: 0, count: bytes.count)
        XCTAssertEqual(original, bytes)
        _ = try await store.completeOutgoing(sessionID: session, bundleID: sealed.bundle.id)

        let next = try await store.prepareBatch(sessionID: session) { _, _ in
            XCTFail("Deferred asset was exported twice")
            throw PeerTransferError.integrity
        }
        XCTAssertEqual(next?.bundle.manifest.jobID, sealed.bundle.manifest.jobID)
        XCTAssertEqual(next?.bundle.manifest.sourceStart, 1)
        XCTAssertEqual(next?.bundle.manifest.finalBatch, true)
    }

    private func resource(size: Int64 = 4, offset: Int64 = 0, fileName: String = "photo.jpg") -> Wire.Resource {
        .init(role: ResourceTypeCode.photo, slot: 0, hashHex: String(repeating: "0", count: 64),
              fileName: fileName, size: size, offset: offset)
    }

    private func manifest(resources: [Wire.Resource]? = nil) -> Wire.Manifest {
        let resources = resources ?? [resource()]
        let item = Wire.Item(id: Wire.Item.identifier(resources), creationDate: nil, resources: resources)
        return .init(jobID: UUID(), totalItems: 1, items: [item], byteCount: resources.reduce(0) { $0 + $1.size })
    }

    private func directory() throws -> URL {
        let url = FileManager.default.temporaryDirectory.appendingPathComponent("peer-disk-test-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: url, withIntermediateDirectories: true)
        return url
    }
}
