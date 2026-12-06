import CryptoKit
import Foundation
import XCTest
@testable import Watermelon

final class PeerPhotoLibraryBridgeTests: XCTestCase {
    func testRetryRechecksTheLibraryAfterIndexFailureWithoutReimport() async throws {
        let directory = try makeDirectory()
        defer { try? FileManager.default.removeItem(at: directory) }
        let resource = try makeResource(directory: directory)
        let calls = BridgeCalls()
        let first = makeBridge(importer: { _, _ in calls.record("import"); return "id" },
                               writeIndex: { _, _, _ in throw CocoaError(.fileWriteOutOfSpace) })
        let item = try PeerPhotoLibraryBridge.ImportItem(resources: [resource], creationDate: nil, verifiedFiles: [resource.fileURL])
        do { try await first.importAssets([item]); XCTFail("Index failure must fail the import") }
        catch CocoaError.fileWriteOutOfSpace { }
        let recovery = makeBridge(importer: { _, _ in XCTFail("Existing asset must not be imported again"); return "duplicate" },
                                  writeIndex: { _, _, _ in calls.record("index") },
                                  findCandidates: { _ in ["id"] })
        try await recovery.importAssets([item])
        XCTAssertEqual(calls.snapshot(), ["import", "index"])
    }

    func testPostImportContentMismatchIsIndexedButNeverAcknowledgedComplete() async throws {
        let directory = try makeDirectory()
        defer { try? FileManager.default.removeItem(at: directory) }
        let resource = try makeResource(directory: directory)
        let calls = BridgeCalls()
        let bridge = makeBridge(inspector: { _, planned in
            let source = try XCTUnwrap(planned.first)
            return .init(instances: [.init(role: source.role, slot: source.slot,
                resourceHash: Data(repeating: 1, count: 32), fileName: source.fileName, fileSize: source.fileSize,
                remoteRelativePath: source.remoteRelativePath, creationDateMs: nil)], modificationDateMs: nil)
        }, writeIndex: { _, _, _ in calls.record("index") })
        let item = try PeerPhotoLibraryBridge.ImportItem(resources: [resource], creationDate: nil, verifiedFiles: [resource.fileURL])
        do { try await bridge.importAssets([item]); XCTFail("Changed bytes") }
        catch { }
        XCTAssertEqual(calls.snapshot(), ["index"])
    }

    private func makeBridge(
        importer: @escaping PeerPhotoLibraryBridge.Importer = { _, _ in "id" },
        inspector: @escaping PeerPhotoLibraryBridge.Inspector = { _, planned in .init(instances: planned, modificationDateMs: nil) },
        writeIndex: @escaping PeerPhotoLibraryBridge.IndexWriter = { _, _, _ in },
        findCandidates: @escaping PeerPhotoLibraryBridge.CandidateFinder = { _ in [] }
    ) -> PeerPhotoLibraryBridge {
        PeerPhotoLibraryBridge(fetchAssets: { _ in [] }, importer: importer, inspector: inspector, writeIndex: writeIndex, findCandidates: findCandidates)
    }

    private func makeDirectory() throws -> URL {
        let url = FileManager.default.temporaryDirectory.appendingPathComponent("peer-bridge-test-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: url, withIntermediateDirectories: true)
        return url
    }

    private func makeResource(directory: URL) throws -> PeerPhotoResourceFile {
        let data = Data("test original bytes".utf8)
        let url = directory.appendingPathComponent("original.jpg")
        try data.write(to: url)
        return .init(role: ResourceTypeCode.photo, slot: 0, hashHex: Data(SHA256.hash(data: data)).hexString,
                     fileName: "original.jpg", size: Int64(data.count), fileURL: url)
    }
}

private final class BridgeCalls: @unchecked Sendable {
    private let lock = NSLock()
    private var values: [String] = []
    func record(_ value: String) { lock.lock(); defer { lock.unlock() }; values.append(value) }
    func snapshot() -> [String] { lock.lock(); defer { lock.unlock() }; return values }
}
