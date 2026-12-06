import XCTest
@testable import Watermelon

final class PeerLibraryLocalServiceTests: XCTestCase {
    private func makeService(
        inspect: @escaping @Sendable (Set<String>) async -> [String: PeerLibraryLocalService.AssetState] = {
            Dictionary(uniqueKeysWithValues: $0.map { ($0, .init(modificationDateMs: nil)) })
        },
        load: @escaping @Sendable (UUID?) async throws -> PeerLibraryLocalService.AssetUpdate
    ) -> PeerLibraryLocalService {
        let bridge = PeerPhotoLibraryBridge(fetchAssets: { _ in [] }, importer: { _, _ in throw PeerLibraryError.unavailable },
            inspector: { _, _ in throw PeerLibraryError.unavailable }, writeIndex: { _, _, _ in })
        return PeerLibraryLocalService(bridge: bridge, loadAssets: load,
            fetchAssets: { _ in [] }, export: { _, _ in }, remove: { _ in },
            inspectAssets: inspect,
            hasPhotoAccess: { true })
    }

    private static func asset(_ id: String, resources: [PeerLibraryProtocol.Resource] = []) -> PeerLibraryProtocol.Asset {
        .init(handle: id, creationDateMs: nil, mediaKind: .photo, width: 1, height: 1,
              durationMs: nil, fingerprintHex: nil, resources: resources, indexState: .pending)
    }

    func testMutationKeepsItsCapturedTargetStateWhileTheCatalogIsReplaced() async throws {
        let library = MutableCatalog(handles: ["target", "other"])
        let gate = CatalogLoadGate()
        let service = makeService(inspect: { handles in
            await gate.wait()
            return await library.inspect(handles)
        }, load: { _ in await .init(revision: UUID(), isFull: true, assets: library.load()) })
        let initial = try await service.provider.list(.init())
        let mutation = Task { try await service.provider.delete?([.init(handle: "target", creationDateMs: 1, modificationDateMs: nil)]) }
        await gate.waitUntilStarted()
        await library.edit("target")
        await service.invalidate()
        let updated = try await service.provider.list(.init())
        XCTAssertNotEqual(initial.revision, updated.revision)
        await gate.release()
        do { try await mutation.value; XCTFail("Mutation validated against a replacement catalog") }
        catch PeerLibraryError.stale { }
        do {
            try await service.provider.delete?([.init(handle: "target", creationDateMs: 2, modificationDateMs: 1)])
            XCTFail("Deletion accepted a different creation date")
        } catch PeerLibraryError.stale { }
        try await service.provider.delete?([.init(handle: "target", creationDateMs: 1, modificationDateMs: 1)])
        await service.provider.close?()
    }

    func testLargeCatalogSharesOneBuildPerGeneration() async throws {
        let gate = CatalogLoadGate()
        let loads = CatalogLoadCount()
        let assets = (0..<10_000).map { Self.asset(String($0)) }
        let sourceRevision = UUID()
        let service = makeService { revision in
            await loads.record()
            await gate.wait()
            guard let revision else { return .init(revision: sourceRevision, isFull: true, assets: assets) }
            XCTAssertEqual(revision, sourceRevision)
            return .init(revision: UUID(), isFull: false, assets: [Self.asset("1"), Self.asset("new")],
                removed: ["0"], photoChangedIDs: ["1"])
        }
        let first = Task { try await service.provider.list(.init()) }
        await gate.waitUntilStarted()
        let second = Task { try await service.provider.list(.init()) }
        for _ in 0..<20 { await Task.yield() }
        await gate.release()
        let firstPage = try await first.value
        let secondPage = try await second.value
        XCTAssertEqual(firstPage.revision, secondPage.revision)
        _ = try await service.provider.list(.init())
        _ = try await service.provider.list(.init(cursor: firstPage.nextCursor, expectedRevision: firstPage.revision))
        let initialLoads = await loads.count
        XCTAssertEqual(initialLoads, 1)
        await service.invalidate()
        let removed = try await service.provider.list(.init(limit: 1, sinceRevision: firstPage.revision))
        XCTAssertEqual(removed.baseRevision, firstPage.revision)
        XCTAssertEqual(removed.removedHandles, ["0"])
        XCTAssertTrue(removed.assets.isEmpty)
        let changed = try await service.provider.list(.init(cursor: try XCTUnwrap(removed.nextCursor), expectedRevision: removed.revision,
            limit: 1, sinceRevision: firstPage.revision))
        XCTAssertEqual(changed.assets.map(\.handle), ["1"])
        let added = try await service.provider.list(.init(cursor: try XCTUnwrap(changed.nextCursor), expectedRevision: changed.revision,
            limit: 1, sinceRevision: firstPage.revision))
        XCTAssertEqual(added.assets.map(\.handle), ["new"])
        XCTAssertNil(added.nextCursor)
        let rebuiltLoads = await loads.count
        XCTAssertEqual(rebuiltLoads, 2)
        await service.provider.close?()
    }

    @MainActor func testOversizedCatalogReplyShrinksPageWithoutLosingEntries() async throws {
        let resources = (0..<4).map {
            PeerLibraryProtocol.Resource(role: ResourceTypeCode.photo, slot: $0,
                originalName: String(repeating: "p", count: 250) + ".heic", size: nil, hashHex: nil)
        }
        let assets = (0..<PeerLibraryProtocol.maximumAssetsPerPage).map { Self.asset(String($0), resources: resources) }
        let service = makeService { _ in .init(revision: UUID(), isFull: true, assets: assets) }
        let server = PeerLibraryController(provider: service.provider)
        let client = PeerLibraryController()
        client.connect(send: { [weak server] kind, id, payload in
            await server?.receive(.init(kind: kind, requestID: id, payload: payload))
        }, disconnect: { XCTFail("Catalog request disconnected") })
        server.connect(send: { [weak client] kind, id, payload in
            XCTAssertLessThanOrEqual(payload.count, PeerDeviceProtocol.maximumPayload)
            await client?.receive(.init(kind: kind, requestID: id, payload: payload))
        }, disconnect: { XCTFail("Catalog response disconnected") })
        defer { client.disconnect(); server.disconnect() }

        let first = try await client.list()
        let cursor = try XCTUnwrap(first.nextCursor)
        let second = try await client.list(.init(cursor: cursor, expectedRevision: first.revision))
        XCTAssertNil(second.nextCursor)
        XCTAssertEqual((first.assets + second.assets).map(\.handle), assets.map(\.handle).sorted())
    }
}

private actor CatalogLoadGate {
    private var continuations: [CheckedContinuation<Void, Never>] = []
    private var started = false
    private var opened = false
    func wait() async {
        started = true
        if !opened { await withCheckedContinuation { continuations.append($0) } }
    }
    func waitUntilStarted() async { while !started { await Task.yield() } }
    func release() {
        opened = true
        for continuation in continuations { continuation.resume() }
        continuations.removeAll()
    }
}

private actor CatalogLoadCount {
    private(set) var count = 0
    func record() { count += 1 }
}

private actor MutableCatalog {
    private var assets: [PeerLibraryProtocol.Asset]
    init(handles: [String]) {
        assets = handles.map { handle in
            .init(handle: handle, creationDateMs: 1, mediaKind: .photo, width: 1, height: 1,
                  durationMs: nil, fingerprintHex: nil,
                  resources: [.init(role: 1, slot: 0, originalName: "photo.jpg", size: nil, hashHex: nil)], indexState: .pending)
        }
    }
    func load() -> [PeerLibraryProtocol.Asset] { assets }
    func inspect(_ handles: Set<String>) -> [String: PeerLibraryLocalService.AssetState] {
        return Dictionary(uniqueKeysWithValues: assets.filter { handles.contains($0.handle) }.map {
            ($0.handle, .init(modificationDateMs: $0.modificationDateMs, creationDateMs: $0.creationDateMs))
        })
    }
    func edit(_ handle: String) {
        guard let index = assets.firstIndex(where: { $0.handle == handle }) else { return }
        assets[index].modificationDateMs = 1
    }
}
