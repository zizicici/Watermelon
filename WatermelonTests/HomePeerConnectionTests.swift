import XCTest
import UIKit
@testable import Watermelon

@MainActor
final class HomePeerConnectionTests: XCTestCase {
    func testRejectedUploadCanBrowseAndRetryOnSameConnection() async throws {
        let fixture = try LibraryConnectionFixture()
        addTeardownBlock { await fixture.close() }
        let session = try XCTUnwrap(fixture.connection.transfer.sessionID)
        fixture.assets = [Self.pendingAsset("existing")]
        let reason = PeerTransferError.declined.localizedDescription
        fixture.offerRejection = reason
        do {
            try await fixture.connection.upload(identifiers: ["photo"], allowNetworkAccess: false, in: session)
            XCTFail("Rejected upload completed")
        } catch PeerTransferError.initialOfferRejected(let message) {
            XCTAssertEqual(message, reason)
        }
        XCTAssertTrue(fixture.connection.isConnected)
        XCTAssertEqual(fixture.connection.transfer.sessionID, session)
        let outbox = await fixture.disk.outbox(sessionID: session)
        XCTAssertNil(outbox)
        XCTAssertFalse(fixture.sentFrameKinds.contains(.transferChunk))
        XCTAssertFalse(fixture.sentFrameKinds.contains(.transferReset))
        try await fixture.connection.refreshCatalog()
        XCTAssertEqual(fixture.connection.catalog.currentView()?.asset(for: "existing"), fixture.assets.first)
        fixture.offerRejection = nil
        try await fixture.connection.upload(identifiers: ["photo"], allowNetworkAccess: false, in: session)
        XCTAssertEqual(fixture.offeredJobIDs.count, 2)
        XCTAssertNotEqual(fixture.offeredJobIDs.first, fixture.offeredJobIDs.last)
        XCTAssertEqual(fixture.connection.transfer.sessionID, session)
    }

    func testUploadingAppliesPeerCatalogChangesWhileKeepingProjectedMonthsVisible() async throws {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let database = try DatabaseManager(databaseURL: directory.appendingPathComponent("test.sqlite"))
        let store = HomeScreenStore(dependencies: DependencyContainer(databaseManager: database, reconcileOneDriveAccounts: false))
        let gate = CatalogUploadGate()
        let fixture = try LibraryConnectionFixture(prepareAsset: { _, _ in try await gate.prepare() })
        addTeardownBlock { @MainActor in
            gate.release()
            store.disconnect()
            await fixture.close()
            try database.dbQueue.close()
            try FileManager.default.removeItem(at: directory)
        }

        store.setAppActive(true)
        fixture.assets = [Self.pendingAsset("existing")]
        fixture.delayListReplies = true
        store.adoptPeer(fixture.connection)
        try await waitUntil { fixture.listRequests.count == 1 }
        XCTAssertFalse(store.canDisplayRemoteMonths)
        let transferSession = try XCTUnwrap(fixture.connection.transfer.sessionID)
        let upload = Task { try await fixture.connection.upload(identifiers: ["upload"], allowNetworkAccess: false, in: transferSession) }
        defer { upload.cancel() }
        try await waitUntil { gate.entered }
        guard case .peer(let connection) = store.connectionState else { return XCTFail("Expected a peer connection") }
        XCTAssertEqual(connection.libraryOverlayMessage, String(localized: "peer.transfer.sending"))
        XCTAssertFalse(store.canDisplayRemoteMonths)

        fixture.delayListReplies = false
        await fixture.releaseListReplies()
        try await waitUntil { store.isRemoteReady && self.remoteAssetCount(in: store) == 1 }
        let initialRequestCount = fixture.listRequests.count
        let initialView = try XCTUnwrap(fixture.connection.catalog.view())
        let initialItem = try XCTUnwrap(PeerLibraryMediaSource.project(
            view: initialView, owner: fixture.connection.catalog.owner, localHandles: [:]).sections.first?.items.first)
        let base = initialView.wireRevision
        fixture.delayListReplies = true
        fixture.assets.append(Self.pendingAsset("imported"))
        await fixture.invalidateRemoteLibrary()
        try await waitUntil { fixture.listRequests.count == initialRequestCount + 1 }
        XCTAssertEqual(fixture.listRequests.last?.sinceRevision, base)
        XCTAssertFalse(store.isRemoteReady)
        XCTAssertTrue(store.canDisplayRemoteMonths)
        XCTAssertEqual(remoteAssetCount(in: store), 1)

        fixture.delayListReplies = false
        await fixture.releaseListReplies()
        try await waitUntil { store.isRemoteReady && self.remoteAssetCount(in: store) == 2 }
        XCTAssertTrue(fixture.connection.isUploading)
        XCTAssertEqual(store.rowLookup.values.compactMap(\.remote?.totalSizeBytes).reduce(0, +), 64)
        let refreshedView = try XCTUnwrap(fixture.connection.catalog.view())
        let refreshedItems = PeerLibraryMediaSource.project(
            view: refreshedView, owner: fixture.connection.catalog.owner, localHandles: [:]).sections.flatMap(\.items)
        XCTAssertEqual(refreshedItems.first { $0.id == initialItem.id }, initialItem)
        XCTAssertNotEqual(refreshedView.assetRevision(for: "imported"), refreshedView.assetRevision(for: "existing"))

        gate.release()
        try await upload.value
        XCTAssertTrue(store.canDisplayRemoteMonths)
        XCTAssertEqual(remoteAssetCount(in: store), 2)
        store.disconnect()
        XCTAssertFalse(store.canDisplayRemoteMonths)
    }

    private func remoteAssetCount(in store: HomeScreenStore) -> Int {
        store.rowLookup.values.compactMap(\.remote?.assetCount).reduce(0, +)
    }

    private static func pendingAsset(_ handle: String) -> PeerLibraryProtocol.Asset {
        .init(handle: handle, creationDateMs: 1_767_225_600_000, mediaKind: .photo, width: 32, height: 32,
            durationMs: nil, fingerprintHex: nil, resources: [], indexState: .pending, totalSizeBytes: 32)
    }

    private func waitUntil(_ condition: () -> Bool) async throws {
        for _ in 0..<500 {
            if condition() { return }
            try await Task.sleep(for: .milliseconds(10))
        }
        throw PeerLibraryError.timeout
    }
}

@MainActor
final class LibraryConnectionFixture: PeerDiscoveryTransport {
    var onDevices: (([PeerDiscoveredDevice]) -> Void)?
    var onStatus: ((String) -> Void)?
    var onConnectionEvent: ((PeerConnectionEvent) -> Void)?
    var onAuthenticated: ((PeerDeviceAuthenticatedPeer) -> Void)?
    var trustedReconnectPeerID: String?
    var isTrustedReconnect: ((PeerDeviceAuthenticatedPeer) -> Bool)?
    var shouldAcceptIncoming: (() -> Bool)?
    var connectedDevice: PeerDiscoveredDevice?
    var authorizeIncoming: PeerDeviceSession.Authorization?
    var expectedPeerID: String?
    var onTransferFrame: (@MainActor @Sendable (PeerDeviceProtocol.Frame) async -> Void)?
    private var catalogRevision = UUID().uuidString
    private var previousCatalog: (revision: String, assets: [PeerLibraryProtocol.Asset])?
    var assets: [PeerLibraryProtocol.Asset] = [] {
        didSet {
            previousCatalog = (catalogRevision, oldValue)
            catalogRevision = UUID().uuidString
        }
    }
    var listRequests: [PeerLibraryProtocol.ListRequest] = []
    private(set) var comparisonRequests = 0
    private(set) var offeredJobIDs: [UUID] = []
    var onOffer: (() -> Void)?
    var offerRejection: String?
    var delayListReplies = false
    private var heldListReplies: [UInt64: PeerLibraryProtocol.Reply] = [:]
    private(set) var connection: HomePeerConnection!
    let disk: PeerTransferDiskStore
    private let root: URL
    var readyOffset: Int64?
    private(set) var sentFrameKinds: [PeerDeviceProtocol.Frame.Kind] = []

    init(root: URL = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString),
         readyOffset: Int64? = nil,
         prepareAsset: @escaping @Sendable (String, Bool) async throws -> PeerPreparedPhotoAsset = { _, _ in try makeAsset() }) throws {
        self.readyOffset = readyOffset
        self.root = root
        disk = PeerTransferDiskStore(root: root)
        let bridge = PeerPhotoLibraryBridge(fetchAssets: { _ in [] },
            importer: { _, _ in throw PeerLibraryError.unavailable },
            inspector: { _, _ in throw PeerLibraryError.unavailable }, writeIndex: { _, _, _ in })
        let transfer = PeerTransferController(bridge: bridge, disk: disk, prepareAsset: prepareAsset)
        let model = PeerDiscoveryModel(mode: .bonjour, role: .host, transfer: transfer,
            makeTransport: { [unowned self] _, _ in self })
        model.start()
        let peer = establish()
        connection = HomePeerConnection(model: model, peer: peer, name: "Library fixture")
    }
    @discardableResult
    func establish() -> PeerDeviceAuthenticatedPeer {
        let peer = PeerDeviceAuthenticatedPeer(id: String(repeating: "c", count: 64), bonjourName: "Remote")
        onAuthenticated?(peer)
        onConnectionEvent?(.connected(0.01))
        return peer
    }
    func start(host: Bool) throws {}
    func connect(id: String) {}
    func disconnect() {}
    func stopDiscovery() {}
    func stop() {}
    func dropConnection() { onConnectionEvent?(.failed(PeerTransferError.disconnected)) }

    func sendTransfer(kind: PeerDeviceProtocol.Frame.Kind, requestID: UInt64, payload: Data) async throws {
        sentFrameKinds.append(kind)
        if kind == .transferReset {
            await onTransferFrame?(.init(kind: .transferReply, requestID: requestID,
                payload: try PeerTransferProtocol.encode(PeerTransferProtocol.Reply(status: .reset))))
            return
        }
        if kind == .transferRequest {
            let request = try PeerTransferProtocol.decode(PeerTransferProtocol.Request.self, payload)
            guard request.operation == .offer, let manifest = request.manifest else { throw PeerTransferError.invalidManifest }
            offeredJobIDs.append(manifest.jobID)
            onOffer?()
            let reply = offerRejection.map { PeerTransferProtocol.Reply(status: .rejected, message: $0) }
                ?? PeerTransferProtocol.Reply(status: readyOffset == nil ? .imported : .ready,
                    offset: readyOffset ?? manifest.byteCount, importedItems: readyOffset == nil ? manifest.items.count : 0)
            await onTransferFrame?(.init(kind: .transferReply, requestID: requestID,
                payload: try PeerTransferProtocol.encode(reply)))
            return
        }
        guard kind == .libraryRequest else { return }
        let request = try PeerLibraryProtocol.decode(PeerLibraryProtocol.Request.self, payload)
        if request.operation == .prepareComparison {
            comparisonRequests += 1
            await onTransferFrame?(.init(kind: .libraryReply, requestID: requestID,
                payload: try PeerLibraryProtocol.encode(PeerLibraryProtocol.Reply(operation: .prepareComparison))))
            return
        }
        guard let listing = request.listing else { throw PeerLibraryError.invalidRequest }
        listRequests.append(listing)
        let page: PeerLibraryProtocol.Page
        if let previousCatalog, listing.sinceRevision == previousCatalog.revision {
            let previous = Dictionary(uniqueKeysWithValues: previousCatalog.assets.map { ($0.handle, $0) })
            page = .init(revision: catalogRevision, assets: assets.filter { previous[$0.handle] != $0 },
                baseRevision: previousCatalog.revision, removedHandles: Array(Set(previous.keys).subtracting(assets.lazy.map(\.handle))))
        } else { page = .init(revision: catalogRevision, assets: assets) }
        let reply = PeerLibraryProtocol.Reply(operation: .list, page: page)
        if delayListReplies { heldListReplies[requestID] = reply; return }
        await onTransferFrame?(.init(kind: .libraryReply, requestID: requestID,
                              payload: try PeerLibraryProtocol.encode(reply)))
    }
    func releaseListReplies() async {
        let replies = heldListReplies
        heldListReplies.removeAll()
        for (id, reply) in replies {
            await onTransferFrame?(.init(kind: .libraryReply, requestID: id,
                payload: try! PeerLibraryProtocol.encode(reply)))
        }
    }
    func invalidateRemoteLibrary() async {
        await onTransferFrame?(.init(kind: .libraryChanged, requestID: 0,
            payload: Data()))
    }
    nonisolated static func makeAsset() throws -> PeerPreparedPhotoAsset {
        let bytes = Data([1, 2])
        let url = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try bytes.write(to: url)
        return .init(creationDate: nil,
            resources: [.init(role: ResourceTypeCode.photo, slot: 0, hashHex: PeerTransferProtocol.digest(bytes),
                fileName: "photo.heic", size: Int64(bytes.count), fileURL: url)])
    }

    func close() async {
        connection.close()
        await connection.model.awaitDrain()
        try? FileManager.default.removeItem(at: root)
    }
}

@MainActor
private final class CatalogUploadGate {
    private(set) var entered = false
    private var released = false
    private var continuation: CheckedContinuation<Void, Never>?
    func prepare() async throws -> PeerPreparedPhotoAsset {
        entered = true
        if !released { await withCheckedContinuation { continuation = $0 } }
        try Task.checkCancellation()
        return try LibraryConnectionFixture.makeAsset()
    }
    func release() { released = true; continuation?.resume(); continuation = nil }
}
