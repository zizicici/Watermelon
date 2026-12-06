import Foundation

actor PeerTransferImportWorker {
    func run(bundle staged: PeerTransferDiskStore.SealedIncoming, startingAt importedItems: Int, verifiedFiles: Set<URL>,
             bridge: PeerPhotoLibraryBridge, onItem: @escaping @Sendable (Int) async -> Void) async throws {
        let items = staged.bundle.manifest.items
        var start = importedItems
        while start < items.count {
            try Task.checkCancellation()
            let available = max(0, try PeerTransferDiskStore.availableSpace(at: staged.directory) - PeerTransferProtocol.diskReserve)
            var bytes: Int64 = 0
            var imports: [PeerPhotoLibraryBridge.ImportItem] = []
            for item in items[start...] {
                let resources = item.resources.map { resource in
                    PeerPhotoResourceFile(role: resource.role, slot: resource.slot, hashHex: resource.hashHex,
                        fileName: resource.fileName, size: resource.size,
                        fileURL: PeerTransferDiskStore.incomingResourceURL(directory: staged.directory, resource: resource))
                }
                bytes += resources.reduce(0) { $0 + $1.size }
                guard bytes <= available else { break }
                imports.append(try .init(resources: resources, creationDate: item.creationDate, verifiedFiles: verifiedFiles))
            }
            guard !imports.isEmpty else { throw PeerTransferError.diskSpace }
            try await bridge.importAssets(imports)
            start += imports.count
            await onItem(start)
        }
    }
}
