import Foundation

@MainActor
struct RemoteLibraryOperations {
    struct Deletion {
        let count: Int
        let perform: ([MediaBrowserItem], (Bool) -> Void) async throws -> Void
    }

    let isCurrent: () -> Bool
    let contains: (MediaBrowserItem) -> Bool
    let canDelete: (MediaBrowserItem) -> Bool
    let upload: ([String], Bool) async throws -> Void
    let download: ([MediaBrowserItem]) async throws -> Void
    let prepareDeletion: ([MediaBrowserItem]) async throws -> Deletion
}
