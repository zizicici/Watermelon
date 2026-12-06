import Foundation

nonisolated struct PeerTransferImportIdentity: Hashable, Sendable {
    let contentID: String
    let creationDateMs: Int64?

    init(contentID: String, creationDate: Date?) {
        self.contentID = contentID
        creationDateMs = Self.normalizedCreationDate(creationDate)
    }

    static func normalizedCreationDate(_ date: Date?) -> Int64? {
        date?.millisecondsSinceEpoch
    }

    static func matchesCreationDate(source: Date?, actualMilliseconds: Int64?) -> Bool {
        matchesCreationDate(sourceMilliseconds: normalizedCreationDate(source), actualMilliseconds: actualMilliseconds)
    }

    static func matchesCreationDate(sourceMilliseconds: Int64?, actualMilliseconds: Int64?) -> Bool {
        guard let expected = sourceMilliseconds else { return true }
        return actualMilliseconds == expected
    }
}
