import Foundation

nonisolated enum IOSDeviceConnectionMethod: String, Codable, Sendable {
    case bonjour
    case nearby

    var technologyName: String {
        switch self {
        case .bonjour: "Bonjour"
        case .nearby: "Wi-Fi Aware"
        }
    }

    var title: String {
        switch self {
        case .bonjour: String(localized: "peer.mode.bonjour")
        case .nearby: String(localized: "peer.mode.nearby")
        }
    }
}

nonisolated struct IOSDeviceConnectionParams: Codable, Equatable, Sendable {
    static let currentSchemaVersion = 1
    let schemaVersion: Int
    let method: IOSDeviceConnectionMethod
    let locator: String
    let peerID: String?

    init(schemaVersion: Int = currentSchemaVersion, method: IOSDeviceConnectionMethod, locator: String, peerID: String? = nil) {
        self.schemaVersion = schemaVersion
        self.method = method
        self.locator = locator
        self.peerID = peerID
    }

    func validate() throws {
        guard schemaVersion == Self.currentSchemaVersion, !locator.isEmpty, locator.utf8.count <= 1024,
              !locator.unicodeScalars.contains(where: { CharacterSet.controlCharacters.contains($0) }),
              peerID.map(Self.validPeerID) ?? true else { throw RemoteStorageClientError.invalidConfiguration }
    }

    static func validPeerID(_ value: String) -> Bool {
        value.utf8.count == 64 && value.utf8.allSatisfy { (48...57).contains($0) || (97...102).contains($0) }
    }
}

nonisolated struct IOSDeviceIncomingAuthorization: Codable, Equatable, Sendable {
    let method: IOSDeviceConnectionMethod
    let locator: String
    let peerID: String
    let name: String
}
