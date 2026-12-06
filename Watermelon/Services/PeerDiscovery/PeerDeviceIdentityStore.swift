import Foundation
import Security

enum PeerDeviceIdentityStore {
    private static let identityAccount = "peer.device.signingKey.v1"
    private static let nameAccount = "peer.device.bonjourName.v1"
    private struct BonjourName: Codable {
        let peerID: String
        let name: String
    }

    static func loadContext() throws -> (identity: PeerDeviceIdentity, bonjourName: String) {
        let keychain = KeychainService()
        let identity: PeerDeviceIdentity
        do {
            let value = try keychain.readPassword(account: identityAccount)
            guard let data = Data(base64Encoded: value) else { throw KeychainError.unexpectedData }
            identity = try PeerDeviceIdentity(privateKeyData: data)
        } catch KeychainError.unhandled(status: errSecItemNotFound) {
            identity = PeerDeviceIdentity()
            try keychain.save(password: identity.privateKeyData.base64EncodedString(), account: identityAccount)
        }
        let stored: BonjourName?
        do {
            let value = try keychain.readPassword(account: nameAccount)
            let decoded = try JSONDecoder().decode(BonjourName.self, from: Data(value.utf8))
            guard validName(decoded.name), IOSDeviceConnectionParams.validPeerID(decoded.peerID) else {
                throw KeychainError.unexpectedData
            }
            stored = decoded
        } catch KeychainError.unhandled(status: errSecItemNotFound) { stored = nil }
        let name = stored.flatMap { $0.peerID == identity.id ? $0.name : nil } ?? "Watermelon \(identity.id.prefix(16))"
        return (identity, name)
    }

    static func saveBonjourName(_ name: String, identity: PeerDeviceIdentity) throws {
        guard validName(name) else { throw KeychainError.unexpectedData }
        let value = try JSONEncoder().encode(BonjourName(peerID: identity.id, name: name))
        try KeychainService().save(password: String(decoding: value, as: UTF8.self), account: nameAccount)
    }

    private static func validName(_ value: String) -> Bool {
        !value.isEmpty && value.utf8.count <= 63 && !value.contains("|") &&
            !value.unicodeScalars.contains(where: CharacterSet.controlCharacters.contains)
    }
}
