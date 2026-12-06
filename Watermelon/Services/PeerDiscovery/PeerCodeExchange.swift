import CCryptoBoringSSL
import CryptoKit
import Foundation

final class PeerCodeExchange {
    private let context: OpaquePointer
    private let host: Bool
    let message: Data

    static func isValid(_ code: String) -> Bool {
        code.utf8.count == 6 && code.utf8.allSatisfy { (48...57).contains($0) }
    }

    init(host: Bool, code: String, hostID: String, clientID: String, channelBinding: Data) throws {
        guard Self.isValid(code), channelBinding.count == 32,
              IOSDeviceConnectionParams.validPeerID(hostID), IOSDeviceConnectionParams.validPeerID(clientID),
              hostID != clientID else { throw PeerDeviceSessionError.trust }
        let hostName = Array("Watermelon-SPAKE2-v1/host/".utf8) + hostID.utf8 + channelBinding
        let clientName = Array("Watermelon-SPAKE2-v1/client/".utf8) + clientID.utf8 + channelBinding
        let local = host ? hostName : clientName
        let remote = host ? clientName : hostName
        guard let context = CCryptoBoringSSL_SPAKE2_CTX_new(host ? spake2_role_alice : spake2_role_bob,
            local, local.count, remote, remote.count) else { throw PeerDeviceSessionError.trust }
        var bytes = [UInt8](repeating: 0, count: Int(SPAKE2_MAX_MSG_SIZE))
        var count = 0
        let password = Array(code.utf8)
        guard CCryptoBoringSSL_SPAKE2_generate_msg(context, &bytes, &count, bytes.count, password, password.count) == 1,
              count == Int(SPAKE2_MAX_MSG_SIZE) else {
            CCryptoBoringSSL_SPAKE2_CTX_free(context)
            throw PeerDeviceSessionError.trust
        }
        self.context = context
        self.host = host
        message = Data(bytes)
    }

    deinit { CCryptoBoringSSL_SPAKE2_CTX_free(context) }

    func finish(remoteMessage: Data) throws -> PeerCodeProof {
        guard remoteMessage.count == Int(SPAKE2_MAX_MSG_SIZE) else { throw PeerDeviceSessionError.invalidProtocol }
        var bytes = [UInt8](repeating: 0, count: Int(SPAKE2_MAX_KEY_SIZE))
        defer { CCryptoBoringSSL_OPENSSL_cleanse(&bytes, bytes.count) }
        var count = 0
        guard CCryptoBoringSSL_SPAKE2_process_msg(context, &bytes, &count, bytes.count,
            Array(remoteMessage), remoteMessage.count) == 1, count == Int(SPAKE2_MAX_KEY_SIZE) else {
            throw PeerDeviceSessionError.trust
        }
        return PeerCodeProof(key: SymmetricKey(data: bytes), host: host)
    }
}

struct PeerCodeProof {
    private let key: SymmetricKey
    private let remoteLabel: Data
    let local: Data

    fileprivate init(key: SymmetricKey, host: Bool) {
        let hostLabel = Data("Watermelon-SPAKE2-v1/host-confirmation".utf8)
        let clientLabel = Data("Watermelon-SPAKE2-v1/client-confirmation".utf8)
        self.key = key
        remoteLabel = host ? clientLabel : hostLabel
        local = Data(HMAC<SHA256>.authenticationCode(for: host ? hostLabel : clientLabel, using: key))
    }

    func verifies(_ remote: Data) -> Bool {
        HMAC<SHA256>.isValidAuthenticationCode(remote, authenticating: remoteLabel, using: key)
    }
}
