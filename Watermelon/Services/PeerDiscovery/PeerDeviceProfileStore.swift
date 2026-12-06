import Foundation

@MainActor
final class PeerDeviceProfileStore {
    enum Failure: LocalizedError {
        case busy, identityMismatch, missingProfile
        var errorDescription: String? {
            switch self {
            case .busy: String(localized: "peer.error.busy")
            case .identityMismatch: String(localized: "peer.error.trust")
            case .missingProfile: String(localized: "peer.error.unavailable")
            }
        }
    }

    private let databaseManager: DatabaseManager
    private let runtimeFlags: AppRuntimeFlags

    init(databaseManager: DatabaseManager, runtimeFlags: AppRuntimeFlags) {
        self.databaseManager = databaseManager
        self.runtimeFlags = runtimeFlags
    }

    func profiles() throws -> [ServerProfileRecord] {
        try databaseManager.fetchServerProfiles().filter { $0.resolvedStorageType == .iosDevice }
    }

    func canAutoConnect(_ profile: ServerProfileRecord) -> Bool {
        guard let id = profile.id, let params = profile.iosDeviceParams, params.peerID != nil,
              let live = try? databaseManager.fetchServerProfile(id: id),
              live.iosDeviceParams == params, live.credentialRef == profile.credentialRef else { return false }
        return true
    }

    @discardableResult
    func save(name: String, method: IOSDeviceConnectionMethod, locator: String,
              verifiedPeerID: String? = nil, editingProfileID: Int64? = nil) throws -> ServerProfileRecord {
        let proposed = IOSDeviceConnectionParams(method: method, locator: locator, peerID: verifiedPeerID)
        try proposed.validate()
        let matching = try profiles().first { $0.iosDeviceParams.map { $0.method == method && $0.locator == locator } ?? false }
        let targetID = editingProfileID ?? matching?.id
        guard let result = try runtimeFlags.withProfileMutationLease(profileID: targetID, {
            let existing: ServerProfileRecord?
            if let targetID {
                guard let live = try databaseManager.fetchServerProfile(id: targetID),
                      let params = live.iosDeviceParams, params.method == method, params.locator == locator else {
                    throw Failure.missingProfile
                }
                existing = live
            } else { existing = nil }
            let oldPin = existing?.iosDeviceParams?.peerID
            if let oldPin, let verifiedPeerID, oldPin != verifiedPeerID { throw Failure.identityMismatch }
            let params = IOSDeviceConnectionParams(method: method, locator: locator, peerID: oldPin ?? verifiedPeerID)
            let title = name.trimmingCharacters(in: .whitespacesAndNewlines)
            guard !title.isEmpty else { throw RemoteStorageClientError.invalidConfiguration }
            let now = Date()
            var profile = existing ?? ServerProfileRecord(id: nil, name: title, storageType: StorageType.iosDevice.rawValue,
                connectionParams: nil, sortOrder: 0, host: "", port: 0, shareName: "", basePath: "", username: "",
                domain: nil, credentialRef: "peer.device.\(UUID().uuidString)", createdAt: now, updatedAt: now)
            profile.connectionParams = try ServerProfileRecord.encodedConnectionParams(params)
            profile.backgroundBackupEnabled = false
            profile.generateRemoteThumbnails = false
            try databaseManager.saveConnectionProfile(&profile, editingProfileID: existing?.id)
            return profile
        }) else { throw Failure.busy }
        return result
    }

    @discardableResult
    func recordAuthenticated(expectedProfile profile: ServerProfileRecord, verifiedPeerID: String) throws -> ServerProfileRecord {
        guard let profileID = profile.id, let params = profile.iosDeviceParams else {
            throw Failure.missingProfile
        }
        guard IOSDeviceConnectionParams.validPeerID(verifiedPeerID),
              params.peerID.map({ $0 == verifiedPeerID }) ?? true else { throw Failure.identityMismatch }
        let commit = {
            try self.databaseManager.updateIOSDeviceIdentity(profileID: profileID,
                expected: profile, verifiedPeerID: verifiedPeerID)
        }
        if runtimeFlags.isConnecting(profileID: profileID) { return try commit() }
        guard let result = try runtimeFlags.withProfileMutationLease(profileID: profileID, commit) else { throw Failure.busy }
        return result
    }

    func authorizeIncoming(name: String, method: IOSDeviceConnectionMethod, locator: String, peerID: String, reusingAuthorization: Bool = false) throws {
        try databaseManager.authorizeIncomingIOSDevice(.init(method: method, locator: locator, peerID: peerID, name: name),
            reusingAuthorization: reusingAuthorization)
    }

    func incomingAuthorization(method: IOSDeviceConnectionMethod, locator: String) throws -> IOSDeviceIncomingAuthorization? {
        try databaseManager.incomingIOSDeviceAuthorization(method: method, locator: locator)
    }

    func incomingAuthorizations() throws -> [IOSDeviceIncomingAuthorization] {
        try databaseManager.incomingIOSDeviceAuthorizations()
    }

    func revokeIncoming(_ authorization: IOSDeviceIncomingAuthorization) throws {
        try databaseManager.revokeIncomingIOSDevice(authorization)
    }

    func forget(_ profile: ServerProfileRecord, remainingProfileIDs: [Int64]? = nil) throws {
        guard let id = profile.id else { throw Failure.missingProfile }
        guard let _ = try runtimeFlags.withProfileMutationLease(profileID: id, {
            try databaseManager.deleteServerProfile(id: id, remainingProfileIDs: remainingProfileIDs, revokeIncomingIOSDevice: true)
        }) else { throw Failure.busy }
    }
}

extension DependencyContainer {
    @MainActor var peerDeviceProfileStore: PeerDeviceProfileStore {
        PeerDeviceProfileStore(databaseManager: databaseManager, runtimeFlags: appRuntimeFlags)
    }
}
