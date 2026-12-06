import Foundation

final class StorageClientFactory: @unchecked Sendable {
    struct OneDriveClientContext {
        let tokenProvider: any OneDriveAccessTokenProviding
        let sharedState: OneDriveSharedState
    }

    struct DropboxClientContext {
        let tokenProvider: any DropboxAccessTokenProviding
        let sharedState: DropboxSharedState
    }

    struct GoogleDriveClientContext {
        let tokenProvider: any GoogleDriveAccessTokenProviding
        let sharedState: GoogleDriveSharedState
    }

    struct BrowserLinkRegistrationToken: Hashable, Sendable {
        fileprivate let sessionID: String
        fileprivate let nonce: UUID
    }

    private struct BrowserLinkRegistration {
        let token: BrowserLinkRegistrationToken
        let client: any RemoteStorageClientProtocol
    }

    private let databaseManager: DatabaseManager?
    private let oneDriveClientContextProvider: () -> OneDriveClientContext?
    private let dropboxClientContextProvider: () -> DropboxClientContext?
    private let googleDriveClientContextProvider: () -> GoogleDriveClientContext?
    private let browserLinkLock = NSLock()
    private var browserLinkClients: [String: BrowserLinkRegistration] = [:]

    init(
        databaseManager: DatabaseManager? = nil,
        oneDriveTokenProvider: (any OneDriveAccessTokenProviding)? = nil,
        oneDriveSharedState: OneDriveSharedState? = nil,
        oneDriveClientContextProvider: (() -> OneDriveClientContext?)? = nil,
        dropboxTokenProvider: (any DropboxAccessTokenProviding)? = nil,
        dropboxClientContextProvider: (() -> DropboxClientContext?)? = nil,
        googleDriveTokenProvider: (any GoogleDriveAccessTokenProviding)? = nil,
        googleDriveClientContextProvider: (() -> GoogleDriveClientContext?)? = nil
    ) {
        self.databaseManager = databaseManager
        if let oneDriveClientContextProvider {
            self.oneDriveClientContextProvider = oneDriveClientContextProvider
        } else if let oneDriveTokenProvider {
            let sharedState = oneDriveSharedState ?? OneDriveSharedState()
            self.oneDriveClientContextProvider = {
                OneDriveClientContext(
                    tokenProvider: oneDriveTokenProvider,
                    sharedState: sharedState
                )
            }
        } else {
            self.oneDriveClientContextProvider = { nil }
        }
        if let dropboxClientContextProvider {
            self.dropboxClientContextProvider = dropboxClientContextProvider
        } else if let dropboxTokenProvider {
            let sharedState = dropboxTokenProvider.dropboxSharedState ?? DropboxSharedState()
            self.dropboxClientContextProvider = {
                DropboxClientContext(
                    tokenProvider: dropboxTokenProvider,
                    sharedState: sharedState
                )
            }
        } else {
            self.dropboxClientContextProvider = { nil }
        }
        if let googleDriveClientContextProvider {
            self.googleDriveClientContextProvider = googleDriveClientContextProvider
        } else if let googleDriveTokenProvider {
            let sharedState = GoogleDriveSharedState()
            self.googleDriveClientContextProvider = {
                GoogleDriveClientContext(tokenProvider: googleDriveTokenProvider, sharedState: sharedState)
            }
        } else {
            self.googleDriveClientContextProvider = { nil }
        }
    }

    static func canonicalConnection(for profile: ServerProfileRecord) throws -> CanonicalProfileConnection {
        guard let connection = profile.canonicalConnection else {
            throw RemoteStorageClientError.invalidConfiguration
        }
        return connection
    }

    func makeClient(
        profile: ServerProfileRecord,
        credentialPayload: String
    ) throws -> any RemoteStorageClientProtocol {
        let storageType = profile.resolvedStorageType
        if storageType != .iosDevice, let sessionID = profile.browserLinkSessionID {
            guard let client = browserLinkLock.withLock({ browserLinkClients[sessionID]?.client }) else {
                throw RemoteStorageClientError.notConnected
            }
            return client
        }
        switch storageType {
        case .iosDevice:
            throw RemoteStorageClientError.unsupportedStorageType(storageType.rawValue)
        case .smb:
            guard case .smb(let connection) = try Self.canonicalConnection(for: profile) else {
                throw RemoteStorageClientError.invalidConfiguration
            }
            return try AMSMB2Client(config: SMBServerConfig(
                host: connection.host.socketHost,
                port: connection.port.value,
                shareName: connection.shareName,
                basePath: connection.basePath,
                username: connection.username,
                password: credentialPayload,
                domain: connection.domain
            ))
        case .webdav:
            guard case .webDAV(let connection) = try Self.canonicalConnection(for: profile),
                  let endpointURL = connection.endpointURL else {
                throw RemoteStorageClientError.invalidConfiguration
            }
            return WebDAVClient(config: WebDAVClient.Config(
                endpointURL: endpointURL,
                username: connection.username,
                password: credentialPayload
            ))
        case .externalVolume:
            guard let params = profile.externalVolumeParams else {
                throw RemoteStorageClientError.invalidConfiguration
            }
            let onBookmarkRefreshed: ((LocalVolumeClient.BookmarkRefreshPayload) -> Void)?
            if let profileID = profile.id, databaseManager != nil {
                onBookmarkRefreshed = { [profile, weak databaseManager] payload in
                    guard let databaseManager else { return }
                    let refreshedParams = ExternalVolumeConnectionParams(
                        rootBookmarkData: payload.bookmarkData,
                        displayPath: payload.displayPath
                    )
                    guard let encoded = try? ServerProfileRecord.encodedConnectionParams(refreshedParams) else { return }
                    _ = try? databaseManager.refreshExternalVolumeConnectionParams(
                        profileID: profileID,
                        expectedConnectionParams: profile.connectionParams,
                        refreshedConnectionParams: encoded
                    )
                }
            } else {
                onBookmarkRefreshed = nil
            }

            return LocalVolumeClient(config: LocalVolumeClient.Config(
                rootBookmarkData: params.rootBookmarkData,
                displayPath: params.displayPath,
                onBookmarkRefreshed: onBookmarkRefreshed
            ))
        case .s3:
            guard case .s3(let connection) = try Self.canonicalConnection(for: profile) else {
                throw RemoteStorageClientError.invalidConfiguration
            }
            return S3Client(config: S3Client.Config(
                endpointHost: connection.endpoint.host.socketHost,
                endpointPort: connection.endpoint.port.value,
                scheme: connection.endpoint.scheme.rawValue,
                region: connection.resolvedRegion,
                bucket: connection.bucket,
                basePath: connection.basePrefix,
                usePathStyle: connection.usePathStyle,
                provider: connection.provider,
                accessKeyID: connection.accessKeyID,
                secretAccessKey: credentialPayload,
                sessionToken: nil
            ))
        case .sftp:
            guard case .sftp(let connection) = try Self.canonicalConnection(for: profile),
                  !connection.hostKeyFingerprintSHA256.isEmpty else {
                throw RemoteStorageClientError.invalidConfiguration
            }
            let credential: SFTPCredentialBlob
            do {
                credential = try SFTPCredentialBlob.decode(from: credentialPayload)
            } catch {
                throw RemoteStorageClientError.invalidConfiguration
            }
            return SFTPClient(config: SFTPClient.Config(
                host: connection.host.socketHost,
                port: connection.port.value,
                username: connection.username,
                credential: credential,
                expectedHostKeyFingerprintSHA256: connection.hostKeyFingerprintSHA256
            ))
        case .onedrive:
            guard case .oneDrive(let connection) = try Self.canonicalConnection(for: profile) else {
                throw RemoteStorageClientError.invalidConfiguration
            }
            guard connection.accountType == .personal else { throw OneDriveAuthenticationError.unsupportedAccount }
            guard let oneDriveContext = oneDriveClientContextProvider() else { throw RemoteStorageClientError.buildUnavailable }
            let credential: OneDriveCredentialBlob
            do {
                credential = try OneDriveCredentialBlob.decode(from: credentialPayload)
            } catch {
                throw RemoteStorageClientError.invalidConfiguration
            }
            return OneDriveClient(
                config: OneDriveClient.Config(connection: connection),
                credential: credential,
                tokenProvider: oneDriveContext.tokenProvider,
                sharedState: oneDriveContext.sharedState
            )
        case .dropbox:
            guard case .dropbox(let connection) = try Self.canonicalConnection(for: profile) else {
                throw RemoteStorageClientError.invalidConfiguration
            }
            guard let dropboxContext = dropboxClientContextProvider() else { throw RemoteStorageClientError.buildUnavailable }
            let credential: DropboxCredentialBlob
            do {
                credential = try DropboxCredentialBlob.decode(from: credentialPayload)
            } catch {
                throw RemoteStorageClientError.invalidConfiguration
            }
            guard credential.accountID == connection.accountID else {
                throw RemoteStorageClientError.invalidConfiguration
            }
            return DropboxClient(
                config: DropboxClient.Config(connection: connection),
                credential: credential,
                tokenProvider: dropboxContext.tokenProvider,
                sharedState: dropboxContext.sharedState
            )
        case .googleDrive:
            guard case .googleDrive(let connection) = try Self.canonicalConnection(for: profile) else {
                throw RemoteStorageClientError.invalidConfiguration
            }
            guard let googleDriveContext = googleDriveClientContextProvider() else { throw RemoteStorageClientError.buildUnavailable }
            let credential: GoogleDriveCredentialBlob
            do {
                credential = try GoogleDriveCredentialBlob.decode(from: credentialPayload)
            } catch {
                throw RemoteStorageClientError.invalidConfiguration
            }
            guard credential.accountSubject == connection.accountSubject else {
                throw RemoteStorageClientError.invalidConfiguration
            }
            return GoogleDriveClient(
                config: GoogleDriveClient.Config(connection: connection),
                credential: credential,
                tokenProvider: googleDriveContext.tokenProvider,
                sharedState: googleDriveContext.sharedState
            )
        }
    }

    @discardableResult
    func registerBrowserLink(
        sessionID: String,
        client: any RemoteStorageClientProtocol
    ) -> BrowserLinkRegistrationToken {
        let token = BrowserLinkRegistrationToken(sessionID: sessionID, nonce: UUID())
        browserLinkLock.withLock {
            browserLinkClients[sessionID] = BrowserLinkRegistration(token: token, client: client)
        }
        return token
    }

    func unregisterBrowserLink(token: BrowserLinkRegistrationToken) {
        browserLinkLock.withLock {
            guard browserLinkClients[token.sessionID]?.token == token else { return }
            browserLinkClients.removeValue(forKey: token.sessionID)
        }
    }
}
