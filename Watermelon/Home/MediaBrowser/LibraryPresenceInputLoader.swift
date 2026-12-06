import Foundation

struct LibraryRemoteSnapshotSource: Sendable {
    struct Version: Hashable, Sendable {
        var sourceGeneration: UUID? = nil
        let revision: UInt64
    }

    struct Capture: Sendable {
        let state: RemoteLibrarySnapshotState
        var sourceGeneration: UUID? = nil
        var peerMonthPresence: PeerLibraryCatalog.MonthPresence? = nil
        var isAvailableForProjection = true

        var version: Version { .init(sourceGeneration: sourceGeneration, revision: state.revision) }
    }

    let snapshot: @Sendable () -> Capture
    let version: @Sendable () -> Version
    let contains: @Sendable (Data) -> (contains: Bool, profileKey: String?)
    let changes: ChangeSignal<Void>

    init(snapshot: @escaping @Sendable () -> Capture,
         version: @escaping @Sendable () -> Version,
         contains: @escaping @Sendable (Data) -> (contains: Bool, profileKey: String?),
         changes: ChangeSignal<Void>) {
        self.snapshot = snapshot
        self.version = version
        self.contains = contains
        self.changes = changes
    }

    init(coordinator: BackupCoordinator) {
        snapshot = { .init(state: coordinator.currentRemoteSnapshotState(since: nil)) }
        version = { .init(revision: coordinator.currentSnapshotRevision()) }
        contains = { coordinator.snapshotContainsAssetFingerprint($0) }
        changes = coordinator.remoteSnapshotChanges
    }
}

struct LibraryLocalPresenceInput: Sendable {
    let localIDByFingerprint: [Data: String]
    let databaseMs: Double
    let source: String
    var profileKey: String? = nil
}

struct LibraryRemotePresenceInput: Sendable {
    let state: RemoteLibrarySnapshotState
    let version: LibraryRemoteSnapshotSource.Version
    let monthCount: Int
    let isAuthoritative: Bool
    let snapshotMs: Double
    var peerMonthPresence: PeerLibraryCatalog.MonthPresence? = nil
}

final class LibraryPresenceInputLoader: @unchecked Sendable {
    private let hashIndexRepository: ContentHashIndexRepository
    private let source: LibraryRemoteSnapshotSource

    init(
        hashIndexRepository: ContentHashIndexRepository,
        coordinator: BackupCoordinator,
        remoteSource: LibraryRemoteSnapshotSource? = nil
    ) {
        self.hashIndexRepository = hashIndexRepository
        self.source = remoteSource ?? LibraryRemoteSnapshotSource(coordinator: coordinator)
    }

    func loadLocal(homeSeed: HomeBrowserLocalSeed?, profileKey: String? = nil) async -> LibraryLocalPresenceInput? {
        let hashIndexRepository = hashIndexRepository
        return await withCancellableDetachedValue(priority: .userInitiated) {
            let startedAt = CFAbsoluteTimeGetCurrent()
            guard let map = homeSeed?.localIDByFingerprint
                ?? (try? hashIndexRepository.fetchLocalIdentifiersByFingerprint()) else { return nil }
            guard !Task.isCancelled else { return nil }
            return LibraryLocalPresenceInput(
                localIDByFingerprint: map,
                databaseMs: (CFAbsoluteTimeGetCurrent() - startedAt) * 1_000,
                source: homeSeed == nil ? "db" : "home",
                profileKey: profileKey
            )
        }
    }

    func loadRemote(profileKey: String?) async -> LibraryRemotePresenceInput? {
        let source = source
        return await withCancellableDetachedValue(priority: .userInitiated) {
            let startedAt = CFAbsoluteTimeGetCurrent()
            guard profileKey != nil else {
                return Self.disconnectedRemoteInput(
                    version: source.version(),
                    snapshotMs: (CFAbsoluteTimeGetCurrent() - startedAt) * 1_000
                )
            }
            let capture = source.snapshot()
            let captured = capture.state
            guard !Task.isCancelled, capture.isAvailableForProjection else { return nil }
            let owned = RemoteSnapshotOwnership.matches(
                ownerProfileKey: captured.profileKey,
                expectedProfileKey: profileKey
            )
            let state = owned
                ? captured
                : RemoteLibrarySnapshotState(
                    revision: captured.revision,
                    isFullSnapshot: captured.isFullSnapshot,
                    monthDeltas: [],
                    profileKey: captured.profileKey
                )
            return LibraryRemotePresenceInput(
                state: state,
                version: capture.version,
                monthCount: capture.peerMonthPresence?.fingerprintsByMonth.count ?? captured.monthDeltas.count,
                isAuthoritative: owned && captured.isAuthoritative,
                snapshotMs: (CFAbsoluteTimeGetCurrent() - startedAt) * 1_000,
                peerMonthPresence: owned ? capture.peerMonthPresence : nil
            )
        }
    }

    static func disconnectedRemoteInput(
        version: LibraryRemoteSnapshotSource.Version,
        snapshotMs: Double = 0
    ) -> LibraryRemotePresenceInput {
        LibraryRemotePresenceInput(
            state: RemoteLibrarySnapshotState(
                revision: version.revision,
                isFullSnapshot: true,
                monthDeltas: [],
                profileKey: nil
            ),
            version: version,
            monthCount: 0,
            isAuthoritative: true,
            snapshotMs: snapshotMs
        )
    }
}
