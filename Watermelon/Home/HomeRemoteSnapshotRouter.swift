import Foundation

final class HomeRemoteSnapshotRouter: @unchecked Sendable {
    private let lock = NSLock()
    private let fallback: LibraryRemoteSnapshotSource
    private var override: LibraryRemoteSnapshotSource?
    private var observed: (ChangeSignal<Void>, UUID)?
    private var sourceGeneration = UUID()
    let changes = ChangeSignal<Void>()

    init(coordinator: BackupCoordinator) {
        fallback = .init(coordinator: coordinator)
        use(nil)
    }

    deinit { if let (signal, id) = observed { signal.removeObserver(id) } }

    func use(_ source: LibraryRemoteSnapshotSource?) {
        let selected = source ?? fallback
        let didChange = lock.withLock {
            guard observed?.0 !== selected.changes else { return false }
            if let (signal, id) = observed { signal.removeObserver(id) }
            override = source
            let generation = UUID()
            sourceGeneration = generation
            let id = selected.changes.addObserver { [weak self] in
                guard let self, self.lock.withLock({ self.sourceGeneration == generation }) else { return }
                self.changes.publish(())
            }
            observed = (selected.changes, id)
            return true
        }
        if didChange { changes.publish(()) }
    }

    var source: LibraryRemoteSnapshotSource {
        .init(snapshot: { [self] in
            let (selected, generation) = lock.withLock { (override ?? fallback, sourceGeneration) }
            var capture = selected.snapshot()
            capture.sourceGeneration = generation
            return capture
        }, version: { [self] in
            lock.withLock { .init(sourceGeneration: sourceGeneration, revision: (override ?? fallback).version().revision) }
        },
            contains: { [self] in lock.withLock { override ?? fallback }.contains($0) }, changes: changes)
    }
}
