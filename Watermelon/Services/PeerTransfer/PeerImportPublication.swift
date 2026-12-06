import Foundation

final class PeerImportPublication: @unchecked Sendable {
    let changes = ChangeSignal<Void>()
    private let lock = NSLock()
    private var pendingByBatch: [UUID: Set<String>] = [:]
    private var revision: UInt64 = 0

    func hold(_ localID: String, batch: UUID) {
        lock.withLock {
            if pendingByBatch[batch, default: []].insert(localID).inserted { revision &+= 1 }
        }
    }

    func finish(_ batch: UUID) {
        let changed = lock.withLock {
            guard pendingByBatch.removeValue(forKey: batch) != nil else { return false }
            revision &+= 1
            return true
        }
        if changed { changes.publish() }
    }

    func snapshot() -> (revision: UInt64, pending: Set<String>) {
        lock.withLock { (revision, Set(pendingByBatch.values.joined())) }
    }
}
