import Foundation

struct PeerExecutionProgress {
    enum Stage: Hashable {
        case upload(LibraryMonthKey), download(LibraryMonthKey), transfer
    }

    private let weights: [Stage: Double]
    private var completed: [Stage: Double] = [:]
    private var segmentBase = 0.0

    init(weights: [Stage: Int] = [:]) {
        self.weights = weights.mapValues { Double(max(1, $0)) }
    }

    var overallFraction: Double {
        let total = weights.values.reduce(0, +)
        guard total > 0 else { return 0 }
        return weights.reduce(0) { $0 + $1.value * (completed[$1.key] ?? 0) } / total
    }

    var remainingFraction: Double {
        guard segmentBase < 1 else { return 1 }
        return min(1, max(0, (overallFraction - segmentBase) / (1 - segmentBase)))
    }

    mutating func record(_ stage: Stage, completed count: Int, total: Int) {
        guard weights[stage] != nil, total > 0 else { return }
        completed[stage] = max(completed[stage] ?? 0, min(1, Double(max(0, count)) / Double(total)))
    }

    mutating func finish(_ stage: Stage) {
        guard weights[stage] != nil else { return }
        completed[stage] = 1
    }

    mutating func beginRemainingSegment() { segmentBase = overallFraction }
}
