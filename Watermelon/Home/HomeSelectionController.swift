import Foundation

@MainActor
final class HomeSelectionController {
    struct Hooks {
        var isSelectable: () -> Bool
        var isRemoteSelectionAllowed: () -> Bool
        // False until the current connection's remote snapshot has been applied; the grid still holds the
        // prior connection's rows before then, so a remote selection would target not-yet-applied truth.
        var isRemoteReady: () -> Bool
        var sections: () -> [HomeMergedYearSection]
        var committedRow: (LibraryMonthKey) -> HomeMonthRow?
    }

    private(set) var state = SelectionState()
    private let hooks: Hooks

    init(hooks: Hooks) {
        self.hooks = hooks
    }

    func canSelect(_ side: SelectionSide) -> Bool {
        hooks.isSelectable() && (side == .local || (hooks.isRemoteSelectionAllowed() && hooks.isRemoteReady()))
    }

    func canSelect(_ month: LibraryMonthKey, side: SelectionSide) -> Bool {
        canSelect(side) && rowHasSide(month, side)
    }

    func selectionState(forRows rows: [HomeMonthRow], side: SelectionSide) -> HomeSelectionState {
        state.selectionState(forRows: committedRows(in: rows), side: side)
    }

    @discardableResult
    func toggleMonth(_ month: LibraryMonthKey, side: SelectionSide) -> Bool {
        guard canSelect(side) else { return false }
        switch side {
        case .local:
            if state.localMonths.contains(month) {
                state.localMonths.remove(month)
            } else {
                guard rowHasSide(month, .local) else { return false }
                state.localMonths.insert(month)
            }
        case .remote:
            if state.remoteMonths.contains(month) {
                state.remoteMonths.remove(month)
            } else {
                guard rowHasSide(month, .remote) else { return false }
                state.remoteMonths.insert(month)
            }
        }
        return true
    }

    @discardableResult
    func toggleYear(sectionIndex: Int, side: SelectionSide) -> Bool {
        guard canSelect(side) else { return false }
        let sections = hooks.sections()
        guard sections.indices.contains(sectionIndex) else { return false }
        let allMonths = SelectionState.selectableMonths(in: committedRows(in: sections[sectionIndex].rows), side: side)
        switch side {
        case .local:
            if allMonths.isSubset(of: state.localMonths) {
                state.localMonths.subtract(allMonths)
            } else {
                state.localMonths.formUnion(allMonths)
            }
        case .remote:
            if allMonths.isSubset(of: state.remoteMonths) {
                state.remoteMonths.subtract(allMonths)
            } else {
                state.remoteMonths.formUnion(allMonths)
            }
        }
        return true
    }

    @discardableResult
    func toggleAll(side: SelectionSide) -> Bool {
        guard canSelect(side) else { return false }
        let allMonths = SelectionState.selectableMonths(in: committedRows(in: hooks.sections().flatMap(\.rows)), side: side)
        switch side {
        case .local:
            if allMonths.isSubset(of: state.localMonths) {
                state.localMonths.removeAll()
            } else {
                state.localMonths = allMonths
            }
        case .remote:
            if allMonths.isSubset(of: state.remoteMonths) {
                state.remoteMonths.removeAll()
            } else {
                state.remoteMonths = allMonths
            }
        }
        return true
    }

    func clear() {
        state.clear()
    }

    // Side-aware: a month surviving via the opposite side must not keep a stale selection on the evicted side.
    // Returns whether the selection actually changed, so the caller can re-render selection-derived UI.
    @discardableResult
    func intersect(localMonths: Set<LibraryMonthKey>, remoteMonths: Set<LibraryMonthKey>) -> Bool {
        let before = state
        state.localMonths.formIntersection(localMonths)
        state.remoteMonths.formIntersection(remoteMonths)
        return state.localMonths != before.localMonths || state.remoteMonths != before.remoteMonths
    }

    func intent(for month: LibraryMonthKey) -> MonthIntent? {
        state.intent(for: month)
    }

    private func committedRows(in rows: [HomeMonthRow]) -> some Sequence<HomeMonthRow> {
        rows.lazy.compactMap { self.hooks.committedRow($0.month) }
    }

    func rowHasSide(_ month: LibraryMonthKey, _ side: SelectionSide) -> Bool {
        guard let row = hooks.committedRow(month) else { return false }
        switch side {
        case .local:  return row.local != nil
        case .remote: return row.remote != nil
        }
    }
}
