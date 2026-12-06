import Foundation
import Photos

enum MediaPresence: Hashable, Sendable {
    case localOnly
    case remoteOnly
    case both
}

enum MediaBrowserMode: Hashable, Sendable {
    case local
    case remote
    case merged

    var availableFilters: [MediaBrowserFilter] {
        switch self {
        case .local: [.all, .localOnly, .backedUp]
        case .remote: [.all, .remoteOnly]
        case .merged: [.all, .localOnly, .remoteOnly]
        }
    }

    var filterGroupTitle: String {
        self == .local
            ? String(localized: "mediaBrowser.filter.backupStatus")
            : String(localized: "mediaBrowser.filter.location")
    }
}

enum MediaBrowserFilter: Sendable {
    case all
    case localOnly
    case backedUp
    case remoteOnly

    func title(in mode: MediaBrowserMode) -> String {
        switch self {
        case .all: String(localized: "mediaBrowser.filter.all")
        case .localOnly: mode == .local
            ? String(localized: "mediaBrowser.filter.notBackedUp")
            : String(localized: "mediaBrowser.filter.localOnly")
        case .backedUp: String(localized: "mediaBrowser.filter.backedUp")
        case .remoteOnly: String(localized: "mediaBrowser.filter.remoteOnly")
        }
    }

    func includes(_ item: MediaBrowserItem) -> Bool {
        switch self {
        case .all: true
        case .localOnly: item.presence == .localOnly
        case .backedUp: item.presence == .both
        case .remoteOnly: item.presence == .remoteOnly
        }
    }
}

enum MediaBrowserSortOrder: CaseIterable, Sendable {
    case month
    case fileSize

    var title: String {
        switch self {
        case .month: String(localized: "mediaBrowser.sort.month")
        case .fileSize: String(localized: "mediaBrowser.sort.fileSize")
        }
    }
}

enum MediaBrowserMediaFilter: CaseIterable, Sendable {
    case all
    case photos
    case videos

    var title: String {
        switch self {
        case .all: String(localized: "mediaBrowser.filter.all")
        case .photos: String(localized: "home.localSource.photos")
        case .videos: String(localized: "home.localSource.videos")
        }
    }

    func includes(_ item: MediaBrowserItem) -> Bool {
        switch self {
        case .all: true
        case .photos: !item.isVideo
        case .videos: item.isVideo
        }
    }
}

enum MediaBrowserSizeRange: CaseIterable, Hashable, Sendable {
    case atLeast1GB
    case from100MBTo1GB
    case from10MBTo100MB
    case from1MBTo10MB
    case below1MB
    case unknown

    static func containing(_ fileSize: Int64?) -> Self {
        guard let fileSize, fileSize >= 0 else { return .unknown }
        switch fileSize {
        case 1_000_000_000...: return .atLeast1GB
        case 100_000_000...: return .from100MBTo1GB
        case 10_000_000...: return .from10MBTo100MB
        case 1_000_000...: return .from1MBTo10MB
        default: return .below1MB
        }
    }

    var title: String {
        func size(_ bytes: Int64) -> String {
            ByteCountFormatter.string(fromByteCount: bytes, countStyle: .file)
        }
        switch self {
        case .atLeast1GB:
            return String(format: String(localized: "mediaBrowser.size.atLeast"), size(1_000_000_000))
        case .from100MBTo1GB:
            return String(format: String(localized: "mediaBrowser.size.range"), size(100_000_000), size(1_000_000_000))
        case .from10MBTo100MB:
            return String(format: String(localized: "mediaBrowser.size.range"), size(10_000_000), size(100_000_000))
        case .from1MBTo10MB:
            return String(format: String(localized: "mediaBrowser.size.range"), size(1_000_000), size(10_000_000))
        case .below1MB:
            return String(format: String(localized: "mediaBrowser.size.below"), size(1_000_000))
        case .unknown: return String(localized: "mediaBrowser.size.unknown")
        }
    }
}

enum MediaBrowserSectionID: Hashable, Sendable {
    case month(LibraryMonthKey)
    case fileSize(MediaBrowserSizeRange)

    var title: String {
        switch self {
        case .month(let month): month.displayText
        case .fileSize(let range): range.title
        }
    }
}

enum MediaBrowserItemID: Hashable, Sendable, Comparable {
    case local(String)
    case remote(fingerprint: Data, storageMonth: LibraryMonthKey)
    case remoteLibrary(owner: String, handle: String)

    static func < (lhs: MediaBrowserItemID, rhs: MediaBrowserItemID) -> Bool {
        switch (lhs, rhs) {
        case (.local(let lhs), .local(let rhs)):
            return lhs < rhs
        case (.local, .remote):
            return true
        case (.remote, .local):
            return false
        case let (.remote(lhsFingerprint, lhsMonth), .remote(rhsFingerprint, rhsMonth)):
            if lhsFingerprint != rhsFingerprint {
                return lhsFingerprint.lexicographicallyPrecedes(rhsFingerprint)
            }
            return lhsMonth < rhsMonth
        case let (.remoteLibrary(lhsOwner, lhsHandle), .remoteLibrary(rhsOwner, rhsHandle)):
            return lhsOwner == rhsOwner ? lhsHandle < rhsHandle : lhsOwner < rhsOwner
        case (.remoteLibrary, _): return false
        case (_, .remoteLibrary): return true
        }
    }
}

struct LocalMediaReference: Hashable, Sendable {
    let identifier: String
    let fingerprint: Data?
}

struct RemoteMediaReference: Hashable, Sendable {
    let fingerprint: Data?
    let photoRelativePath: String?
    let videoRelativePath: String?
    let photoContentHash: Data?
    let videoContentHash: Data?
    let storageMonth: LibraryMonthKey
    let isIncomplete: Bool
    var libraryOwner: String? = nil
    var libraryHandle: String? = nil
    var libraryAssetRevision: String? = nil
    var libraryAssetCreationDateMs: Int64? = nil
    var libraryAssetModificationDateMs: Int64? = nil
}

enum MediaBrowserBacking: Hashable, Sendable {
    case local(LocalMediaReference, isBackedUp: Bool)
    case remote(RemoteMediaReference, local: LocalMediaReference?)
}

struct MediaBrowserItem: Hashable, Sendable {
    let id: MediaBrowserItemID
    let kind: AlbumMediaKind
    let creationDateMs: Int64
    var fileSize: Int64?
    let backing: MediaBrowserBacking

    var presence: MediaPresence {
        switch backing {
        case .local(_, let isBackedUp):
            return isBackedUp ? .both : .localOnly
        case .remote(_, let local):
            return local == nil ? .remoteOnly : .both
        }
    }

    var localIdentifier: String? {
        switch backing {
        case .local(let local, _): return local.identifier
        case .remote(_, let local): return local?.identifier
        }
    }

    var fingerprint: Data? {
        switch backing {
        case .local(let local, _): return local.fingerprint
        case .remote(let remote, _): return remote.fingerprint
        }
    }

    var photoRemoteRelativePath: String? {
        guard case .remote(let remote, _) = backing else { return nil }
        return remote.photoRelativePath
    }

    var videoRemoteRelativePath: String? {
        guard case .remote(let remote, _) = backing else { return nil }
        return remote.videoRelativePath
    }

    var photoContentHash: Data? {
        guard case .remote(let remote, _) = backing else { return nil }
        return remote.photoContentHash
    }

    var videoContentHash: Data? {
        guard case .remote(let remote, _) = backing else { return nil }
        return remote.videoContentHash
    }

    var remoteMonth: LibraryMonthKey? {
        guard case .remote(let remote, _) = backing else { return nil }
        return remote.storageMonth
    }

    var isIncomplete: Bool {
        guard case .remote(let remote, _) = backing else { return false }
        return remote.isIncomplete
    }

    var isVideo: Bool { kind == .video }
    var isLivePhoto: Bool { kind == .livePhoto }
    var fingerprintHex: String? { fingerprint?.hexString }

    var isRemoteDeletable: Bool {
        if case .remote = backing { return true }
        return presence == .both && fingerprint != nil
    }
    // Deletable from the device: has a live PHAsset handle.
    var isDeviceDeletable: Bool { localIdentifier != nil }

    init(
        kind: AlbumMediaKind,
        creationDateMs: Int64,
        localIdentifier: String,
        fingerprint: Data?,
        isBackedUp: Bool,
        fileSize: Int64? = nil
    ) {
        id = .local(localIdentifier)
        self.kind = kind
        self.creationDateMs = creationDateMs
        self.fileSize = fileSize
        backing = .local(
            LocalMediaReference(identifier: localIdentifier, fingerprint: fingerprint),
            isBackedUp: isBackedUp
        )
    }

    init(
        kind: AlbumMediaKind,
        creationDateMs: Int64,
        localIdentifier: String?,
        remote: RemoteMediaReference,
        fileSize: Int64? = nil
    ) {
        if let owner = remote.libraryOwner, let handle = remote.libraryHandle {
            id = .remoteLibrary(owner: owner, handle: handle)
        } else {
            id = .remote(fingerprint: remote.fingerprint!, storageMonth: remote.storageMonth)
        }
        self.kind = kind
        self.creationDateMs = creationDateMs
        self.fileSize = fileSize
        backing = .remote(
            remote,
            local: localIdentifier.map { LocalMediaReference(identifier: $0, fingerprint: remote.fingerprint) }
        )
    }
}

enum BatchAction: Hashable {
    case upload
    case download
    case delete(MediaBrowserDeleteTarget)
}

enum MediaBrowserDeleteTarget: CaseIterable, Hashable {
    case local
    case remote
    case all

    var actionKind: MediaBrowserActionKind {
        self == .local ? .deleteLocal : .deleteRemote
    }

    var title: String {
        self == .all ? String(localized: "mediaBrowser.action.deleteAll") : actionKind.title
    }

    func items(in selection: [MediaBrowserItem]) -> [MediaBrowserItem] {
        selection.filter {
            switch self {
            case .local: $0.isDeviceDeletable
            case .remote: $0.isRemoteDeletable
            case .all: $0.isDeviceDeletable || $0.isRemoteDeletable
            }
        }
    }
}

enum BatchActionResolver {
    struct Result: Equatable {
        let showsUpload: Bool
        let showsDownload: Bool
        let deviceCount: Int   // items that will be deleted from the device
        let remoteCount: Int   // items that will be removed from the backup
        var showsDelete: Bool { deviceCount > 0 || remoteCount > 0 }

        var deleteTargets: [MediaBrowserDeleteTarget] {
            MediaBrowserDeleteTarget.allCases.filter {
                switch $0 {
                case .local: deviceCount > 0
                case .remote: remoteCount > 0
                case .all: deviceCount > 0 && remoteCount > 0
                }
            }
        }
    }

    static func resolve(_ items: some Sequence<MediaBrowserItem>) -> Result {
        var summary = MediaBrowserSelectionSummary()
        for item in items { summary.include(item, selected: true) }
        return summary.actions
    }
}

// A file guaranteed BY CONSTRUCTION to carry a valid extension — safe to hand to PHAssetCreationRequest,
// PHLivePhoto.request, or UIActivityViewController (all key off the extension). `make` is the ONLY
// constructor: an extensionless URL (a content-addressed cache original) is materialized into a
// correctly-named temp (hard link — no data copy; the cache inode is untouched — copy fallback across
// volumes) so no consumer can pass a bare cache URL. Temporary files must be deleted once consumed.
struct ImportReadyFile: Sendable {
    let url: URL
    let type: PHAssetResourceType
    let isTemporary: Bool

    private init(url: URL, type: PHAssetResourceType, isTemporary: Bool) {
        self.url = url
        self.type = type
        self.isTemporary = isTemporary
    }

    static func make(url: URL, type: PHAssetResourceType, isTemporary: Bool, extensionFrom remotePath: String?) -> ImportReadyFile {
        guard url.pathExtension.isEmpty,
              let ext = remotePath.map({ ($0 as NSString).pathExtension }), !ext.isEmpty else {
            return ImportReadyFile(url: url, type: type, isTemporary: isTemporary)
        }
        let fm = FileManager.default
        let dest = fm.temporaryDirectory.appendingPathComponent("imp_\(UUID().uuidString).\(ext)")
        do {
            try fm.linkItem(at: url, to: dest)
        } catch {
            guard (try? fm.copyItem(at: url, to: dest)) != nil else {
                return ImportReadyFile(url: url, type: type, isTemporary: isTemporary)
            }
        }
        if isTemporary { try? fm.removeItem(at: url) }   // the link/copy is what we hand over now
        return ImportReadyFile(url: dest, type: type, isTemporary: true)
    }
}

struct MediaBrowserSection: Hashable, Sendable {
    let month: LibraryMonthKey
    let items: [MediaBrowserItem]
}

struct MediaBrowserSnapshot: Sendable {
    static let empty = MediaBrowserSnapshot(sections: [])

    private struct Section: Sendable {
        let id: MediaBrowserSectionID
        let items: [MediaBrowserItem]
    }

    let sectionIDs: [MediaBrowserSectionID]
    let sortOrder: MediaBrowserSortOrder
    var months: [LibraryMonthKey] {
        sectionIDs.compactMap { if case .month(let month) = $0 { month } else { nil } }
    }
    private let sections: [Section]
    private let sectionOffsets: [Int]
    private let itemIndexByID: [MediaBrowserItemID: Int]
    fileprivate let pageReferences: [MediaBrowserPageReference]
    private struct ItemLocation: Sendable {
        let section: Int
        let item: Int
    }
    private let sourceSections: [MediaBrowserSection]
    private let sourceLocations: [MediaBrowserItemID: ItemLocation]
    private let localFingerprintAliases: [String: Data]
    private let localFingerprintAliasMonths: [String: LibraryMonthKey]
    private let remoteLocationsByFingerprint: [Data: ItemLocation]
    private let peerRemoteLocationsByMonth: [LibraryMonthKey: [Data: ItemLocation]]
    private let localLocationsByFingerprint: [Data: ItemLocation]

    init(
        sections: [MediaBrowserSection],
        localFingerprintAliases: [String: Data] = [:],
        localFingerprintAliasMonths: [String: LibraryMonthKey] = [:],
        filter: MediaBrowserFilter = .all,
        mediaFilter: MediaBrowserMediaFilter = .all,
        sortOrder: MediaBrowserSortOrder = .month
    ) {
        sourceSections = sections
        var locations: [MediaBrowserItemID: ItemLocation] = [:]
        var aliases = localFingerprintAliases
        var aliasMonths = localFingerprintAliasMonths
        var remoteByFingerprint: [Data: ItemLocation] = [:]
        var peerRemoteByMonth: [LibraryMonthKey: [Data: ItemLocation]] = [:]
        var localByFingerprint: [Data: ItemLocation] = [:]
        for (sectionIndex, section) in sections.enumerated() {
            for (itemIndex, item) in section.items.enumerated() {
                let location = ItemLocation(section: sectionIndex, item: itemIndex)
                locations[item.id] = location
                switch item.backing {
                case .remote(let remote, let local):
                    if let fingerprint = remote.fingerprint {
                        let previous = remoteByFingerprint[fingerprint]
                        if previous.map({ item.id < sections[$0.section].items[$0.item].id }) ?? true {
                            remoteByFingerprint[fingerprint] = location
                        }
                        if let local, aliases[local.identifier] == nil { aliases[local.identifier] = fingerprint }
                        if remote.libraryOwner != nil {
                            let previous = peerRemoteByMonth[remote.storageMonth]?[fingerprint]
                            if previous.map({ item.id < sections[$0.section].items[$0.item].id }) ?? true {
                                peerRemoteByMonth[remote.storageMonth, default: [:]][fingerprint] = location
                            }
                            if let local, aliasMonths[local.identifier] == nil {
                                aliasMonths[local.identifier] = remote.storageMonth
                            }
                        }
                    }
                case .local(let local, _):
                    if let fingerprint = local.fingerprint {
                        let previous = localByFingerprint[fingerprint]
                        if previous.map({ item.id < sections[$0.section].items[$0.item].id }) ?? true {
                            localByFingerprint[fingerprint] = location
                        }
                    }
                }
            }
        }
        sourceLocations = locations
        self.localFingerprintAliases = aliases
        self.localFingerprintAliasMonths = aliasMonths
        remoteLocationsByFingerprint = remoteByFingerprint
        peerRemoteLocationsByMonth = peerRemoteByMonth
        localLocationsByFingerprint = localByFingerprint
        let sourceSections = filter == .all && mediaFilter == .all ? sections : sections.compactMap { section in
            let items = section.items.filter { filter.includes($0) && mediaFilter.includes($0) }
            return items.isEmpty ? nil : MediaBrowserSection(month: section.month, items: items)
        }
        let displaySections: [Section]
        switch sortOrder {
        case .month:
            displaySections = sourceSections.map { Section(id: .month($0.month), items: $0.items) }
        case .fileSize:
            let items = sourceSections.flatMap(\.items).sorted { lhs, rhs in
                let lhsSize = max(-1, lhs.fileSize ?? -1)
                let rhsSize = max(-1, rhs.fileSize ?? -1)
                if lhsSize != rhsSize {
                    return lhsSize > rhsSize
                }
                if lhs.creationDateMs != rhs.creationDateMs {
                    return lhs.creationDateMs > rhs.creationDateMs
                }
                return lhs.id < rhs.id
            }
            let bySize = Dictionary(grouping: items) { MediaBrowserSizeRange.containing($0.fileSize) }
            displaySections = MediaBrowserSizeRange.allCases.compactMap { range in
                guard let items = bySize[range] else { return nil }
                return Section(id: .fileSize(range), items: items)
            }
        }
        self.sections = displaySections
        self.sortOrder = sortOrder
        sectionIDs = displaySections.map(\.id)
        let sections = displaySections
        let itemCount = sections.reduce(0) { $0 + $1.items.count }
        var offsets: [Int] = []
        offsets.reserveCapacity(sections.count + 1)
        offsets.append(0)
        var runningCount = 0
        for section in sections {
            runningCount += section.items.count
            offsets.append(runningCount)
        }
        sectionOffsets = offsets

        var indexesByID: [MediaBrowserItemID: Int] = [:]
        indexesByID.reserveCapacity(itemCount)
        var references: [MediaBrowserPageReference] = []
        references.reserveCapacity(itemCount)
        for section in sections {
            for item in section.items {
                indexesByID[item.id] = references.count
                references.append(MediaBrowserPageReference(item))
            }
        }
        itemIndexByID = indexesByID
        pageReferences = references
    }

    var itemCount: Int { sectionOffsets.last ?? 0 }

    var isEmpty: Bool {
        itemCount == 0
    }

    var itemIDs: some Collection<MediaBrowserItemID> {
        itemIndexByID.keys
    }

    var orderedItemIDs: [MediaBrowserItemID] {
        sections.flatMap { $0.items.map(\.id) }
    }

    func resolve(_ id: MediaBrowserItemID, preferring preferredID: MediaBrowserItemID? = nil) -> MediaBrowserItem? {
        let location: ItemLocation?
        if let exact = sourceLocations[id] {
            location = exact
        } else {
            switch id {
            case .local(let identifier):
                guard let fingerprint = localFingerprintAliases[identifier] else { return nil }
                let month = localFingerprintAliasMonths[identifier]
                let candidate: ItemLocation?
                if let month { candidate = peerRemoteLocationsByMonth[month]?[fingerprint] }
                else { candidate = remoteLocationsByFingerprint[fingerprint] }
                guard var remote = candidate else { return nil }
                if let preferredID, let preferred = sourceLocations[preferredID],
                   case .remote(let reference, _) = sourceSections[preferred.section].items[preferred.item].backing,
                   reference.fingerprint == fingerprint,
                   month.map({ reference.storageMonth == $0 }) ?? (reference.libraryOwner == nil) {
                    remote = preferred
                }
                let item = sourceSections[remote.section].items[remote.item]
                guard case .remote(let reference, _) = item.backing else { return nil }
                return MediaBrowserItem(
                    kind: item.kind,
                    creationDateMs: item.creationDateMs,
                    localIdentifier: identifier,
                    remote: reference,
                    fileSize: item.fileSize
                )
            case .remote(let fingerprint, _):
                location = localLocationsByFingerprint[fingerprint]
            case .remoteLibrary:
                location = nil
            }
        }
        guard let location else { return nil }
        return sourceSections[location.section].items[location.item]
    }

    func itemIDs(inSection sectionIndex: Int) -> [MediaBrowserItemID] {
        guard sections.indices.contains(sectionIndex) else { return [] }
        return sections[sectionIndex].items.map(\.id)
    }

    func month(for id: MediaBrowserItemID) -> LibraryMonthKey? {
        guard let location = sourceLocations[id] else { return nil }
        return sourceSections[location.section].month
    }

    func itemCount(inSection sectionIndex: Int) -> Int {
        guard sections.indices.contains(sectionIndex) else { return 0 }
        return sections[sectionIndex].items.count
    }

    func sectionIndex(of id: MediaBrowserItemID) -> Int? {
        guard let index = itemIndexByID[id] else { return nil }
        return sectionIndex(containing: index)
    }

    func item(section sectionIndex: Int, item itemIndex: Int) -> MediaBrowserItem? {
        guard sections.indices.contains(sectionIndex) else { return nil }
        let items = sections[sectionIndex].items
        guard items.indices.contains(itemIndex) else { return nil }
        return items[itemIndex]
    }

    func item(at index: Int) -> MediaBrowserItem? {
        guard let sectionIndex = sectionIndex(containing: index) else { return nil }
        return sections[sectionIndex].items[index - sectionOffsets[sectionIndex]]
    }

    private func sectionIndex(containing index: Int) -> Int? {
        guard index >= 0, index < itemCount else { return nil }
        var lowerBound = 0
        var upperBound = sections.count
        while lowerBound < upperBound {
            let middle = (lowerBound + upperBound) / 2
            if sectionOffsets[middle + 1] <= index {
                lowerBound = middle + 1
            } else {
                upperBound = middle
            }
        }
        return lowerBound
    }

    func item(id: MediaBrowserItemID) -> MediaBrowserItem? {
        guard let index = itemIndexByID[id] else { return nil }
        return item(at: index)
    }

    func index(of id: MediaBrowserItemID) -> Int? {
        itemIndexByID[id]
    }

    func items(inDisplayOrderFor ids: Set<MediaBrowserItemID>) -> [MediaBrowserItem] {
        guard !ids.isEmpty else { return [] }
        // Small selections avoid a full-library scan; large selections avoid sorting.
        if ids.count < itemCount / 2 {
            return ids.compactMap { itemIndexByID[$0] }
                .sorted()
                .compactMap { item(at: $0) }
        }
        var selected: [MediaBrowserItem] = []
        selected.reserveCapacity(min(ids.count, itemCount))
        for section in sections {
            for item in section.items where ids.contains(item.id) {
                selected.append(item)
            }
        }
        return selected
    }

    func changedItemIDs(comparedTo previous: MediaBrowserSnapshot) -> Set<MediaBrowserItemID> {
        Set(itemIndexByID.keys.compactMap { id in
            guard let current = item(id: id),
                  let previous = previous.item(id: id),
                  current != previous else { return nil }
            return id
        })
    }
}

struct MediaBrowserPageReference: Sendable {
    private var resolvedID: MediaBrowserItemID
    private let localIdentifier: String?
    private var peerLocalFallback: (identifier: String, fingerprint: Data, month: LibraryMonthKey)?

    init(_ id: MediaBrowserItemID) {
        resolvedID = id
        if case .local(let identifier) = id { localIdentifier = identifier } else { localIdentifier = nil }
    }

    init(_ item: MediaBrowserItem) {
        self.init(item.id)
        updatePeerLocalFallback(item)
    }

    mutating func resolve(in snapshot: MediaBrowserSnapshot) -> MediaBrowserItem? {
        let local = localIdentifier.flatMap { snapshot.resolve(.local($0), preferring: resolvedID) }
        if let local { resolvedID = local.id }
        if let item = local ?? snapshot.resolve(resolvedID) {
            updatePeerLocalFallback(item)
            return item
        }
        guard let fallback = peerLocalFallback,
              let candidate = snapshot.resolve(.local(fallback.identifier)),
              candidate.id == .local(fallback.identifier), candidate.fingerprint == fallback.fingerprint,
              snapshot.month(for: candidate.id) == fallback.month else { return nil }
        return candidate
    }

    private mutating func updatePeerLocalFallback(_ item: MediaBrowserItem) {
        guard case .remoteLibrary = resolvedID else { return }
        if let identifier = item.localIdentifier, let fingerprint = item.fingerprint, let month = item.remoteMonth {
            peerLocalFallback = (identifier, fingerprint, month)
        } else { peerLocalFallback = nil }
    }
}

struct MediaBrowserPageOrder: Sendable {
    let id = UUID()
    private var references: [MediaBrowserPageReference]
    var count: Int { references.count }

    init(snapshot: MediaBrowserSnapshot) {
        references = snapshot.pageReferences
    }

    func reconciling(with snapshot: MediaBrowserSnapshot) -> MediaBrowserPageOrder {
        var next = self
        for index in next.references.indices { _ = next.references[index].resolve(in: snapshot) }
        return next
    }

    func item(at index: Int, in snapshot: MediaBrowserSnapshot) -> MediaBrowserItem? {
        guard references.indices.contains(index) else { return nil }
        var reference = references[index]
        return reference.resolve(in: snapshot)
    }
}

@MainActor
final class MediaBrowserSession {
    private(set) var revision: UInt64 = 0
    private(set) var isCurrent = false
    let selection = MediaBrowserSelection()
    var snapshot: MediaBrowserSnapshot { selection.snapshot }

    func replace(with snapshot: MediaBrowserSnapshot) {
        revision &+= 1
        selection.replaceSnapshot(snapshot)
        isCurrent = true
    }

    func invalidate() {
        isCurrent = false
    }

    func reset() {
        selection.exit()
        replace(with: .empty)
        invalidate()
    }
}

struct MaterializedVideo: Sendable {
    let url: URL
    let isTemporary: Bool
}

enum MediaBrowserActionKind: Hashable, Sendable {
    case share
    case download      // save a remote-only item into the Photos library
    case upload        // back up an on-device-only item to the connected remote
    case deleteLocal   // remove from the Photos library
    case deleteRemote  // remove from the backup (irreversible)

    var symbolName: String {
        switch self {
        case .share: return "square.and.arrow.up"
        case .download: return "arrow.down.circle"
        case .upload: return "arrow.up.circle"
        case .deleteLocal: return "trash"
        case .deleteRemote: return "trash.slash"
        }
    }

    var title: String {
        switch self {
        case .share: return String(localized: "mediaBrowser.action.share")
        case .download: return String(localized: "mediaBrowser.action.download")
        case .upload: return String(localized: "mediaBrowser.action.upload")
        case .deleteLocal: return String(localized: "mediaBrowser.action.deleteLocal")
        case .deleteRemote: return String(localized: "mediaBrowser.action.deleteRemote")
        }
    }
}
