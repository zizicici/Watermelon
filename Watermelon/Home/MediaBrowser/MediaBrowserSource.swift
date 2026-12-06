import Photos
import UIKit
import os.log

private let mediaBrowserLoadLog = Logger(subsystem: "com.zizicici.watermelon", category: "MediaBrowserLoad")

enum MediaBrowserLoadTrace {
    private static let isEnabled: Bool = {
#if DEBUG
        true
#else
        ProcessInfo.processInfo.arguments.contains("-MediaBrowserLoadTrace")
#endif
    }()

    struct Context: Sendable {
        let id: String
        let mode: MediaBrowserMode
        let startedAt: CFAbsoluteTime
    }

    @TaskLocal static var context: Context?

    static func makeContext(mode: MediaBrowserMode) -> Context {
        Context(
            id: String(UUID().uuidString.prefix(8)),
            mode: mode,
            startedAt: CFAbsoluteTimeGetCurrent()
        )
    }

    static func emit(
        _ stage: String,
        context explicitContext: Context? = context,
        startedAt: CFAbsoluteTime? = nil,
        details: @autoclosure () -> String = ""
    ) {
        guard isEnabled, let context = explicitContext else { return }
        let details = details()
        let now = CFAbsoluteTimeGetCurrent()
        let elapsedMs = (now - context.startedAt) * 1_000
        let segmentMs = startedAt.map { (now - $0) * 1_000 }
        let segmentText = segmentMs.map { String(format: " segmentMs=%.1f", $0) } ?? ""
        let detailText = details.isEmpty ? "" : " \(details)"
        let message = "[MediaBrowserLoad] id=\(context.id) mode=\(context.mode.diagnosticName) stage=\(stage) elapsedMs=\(String(format: "%.1f", elapsedMs))\(segmentText)\(detailText)"
        mediaBrowserLoadLog.info("\(message, privacy: .public)")
    }
}

private extension MediaBrowserMode {
    var diagnosticName: String {
        switch self {
        case .local: return "local"
        case .remote: return "remote"
        case .merged: return "merged"
        }
    }
}

struct MediaBrowserContent: Sendable {
    static let empty = MediaBrowserContent(sections: [])

    let sections: [MediaBrowserSection]
    let localFingerprintAliases: [String: Data]
    let localFingerprintAliasMonths: [String: LibraryMonthKey]
    let isCurrent: @Sendable () -> Bool

    init(sections: [MediaBrowserSection], localFingerprintAliases: [String: Data] = [:],
         localFingerprintAliasMonths: [String: LibraryMonthKey] = [:],
         isCurrent: @escaping @Sendable () -> Bool = { true }) {
        self.sections = sections
        self.localFingerprintAliases = localFingerprintAliases
        self.localFingerprintAliasMonths = localFingerprintAliasMonths
        self.isCurrent = isCurrent
    }

    var itemCount: Int {
        sections.reduce(0) { $0 + $1.items.count }
    }
}

enum MediaBrowserLoadResult: Sendable {
    case loaded(MediaBrowserContent)
    case stale
    case cancelled
}

struct MediaBrowserMonthMemo {
    private let calendar: Calendar
    private var cachedRange: Range<Date>?
    private var cachedMonth: LibraryMonthKey?
    private(set) var calculationCount = 0

    init(calendar: Calendar) {
        self.calendar = calendar
    }

    mutating func month(for date: Date) -> LibraryMonthKey {
        if let cachedRange, cachedRange.contains(date), let cachedMonth {
            return cachedMonth
        }
        calculationCount += 1
        let month = LibraryMonthKey.from(date: date, calendar: calendar)
        if let interval = calendar.dateInterval(of: .month, for: date) {
            cachedRange = interval.start ..< interval.end
            cachedMonth = month
        } else {
            cachedRange = nil
            cachedMonth = nil
        }
        return month
    }
}

// A configurable data source for the unified media browser. Local, Remote, and Merged implementations
// feed the same grid + full-screen viewer. Materializers follow a local-first strategy where possible.
protocol MediaBrowserSource: AnyObject, Sendable {
    var mode: MediaBrowserMode { get }

    func load() async -> MediaBrowserLoadResult
    func load(includeFileSizes: Bool) async -> MediaBrowserLoadResult
    func fileSizes(for items: [MediaBrowserItem]) async -> [MediaBrowserItemID: Int64]

    // Grid thumbnail (small, cached). Nil → the cell shows a placeholder.
    func thumbnail(for item: MediaBrowserItem) async -> UIImage?

    // Full still image for a photo (already downsampled for display / bounded memory).
    func photoImage(for item: MediaBrowserItem) async -> UIImage?

    // Native Live Photo, or nil to fall back to a still + play button.
    func livePhoto(for item: MediaBrowserItem, targetSize: CGSize) async -> PHLivePhoto?

    // Playable video file (local PHAsset file or downloaded original).
    func video(for item: MediaBrowserItem) async -> MaterializedVideo?

    // Actions available for an item (rendered in the viewer chrome).
    func actions(for item: MediaBrowserItem) -> [MediaBrowserActionKind]

    // Activity-sheet items (UIImage / file URL) for the Share action.
    func shareItems(for item: MediaBrowserItem) async -> [Any]

    func metadata(for item: MediaBrowserItem) async -> MediaMetadataDocument?

    func shutdown() async
}

struct PreparedRemoteMediaContent: Sendable {
    let fingerprints: Set<Data>
    var fingerprintsByMonth: [LibraryMonthKey: Set<Data>]? = nil
    let monthGroupingTimeZone: MonthGroupingTimeZonePreference
    let load: @Sendable () async -> MediaBrowserLoadResult
}

enum RemoteMediaPreparation: Sendable {
    case ready(PreparedRemoteMediaContent)
    case stale
    case cancelled
}

protocol RemoteLibraryMediaSource: MediaBrowserSource {
    func prepareForMerge() async -> RemoteMediaPreparation
    func currentLocalHandle(for item: MediaBrowserItem) -> String?
}

extension MediaBrowserSource {
    func load(includeFileSizes: Bool) async -> MediaBrowserLoadResult {
        await load()
    }

    func fileSizes(for items: [MediaBrowserItem]) async -> [MediaBrowserItemID: Int64] {
        Dictionary(uniqueKeysWithValues: items.compactMap { item in
            item.fileSize.map { (item.id, $0) }
        })
    }

    func actions(for item: MediaBrowserItem) -> [MediaBrowserActionKind] {
        MediaBrowserActionPolicy.actions(
            for: item,
            scope: mode == .local ? .local : .unified
        )
    }
    func shutdown() async {}

    // Default share: the video file for videos, otherwise the still image.
    func shareItems(for item: MediaBrowserItem) async -> [Any] {
        if item.isVideo, let video = await video(for: item) { return [video.url] }
        if let image = await photoImage(for: item) { return [image] }
        return []
    }

    func metadata(for item: MediaBrowserItem) async -> MediaMetadataDocument? {
        nil
    }
}

enum MediaBrowserActionPolicy {
    enum Scope {
        case local
        case unified
        case transfer
    }

    static func actions(
        for item: MediaBrowserItem,
        scope: Scope
    ) -> [MediaBrowserActionKind] {
        switch scope {
        case .local:
            guard item.localIdentifier != nil else { return [] }
            if item.presence == .localOnly { return [.share, .upload, .deleteLocal] }
            return item.isRemoteDeletable ? [.share, .deleteLocal, .deleteRemote] : [.share, .deleteLocal]
        case .unified:
            switch item.presence {
            case .localOnly: return [.share, .upload, .deleteLocal]
            case .remoteOnly: return [.share, .download, .deleteRemote]
            case .both: return [.share, .deleteLocal, .deleteRemote]
            }
        case .transfer:
            guard item.localIdentifier != nil else { return [] }
            return [.share, .deleteLocal]
        }
    }
}

enum MediaDisplay {
    // Cap decoded still-image size to bound memory in the pager (still ample for on-screen zoom).
    static let maxPixel = 3000
}
