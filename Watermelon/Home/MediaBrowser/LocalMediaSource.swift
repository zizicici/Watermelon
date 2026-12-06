import Photos
import UIKit

// Browses an on-device library scope (the whole library, or one/more albums). Presence is `.both` when an
// asset's fingerprint is present in the (cached) remote snapshot, else `.localOnly`. Works offline.
final class LocalMediaSource: MediaBrowserSource, @unchecked Sendable {
    let mode: MediaBrowserMode = .local

    private let photoLibraryService: PhotoLibraryService
    private let hashIndexRepository: ContentHashIndexRepository
    // Single source of truth for local/remote/both — owns the profile-gated remote fingerprint set.
    private let presenceIndex: LibraryPresenceIndex
    // Which on-device assets this source browses.
    private let query: PhotoLibraryQuery
    private let fileSizeLoader: @Sendable (Set<String>) async -> [String: Int64]

    init(
        photoLibraryService: PhotoLibraryService,
        hashIndexRepository: ContentHashIndexRepository,
        presenceIndex: LibraryPresenceIndex,
        query: PhotoLibraryQuery = .library(.all),
        fileSizeLoader: @escaping @Sendable (Set<String>) async -> [String: Int64]
    ) {
        self.photoLibraryService = photoLibraryService
        self.hashIndexRepository = hashIndexRepository
        self.presenceIndex = presenceIndex
        self.query = query
        self.fileSizeLoader = fileSizeLoader
    }

    func load() async -> MediaBrowserLoadResult {
        await load(includeFileSizes: false)
    }

    func load(includeFileSizes: Bool) async -> MediaBrowserLoadResult {
        let presenceStartedAt = CFAbsoluteTimeGetCurrent()
        let profileKey = presenceIndex.browserLocalProjectionInput().profileKey
        let photoAuthorization = PHPhotoLibrary.authorizationStatus(for: .readWrite)
        let monthGroupingTimeZone = MonthGroupingTimeZonePreference.frozenCurrent()
        guard let projection = await presenceIndex.prepareLocalBrowserProjection() else {
            return Task.isCancelled ? .cancelled : .stale
        }
        guard !Task.isCancelled else { return .cancelled }
        guard presenceIndex.browserLocalProjectionInput().profileKey == profileKey,
              PHPhotoLibrary.authorizationStatus(for: .readWrite) == photoAuthorization else { return .stale }
        MediaBrowserLoadTrace.emit("localPresence", startedAt: presenceStartedAt)
        let result = await loadLocalProjection(projection, monthGroupingTimeZone: monthGroupingTimeZone,
                                              includeFileSizes: includeFileSizes)
        guard presenceIndex.browserLocalProjectionInput().profileKey == profileKey,
              PHPhotoLibrary.authorizationStatus(for: .readWrite) == photoAuthorization,
              monthGroupingTimeZone == .frozenCurrent() else { return .stale }
        return result
    }

    @concurrent func loadLocalProjection(
        _ projection: LibraryPresenceIndex.BrowserLocalProjectionInput? = nil,
        preparePresence: Bool = false,
        excludingBackedUpFingerprints: Set<Data> = [],
        excludingBackedUpFingerprintsByMonth: [LibraryMonthKey: Set<Data>]? = nil,
        monthGroupingTimeZone: MonthGroupingTimeZonePreference = .frozenCurrent(),
        includeFileSizes: Bool = false
    ) async -> MediaBrowserLoadResult {
        let browserInput: LibraryPresenceIndex.BrowserLocalProjectionInput
        if let projection { browserInput = projection }
        else if preparePresence {
            guard let prepared = await presenceIndex.prepareLocalBrowserProjection() else {
                return Task.isCancelled ? .cancelled : .stale
            }
            browserInput = prepared
        } else { browserInput = presenceIndex.browserLocalProjectionInput() }
        let profileKey = browserInput.profileKey
        let photoAuthorization = PHPhotoLibrary.authorizationStatus(for: .readWrite)
        let peerPresence = browserInput.peerMonthPresence
        if excludingBackedUpFingerprintsByMonth == nil, let peerPresence,
           peerPresence.monthGroupingTimeZone != monthGroupingTimeZone { return .stale }
        guard let content = await project(
            browserInput: browserInput,
            excludingBackedUpFingerprints: excludingBackedUpFingerprints,
            fingerprintsByMonth: excludingBackedUpFingerprintsByMonth ?? peerPresence?.fingerprintsByMonth,
            monthGroupingTimeZone: monthGroupingTimeZone
        ) else { return Task.isCancelled ? .cancelled : .stale }
        var sections = content.sections
        if includeFileSizes, !Task.isCancelled {
            let identifiers = Set(sections.flatMap { $0.items.compactMap(\.localIdentifier) })
            let sizes = await fileSizeLoader(identifiers)
            sections = await withCancellableDetachedValue(priority: .userInitiated) { [sections] in
                sections.map { section in
                    MediaBrowserSection(month: section.month, items: section.items.map { item in
                        var item = item
                        item.fileSize = item.localIdentifier.flatMap { sizes[$0] }
                        return item
                    })
                }
            }
        }
        guard !Task.isCancelled else { return .cancelled }
        guard monthGroupingTimeZone == .frozenCurrent(),
              presenceIndex.browserLocalProjectionInput().profileKey == profileKey,
              PHPhotoLibrary.authorizationStatus(for: .readWrite) == photoAuthorization else { return .stale }
        return .loaded(MediaBrowserContent(sections: sections, localFingerprintAliases: content.localFingerprintAliases,
            localFingerprintAliasMonths: content.localFingerprintAliasMonths))
    }

    private func project(
        browserInput: LibraryPresenceIndex.BrowserLocalProjectionInput,
        excludingBackedUpFingerprints: Set<Data>,
        fingerprintsByMonth: [LibraryMonthKey: Set<Data>]?,
        monthGroupingTimeZone: MonthGroupingTimeZonePreference
    ) async -> MediaBrowserContent? {
        let photoLibraryService = photoLibraryService
        let hashIndexRepository = hashIndexRepository
        let query = query
        let trace = MediaBrowserLoadTrace.context
        return await withCancellableDetachedValue(priority: .userInitiated) { () -> MediaBrowserContent? in
            let startedAt = CFAbsoluteTimeGetCurrent()
            guard !Task.isCancelled else { return .empty }
            var localFingerprintAliases: [String: Data] = [:]
            var localFingerprintAliasMonths: [String: LibraryMonthKey] = [:]
            var fingerprintByLocalID: [String: LocalAssetFingerprintRecord] = [:]
            var databaseMs = 0.0
            var photoFetchMs = 0.0
            var projectionMs = 0.0
            var assetCount = 0
            let queryName: String
            switch query {
            case .library(let filter): queryName = filter.rawValue
            case .albums(let identifiers): queryName = "albums(\(identifiers.count))"
            }

            if case .library(.all) = query,
               let homeSeed = browserInput.seed,
               homeSeed.monthGroupingTimeZone == monthGroupingTimeZone {
                let projectionStartedAt = CFAbsoluteTimeGetCurrent()
                guard let content = Self.content(
                    from: homeSeed,
                    backedUpFingerprints: browserInput.backedUpFingerprints,
                    excludingBackedUpFingerprints: excludingBackedUpFingerprints,
                    fingerprintsByMonth: fingerprintsByMonth,
                    shouldCancel: { Task.isCancelled }
                ) else { return .empty }
                projectionMs = (CFAbsoluteTimeGetCurrent() - projectionStartedAt) * 1_000
                MediaBrowserLoadTrace.emit(
                    "localBuild",
                    context: trace,
                    startedAt: startedAt,
                    details: "query=\(queryName) source=home assets=\(homeSeed.assets.count) fingerprints=\(homeSeed.localIDByFingerprint.count) sections=\(content.sections.count) monthCalcs=0 dbMs=0.0 photoFetchMs=0.0 projectMs=\(String(format: "%.1f", projectionMs)) sectionMs=0.0"
                )
                return content
            }

            let calendar = LibraryMonthKey.monthCalendar(preference: monthGroupingTimeZone)
            var monthMemo = MediaBrowserMonthMemo(calendar: calendar)
            var byMonth: [LibraryMonthKey: [MediaBrowserItem]] = [:]
            func append(_ asset: PHAsset) {
                let localID = asset.localIdentifier
                let kind: AlbumMediaKind = PhotoLibraryService.isLivePhoto(asset)
                    ? .livePhoto
                    : (asset.mediaType == .video ? .video : .photo)
                // Home's staleness rule: a row older than the asset's edit no longer fingerprints the current
                // bytes — treat the asset as unfingerprinted so it reads `.localOnly`, offers Upload, and its
                // render never lands in the shared L1 under the pre-edit fingerprint.
                let record = fingerprintByLocalID[localID]
                let actualFingerprint: Data? = record.flatMap { r in
                    LibraryPresenceIndex.isRowCurrent(recordUpdatedAt: r.updatedAt, assetModificationDate: asset.modificationDate) ? r.fingerprint : nil
                }
                let fingerprint = actualFingerprint
                if fingerprintsByMonth == nil, let fingerprint,
                   excludingBackedUpFingerprints.contains(fingerprint) {
                    localFingerprintAliases[localID] = fingerprint
                    return
                }
                // "Backed up" = the remote record has real media (a partial-but-has-media record counts). A local
                // twin of a config-only / phantom record isn't backed up, so it reads `.localOnly` and offers Upload.
                let created = LibraryCreationDate.normalized(asset.creationDate)
                let month = monthMemo.month(for: created.date)
                if let fingerprint, let fingerprintsByMonth,
                   excludingBackedUpFingerprints.contains(fingerprint), fingerprintsByMonth[month]?.contains(fingerprint) == true {
                    localFingerprintAliases[localID] = fingerprint
                    localFingerprintAliasMonths[localID] = month
                    return
                }
                let onRemote = fingerprint.map { fingerprint in
                    fingerprintsByMonth.map { $0[month]?.contains(fingerprint) == true } ?? browserInput.backedUpFingerprints.contains(fingerprint)
                } ?? false
                let item = MediaBrowserItem(
                    kind: kind,
                    creationDateMs: created.milliseconds,
                    localIdentifier: localID,
                    fingerprint: fingerprint,
                    isBackedUp: onRemote
                )
                byMonth[month, default: []].append(item)
            }

            switch query {
            case .library(let filter):
                let databaseStartedAt = CFAbsoluteTimeGetCurrent()
                guard let records = try? hashIndexRepository.fetchAssetFingerprintRecords() else { return nil }
                fingerprintByLocalID = records
                databaseMs = (CFAbsoluteTimeGetCurrent() - databaseStartedAt) * 1_000
                guard !Task.isCancelled else { return .empty }
                let photoFetchStartedAt = CFAbsoluteTimeGetCurrent()
                let result = photoLibraryService.fetchAssetsResult(mediaFilter: filter)
                photoFetchMs = (CFAbsoluteTimeGetCurrent() - photoFetchStartedAt) * 1_000
                assetCount = result.count
                let projectionStartedAt = CFAbsoluteTimeGetCurrent()
                var cancelled = false
                result.enumerateObjects { asset, _, stop in
                    guard !Task.isCancelled else {
                        cancelled = true
                        stop.pointee = true
                        return
                    }
                    append(asset)
                }
                guard !cancelled else { return .empty }
                projectionMs = (CFAbsoluteTimeGetCurrent() - projectionStartedAt) * 1_000
            case .albums:
                let photoFetchStartedAt = CFAbsoluteTimeGetCurrent()
                let assets = photoLibraryService.fetchAssets(
                    for: query,
                    shouldCancel: { Task.isCancelled }
                )
                photoFetchMs = (CFAbsoluteTimeGetCurrent() - photoFetchStartedAt) * 1_000
                assetCount = assets.count
                guard !Task.isCancelled else { return .empty }
                let databaseStartedAt = CFAbsoluteTimeGetCurrent()
                guard let records = try? hashIndexRepository.fetchAssetFingerprintRecords(
                    assetIDs: Set(assets.map(\.localIdentifier))
                ) else { return nil }
                fingerprintByLocalID = records
                databaseMs = (CFAbsoluteTimeGetCurrent() - databaseStartedAt) * 1_000
                guard !Task.isCancelled else { return .empty }
                let projectionStartedAt = CFAbsoluteTimeGetCurrent()
                for asset in assets {
                    guard !Task.isCancelled else { return .empty }
                    append(asset)
                }
                projectionMs = (CFAbsoluteTimeGetCurrent() - projectionStartedAt) * 1_000
            }
            let sectionStartedAt = CFAbsoluteTimeGetCurrent()
            let sections = byMonth.keys.sorted(by: >).map {
                MediaBrowserSection(
                    month: $0,
                    items: Self.sortedIfNeeded(byMonth[$0] ?? [])
                )
            }
            let sectionMs = (CFAbsoluteTimeGetCurrent() - sectionStartedAt) * 1_000
            MediaBrowserLoadTrace.emit(
                "localBuild",
                context: trace,
                startedAt: startedAt,
                details: "query=\(queryName) source=fallback assets=\(assetCount) fingerprints=\(fingerprintByLocalID.count) sections=\(sections.count) monthCalcs=\(monthMemo.calculationCount) dbMs=\(String(format: "%.1f", databaseMs)) photoFetchMs=\(String(format: "%.1f", photoFetchMs)) projectMs=\(String(format: "%.1f", projectionMs)) sectionMs=\(String(format: "%.1f", sectionMs))"
            )
            return MediaBrowserContent(sections: sections, localFingerprintAliases: localFingerprintAliases,
                localFingerprintAliasMonths: localFingerprintAliasMonths)
        }
    }

    static func content(
        from seed: HomeBrowserLocalSeed,
        backedUpFingerprints: Set<Data>,
        excludingBackedUpFingerprints: Set<Data> = [],
        fingerprintsByMonth: [LibraryMonthKey: Set<Data>]? = nil,
        shouldCancel: () -> Bool = { false }
    ) -> MediaBrowserContent? {
        var localFingerprintAliases: [String: Data] = [:]
        var localFingerprintAliasMonths: [String: LibraryMonthKey] = [:]
        var byMonth: [LibraryMonthKey: [MediaBrowserItem]] = [:]
        byMonth.reserveCapacity(min(seed.assets.count, 256))
        for asset in seed.assets {
            guard !shouldCancel() else { return nil }
            let fingerprint = asset.fingerprint
            if let fingerprint, excludingBackedUpFingerprints.contains(fingerprint),
               fingerprintsByMonth.map({ $0[asset.month]?.contains(fingerprint) == true }) ?? true {
                localFingerprintAliases[asset.localIdentifier] = fingerprint
                if fingerprintsByMonth != nil { localFingerprintAliasMonths[asset.localIdentifier] = asset.month }
                continue
            }
            let onRemote = fingerprint.map { fingerprint in
                fingerprintsByMonth.map { $0[asset.month]?.contains(fingerprint) == true } ?? backedUpFingerprints.contains(fingerprint)
            } ?? false
            byMonth[asset.month, default: []].append(MediaBrowserItem(
                kind: asset.kind,
                creationDateMs: asset.creationDateMs,
                localIdentifier: asset.localIdentifier,
                fingerprint: fingerprint,
                isBackedUp: onRemote
            ))
        }
        let sections = byMonth.keys.sorted(by: >).map { month in
            MediaBrowserSection(
                month: month,
                items: Self.sortedIfNeeded(byMonth[month] ?? [])
            )
        }
        return MediaBrowserContent(sections: sections, localFingerprintAliases: localFingerprintAliases,
            localFingerprintAliasMonths: localFingerprintAliasMonths)
    }

    private static func sortedIfNeeded(
        _ items: [MediaBrowserItem]
    ) -> [MediaBrowserItem] {
        guard items.count > 1 else { return items }
        for index in 1 ..< items.count where precedes(items[index], items[index - 1]) {
            return items.sorted(by: precedes)
        }
        return items
    }

    private static func precedes(
        _ lhs: MediaBrowserItem,
        _ rhs: MediaBrowserItem
    ) -> Bool {
        if lhs.creationDateMs != rhs.creationDateMs {
            return lhs.creationDateMs > rhs.creationDateMs
        }
        return lhs.id < rhs.id
    }

    func fileSizes(for items: [MediaBrowserItem]) async -> [MediaBrowserItemID: Int64] {
        var result = Dictionary(uniqueKeysWithValues: items.compactMap { item in
            item.fileSize.map { (item.id, $0) }
        })
        let identifiers = Set(items.filter { $0.fileSize == nil }.compactMap(\.localIdentifier))
        guard !identifiers.isEmpty, !Task.isCancelled else { return result }
        let sizes = await fileSizeLoader(identifiers)
        for item in items where item.fileSize == nil {
            if let identifier = item.localIdentifier, let size = sizes[identifier] {
                result[item.id] = size
            }
        }
        return result
    }

    func thumbnail(for item: MediaBrowserItem) async -> UIImage? {
        guard let id = item.localIdentifier else { return nil }
        guard let fingerprint = item.fingerprint else {
            return await LocalMediaLoader.thumbnail(localIdentifier: id)
        }
        MediaThumbnailCache.configureIfNeeded()
        if let cached = await MediaThumbnailCache.cached(for: fingerprint) { return cached }
        // A merged tile's handle may come from the presence map (remote record grafted onto a device asset):
        // re-validate row freshness so an edited-after-backup render never persists under the shared
        // fingerprint key. Stale assets render through PhotoKit without entering the content-addressed cache.
        guard presenceIndex.localIdentifierForCurrentBytes(fingerprint) == id else {
            return await LocalMediaLoader.thumbnail(localIdentifier: id)
        }
        guard let image = await PhotoKitImageLoader.thumbnail(localIdentifier: id) else { return nil }
        guard presenceIndex.localIdentifierForCurrentBytes(fingerprint) == id else {
            return await LocalMediaLoader.thumbnail(localIdentifier: id)
        }
        MediaThumbnailCache.store(image, for: fingerprint)
        return image
    }

    func photoImage(for item: MediaBrowserItem) async -> UIImage? {
        guard let id = item.localIdentifier else { return nil }
        return await LocalMediaLoader.photoImage(
            localIdentifier: id,
            maxPixel: MediaDisplay.maxPixel,
            allowNetworkAccess: true
        )
    }

    func video(for item: MediaBrowserItem) async -> MaterializedVideo? {
        guard let id = item.localIdentifier else { return nil }
        return await LocalMediaLoader.video(localIdentifier: id)
    }

    func livePhoto(for item: MediaBrowserItem, targetSize: CGSize) async -> PHLivePhoto? {
        guard let id = item.localIdentifier else { return nil }
        return await LocalMediaLoader.livePhoto(localIdentifier: id, targetSize: targetSize)
    }

    func metadata(for item: MediaBrowserItem) async -> MediaMetadataDocument? {
        guard let id = item.localIdentifier else { return nil }
        return await MediaMetadataLoader.localDocument(localIdentifier: id, item: item)
    }
}
