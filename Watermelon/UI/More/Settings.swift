//
//  Settings.swift
//  Watermelon
//
//  Created by zici on 2/5/24.
//

import Foundation
import MoreKit

enum DefaultDeviceMediaScopeSetting: Int, CaseIterable, Sendable {
    case all = 0
    case photos = 1
    case videos = 2

    var mediaFilter: PhotoLibraryMediaFilter {
        switch self {
        case .all: return .all
        case .photos: return .photos
        case .videos: return .videos
        }
    }
}

extension DefaultDeviceMediaScopeSetting: UserDefaultSettable {
    static func getKey() -> String {
        "com.zizicici.common.settings.DefaultDeviceMediaScope"
    }

    static var defaultOption: Self { .all }

    static func getTitle() -> String {
        String(localized: "settings.defaultDeviceScope.title")
    }

    static func getHeader() -> String? { getTitle() }

    static func getFooter() -> String? {
        String(localized: "settings.defaultDeviceScope.footer")
    }

    func getName() -> String { mediaFilter.localizedTitle }

    static func getOptions() -> [Self] { allCases }
}

enum PeerNodeReceivingMode: Int {
    case disabled = 0
    case connectable = 1
    case discoverable = 2

    static var userDefaults: UserDefaults { MoreKit.appGroupUserDefaults ?? .standard }

    private static func key(for method: IOSDeviceConnectionMethod) -> String {
        switch method {
        case .bonjour: "com.zizicici.common.settings.BonjourReceivingMode"
        case .nearby: "com.zizicici.common.settings.WiFiAwareReceivingMode"
        }
    }

    var title: String {
        switch self {
        case .disabled: String(localized: "settings.common.disable")
        case .connectable: String(localized: "peer.receiving.connectable")
        case .discoverable: String(localized: "peer.receiving.discoverable")
        }
    }

    static func options(for method: IOSDeviceConnectionMethod) -> [Self] {
        method == .bonjour ? [.discoverable, .connectable, .disabled] : [.connectable, .disabled]
    }

    static func load(for method: IOSDeviceConnectionMethod, from preferences: UserDefaults) -> Self {
        guard let raw = preferences.object(forKey: key(for: method)) as? Int,
              let mode = Self(rawValue: raw), options(for: method).contains(mode) else { return .disabled }
        return mode
    }

    static func load(from preferences: UserDefaults) -> [IOSDeviceConnectionMethod: Self] {
        var enabled: [IOSDeviceConnectionMethod: Self] = [:]
        for method in [IOSDeviceConnectionMethod.bonjour, .nearby] {
            let mode = load(for: method, from: preferences)
            if mode != .disabled { enabled[method] = mode }
        }
        return enabled
    }

    func save(for method: IOSDeviceConnectionMethod, in preferences: UserDefaults) {
        preferences.set(rawValue, forKey: Self.key(for: method))
    }
}

// MARK: - BackupWorkerCountMode

enum BackupWorkerCountMode: Int, CaseIterable, Codable {
    case automatic = 0
    case one
    case two
    case three
    case four

    var workerCountOverride: Int? {
        switch self {
        case .automatic:
            return nil
        case .one:
            return 1
        case .two:
            return 2
        case .three:
            return 3
        case .four:
            return 4
        }
    }
}

enum NodeBackupWorkerCountSelection: CaseIterable, Equatable {
    case globalDefault
    case automatic
    case count(Int)

    static var allCases: [NodeBackupWorkerCountSelection] {
        [.globalDefault, .automatic]
            + ServerProfileRecord.allowedUploadWorkerCounts.map { .count($0) }
    }

    init(persistedMode: Int?) {
        guard let persistedMode else {
            self = .globalDefault
            return
        }
        if persistedMode == BackupWorkerCountMode.automatic.rawValue {
            self = .automatic
        } else if ServerProfileRecord.allowedUploadWorkerCounts.contains(persistedMode) {
            self = .count(persistedMode)
        } else {
            self = .globalDefault
        }
    }

    var persistedMode: Int? {
        switch self {
        case .globalDefault:
            return nil
        case .automatic:
            return BackupWorkerCountMode.automatic.rawValue
        case .count(let count):
            return count
        }
    }

    func getName(globalDefault: BackupWorkerCountMode = BackupWorkerCountMode.getValue()) -> String {
        switch self {
        case .globalDefault:
            return String.localizedStringWithFormat(
                String(localized: "settings.worker.node.useGlobalDefault"),
                globalDefault.getName()
            )
        case .automatic:
            return BackupWorkerCountMode.automatic.getName()
        case .count(let count):
            return String.localizedStringWithFormat(
                String(localized: "settings.worker.count"),
                count
            )
        }
    }
}

enum BackupWorkerCountResolver {
    static func workerCountOverride(
        for profile: ServerProfileRecord,
        globalDefault: BackupWorkerCountMode = BackupWorkerCountMode.getValue()
    ) -> Int? {
        switch NodeBackupWorkerCountSelection(persistedMode: profile.uploadWorkerCountMode) {
        case .globalDefault:
            return globalDefault.workerCountOverride
        case .automatic:
            return nil
        case .count(let count):
            return count
        }
    }
}

extension BackupWorkerCountMode: UserDefaultSettable {
    static func getKey() -> String {
        "com.zizicici.common.settings.BackupWorkerCountMode"
    }

    static var defaultOption: BackupWorkerCountMode {
        .automatic
    }

    static func getHeader() -> String? {
        String(localized: "settings.worker.default.title")
    }

    static func getFooter() -> String? {
        String(localized: "settings.worker.footer")
    }

    func getName() -> String {
        switch self {
        case .automatic:
            return String(localized: "settings.worker.automatic")
        case .one:
            return String.localizedStringWithFormat(String(localized: "settings.worker.count"),1)
        case .two:
            return String.localizedStringWithFormat(String(localized: "settings.worker.count"),2)
        case .three:
            return String.localizedStringWithFormat(String(localized: "settings.worker.count"),3)
        case .four:
            return String.localizedStringWithFormat(String(localized: "settings.worker.count"),4)
        }
    }

    static func getTitle() -> String {
        String(localized: "settings.worker.default.title")
    }
}

// MARK: - iCloud Photo Backup

enum ICloudPhotoBackupMode: Int, CaseIterable, Codable, Sendable {
    case disable = 0
    case enable

    var allowsNetworkAccess: Bool {
        self == .enable
    }
}

extension ICloudPhotoBackupMode: UserDefaultSettable {
    static func getKey() -> String {
        "com.zizicici.common.settings.ICloudPhotoBackupMode"
    }

    static var defaultOption: ICloudPhotoBackupMode {
        .disable
    }

    static func getHeader() -> String? {
        String(localized: "settings.icloud.header")
    }

    static func getFooter() -> String? {
        String(format: String(localized: "settings.icloud.footer"), AppName.localized)
    }

    func getName() -> String {
        switch self {
        case .disable:
            return String(localized: "settings.common.disable")
        case .enable:
            return String(localized: "settings.common.enable")
        }
    }

    static func getTitle() -> String {
        String(localized: "settings.icloud.header")
    }

    static func getOptions() -> [ICloudPhotoBackupMode] {
        [.enable, .disable]
    }
}

// MARK: - Browser Link Rate Limit

enum BrowserLinkRateLimitSetting: Int, CaseIterable, Codable, Sendable {
    case unlimited = 0
    case standard

    func effectiveValue(isPro: Bool) -> Self {
        isPro ? self : .standard
    }
}

extension BrowserLinkRateLimitSetting: UserDefaultSettable {
    static func getKey() -> String {
        "com.zizicici.common.settings.BrowserLinkRateLimitSetting"
    }

    static var defaultOption: BrowserLinkRateLimitSetting {
        .standard
    }

    static func getHeader() -> String? {
        String(localized: "settings.browserLinkRateLimit.header")
    }

    static func getFooter() -> String? {
        String(localized: "settings.browserLinkRateLimit.footer")
    }

    func getName() -> String {
        switch self {
        case .unlimited:
            return String(localized: "settings.browserLinkRateLimit.unlimited")
        case .standard:
            return String(localized: "settings.browserLinkRateLimit.standard")
        }
    }

    static func getTitle() -> String {
        String(localized: "settings.browserLinkRateLimit.header")
    }

    static func setCurrent(_ value: BrowserLinkRateLimitSetting) throws {
        let isPro = MainActor.assumeIsolated { ProStatus.isPro }
        if value == .unlimited && !isPro {
            throw BrowserLinkRateLimitSettingError.requiresPro
        }
        setValue(value)
    }

    static func getOptions() -> [BrowserLinkRateLimitSetting] {
        [.standard, .unlimited]
    }
}

enum BrowserLinkRateLimitSettingError: LocalizedError {
    case requiresPro

    var errorDescription: String? {
        String(localized: "settings.browserLinkRateLimit.requiresPro")
    }
}

// MARK: - Background Backup

enum BackgroundBackupSetting: Int, CaseIterable, Codable {
    case disable = 0
    case enable
}

extension BackgroundBackupSetting: UserDefaultSettable {
    static func getKey() -> String {
        "com.zizicici.common.settings.BackgroundBackupSetting"
    }

    static var defaultOption: BackgroundBackupSetting {
        .disable
    }

    static func getHeader() -> String? {
        String(localized: "settings.background.header")
    }

    static func getFooter() -> String? {
        let prefix = String(localized: "settings.common.requiresProFooter")
        let body = String(format: String(localized: "settings.background.footer"), AppName.localized)
        return "\(prefix)\n\(body)"
    }

    func getName() -> String {
        switch self {
        case .disable:
            return String(localized: "settings.common.disable")
        case .enable:
            return String(localized: "settings.common.enable")
        }
    }

    static func getTitle() -> String {
        String(localized: "settings.background.header")
    }

    static func setCurrent(_ value: BackgroundBackupSetting) throws {
        let isPro = MainActor.assumeIsolated { ProStatus.isPro }
        if value == .enable && !isPro {
            throw BackgroundBackupSettingError.requiresPro
        }
        setValue(value)
    }

    static func getOptions() -> [BackgroundBackupSetting] {
        [.enable, .disable]
    }
}

enum BackgroundBackupSettingError: LocalizedError {
    case requiresPro

    var errorDescription: String? {
        String(localized: "settings.background.requiresPro")
    }
}

enum ShortcutsSetting: Int, CaseIterable, Sendable, UserDefaultSettable {
    case disable = 0
    case enable

    static func getKey() -> String { "com.zizicici.common.settings.ShortcutsSetting" }
    static var defaultOption: Self { .enable }
    static func getTitle() -> String { String(localized: "settings.shortcuts.title") }
    static func getHeader() -> String? { getTitle() }

    static var sectionFooter: String? {
        guard !MainActor.assumeIsolated({ ProStatus.isPro }) else { return nil }
        return String(format: String(localized: "settings.shortcuts.remainingTrials"),
                      ShortcutsAccessStore.shared.remainingTrialRuns)
    }

    static func getFooter() -> String? {
        if MainActor.assumeIsolated({ ProStatus.isPro }) {
            return String(localized: "settings.shortcuts.proFooter")
        }
        return String(format: String(localized: "settings.shortcuts.footer"),
                      ShortcutsAccessStore.shared.remainingTrialRuns, ShortcutsAccessStore.trialLimit)
    }

    static var displayValue: String {
        if getValue() == .enable,
           !MainActor.assumeIsolated({ ProStatus.isPro }),
           ShortcutsAccessStore.shared.remainingTrialRuns == 0 {
            return String(localized: "settings.shortcuts.trialEnded")
        }
        return getValue().getName()
    }

    func getName() -> String {
        switch self {
        case .disable: String(localized: "settings.common.disable")
        case .enable: String(localized: "settings.common.enable")
        }
    }

    static func getOptions() -> [Self] { [.enable, .disable] }

    static func setCurrent(_ value: Self) throws {
        if value == .enable,
           !MainActor.assumeIsolated({ ProStatus.isPro }),
           ShortcutsAccessStore.shared.remainingTrialRuns == 0 {
            throw ShortcutsAccessError.trialEnded
        }
        setValue(value)
    }
}

// MARK: - Background Backup Min Interval (per-node, stored as minutes)

enum BackgroundBackupInterval: Int, CaseIterable {
    case h6 = 360
    case h12 = 720
    case h24 = 1440
    case h48 = 2880
    case d3 = 4320
    case d4 = 5760
    case d5 = 7200
    case d6 = 8640
    case d7 = 10080

    static let `default` = BackgroundBackupInterval.h24

    var minutes: Int { rawValue }

    // 48h and below read as hours; 3 days and up read as days.
    var isDays: Bool { rawValue >= 4320 }
    var displayValue: Int { isDays ? rawValue / 1440 : rawValue / 60 }

    // System formatter handles per-locale wording and plural rules (e.g. "6 hours", "3 days", "24 часа").
    var localizedText: String {
        let formatter = DateComponentsFormatter()
        formatter.unitsStyle = .full
        var components = DateComponents()
        if isDays {
            components.day = displayValue
            formatter.allowedUnits = [.day]
        } else {
            components.hour = displayValue
            formatter.allowedUnits = [.hour]
        }
        return formatter.string(from: components) ?? "\(displayValue)"
    }

    static func from(minutes: Int) -> BackgroundBackupInterval {
        BackgroundBackupInterval(rawValue: minutes) ?? .default
    }
}

extension ServerProfileRecord {
    var backgroundBackupSummary: String {
        guard backgroundBackupEnabled else {
            return String(localized: "backgroundBackup.node.summary.disabled")
        }
        let interval = BackgroundBackupInterval.from(minutes: backgroundBackupMinIntervalMinutes).localizedText
        let network = backgroundBackupRequiresWiFi
            ? String(localized: "backgroundBackup.wifi.label")
            : String(localized: "backgroundBackup.node.summary.cellular")
        return "\(interval), \(network)"
    }
}

enum PiPProgressSetting: Int, CaseIterable, Codable {
    case disable = 0
    case enable
}

extension PiPProgressSetting: UserDefaultSettable {
    static func getKey() -> String {
        "com.zizicici.common.settings.PiPProgressSetting"
    }

    static var defaultOption: PiPProgressSetting {
        .disable
    }

    static func getHeader() -> String? {
        String(localized: "settings.pipProgress.header")
    }

    static func getFooter() -> String? {
        let prefix = String(localized: "settings.common.requiresProFooter")
        let body = String(localized: "settings.pipProgress.footer")
        return "\(prefix)\n\(body)"
    }

    func getName() -> String {
        switch self {
        case .disable:
            return String(localized: "settings.common.disable")
        case .enable:
            return String(localized: "settings.common.enable")
        }
    }

    static func getTitle() -> String {
        String(localized: "settings.pipProgress.header")
    }

    static func setCurrent(_ value: PiPProgressSetting) throws {
        let isPro = MainActor.assumeIsolated { ProStatus.isPro }
        if value == .enable && !isPro {
            throw PiPProgressSettingError.requiresPro
        }
        setValue(value)
    }

    static func getOptions() -> [PiPProgressSetting] {
        [.enable, .disable]
    }
}

enum PiPProgressSettingError: LocalizedError {
    case requiresPro

    var errorDescription: String? {
        String(localized: "settings.pipProgress.requiresPro")
    }
}

// MARK: - PiP Progress Sound

enum PiPProgressSoundSetting: Int, CaseIterable, Codable {
    case keyboardSound = 0
    case off

    var playsKeyboardSound: Bool {
        self == .keyboardSound
    }
}

extension PiPProgressSoundSetting: UserDefaultSettable {
    static func getKey() -> String {
        "com.zizicici.common.settings.PiPProgressSoundSetting"
    }

    static var defaultOption: PiPProgressSoundSetting {
        .keyboardSound
    }

    static func getHeader() -> String? {
        String(localized: "settings.pipSound.header")
    }

    static func getFooter() -> String? {
        String(localized: "settings.pipSound.footer")
    }

    func getName() -> String {
        switch self {
        case .keyboardSound:
            return String(localized: "settings.pipSound.keyboardSound")
        case .off:
            return String(localized: "settings.pipSound.off")
        }
    }

    static func getTitle() -> String {
        String(localized: "settings.pipSound.header")
    }

    static func getOptions() -> [PiPProgressSoundSetting] {
        [.keyboardSound, .off]
    }
}

// MARK: - Original Photo Cache Size Limit

// Cap for the on-device photo-original cache used by the image browser. `.off` disables persistent
// original caching entirely (originals fall back to view-once temp downloads).
enum OriginalPhotoCacheSizeLimit: Int, CaseIterable, Codable {
    case off = 0
    case gb1
    case gb2
    case gb5
    case gb10

    var maxBytes: Int64? {
        let gb: Int64 = 1024 * 1024 * 1024
        switch self {
        case .off: return nil
        case .gb1: return 1 * gb
        case .gb2: return 2 * gb
        case .gb5: return 5 * gb
        case .gb10: return 10 * gb
        }
    }

    var gigabytes: Int {
        switch self {
        case .off: return 0
        case .gb1: return 1
        case .gb2: return 2
        case .gb5: return 5
        case .gb10: return 10
        }
    }
}

extension OriginalPhotoCacheSizeLimit: UserDefaultSettable {
    static func getKey() -> String {
        "com.zizicici.common.settings.OriginalPhotoCacheSizeLimit"
    }

    static var defaultOption: OriginalPhotoCacheSizeLimit {
        .gb1
    }

    static func getHeader() -> String? {
        String(localized: "settings.originalPhotoCacheLimit.header")
    }

    static func getFooter() -> String? {
        String(localized: "settings.originalPhotoCacheLimit.footer")
    }

    func getName() -> String {
        switch self {
        case .off:
            return String(localized: "settings.originalPhotoCacheLimit.off")
        default:
            return "\(gigabytes) GB"
        }
    }

    static func getTitle() -> String {
        String(localized: "settings.originalPhotoCacheLimit.title")
    }

    static func getOptions() -> [OriginalPhotoCacheSizeLimit] {
        [.off, .gb1, .gb2, .gb5, .gb10]
    }
}

// MARK: - Thumbnail Cache Size Limit

// Cap for the on-device thumbnail cache (Kingfisher disk storage) used by the image browser. No `.off`
// option — the browser depends on this cache to avoid re-fetching sidecars while scrolling.
enum ThumbnailCacheSizeLimit: Int, CaseIterable, Codable {
    case mb128 = 0
    case mb256
    case mb512
    case gb1

    var maxBytes: UInt {
        let mb: UInt = 1024 * 1024
        switch self {
        case .mb128: return 128 * mb
        case .mb256: return 256 * mb
        case .mb512: return 512 * mb
        case .gb1: return 1024 * mb
        }
    }
}

extension ThumbnailCacheSizeLimit: UserDefaultSettable {
    static func getKey() -> String {
        "com.zizicici.common.settings.ThumbnailCacheSizeLimit"
    }

    static var defaultOption: ThumbnailCacheSizeLimit {
        .mb256
    }

    static func getHeader() -> String? {
        String(localized: "settings.thumbnailCacheLimit.header")
    }

    static func getFooter() -> String? {
        String(localized: "settings.thumbnailCacheLimit.footer")
    }

    func getName() -> String {
        switch self {
        case .mb128: return "128 MB"
        case .mb256: return "256 MB"
        case .mb512: return "512 MB"
        case .gb1: return "1 GB"
        }
    }

    static func getTitle() -> String {
        String(localized: "settings.thumbnailCacheLimit.title")
    }

    static func getOptions() -> [ThumbnailCacheSizeLimit] {
        [.mb128, .mb256, .mb512, .gb1]
    }
}

// MARK: - Execution Log Filter

struct ExecutionLogFilterPreference: RawRepresentable, Hashable, Sendable {
    let rawValue: Int

    init(rawValue: Int) {
        self.rawValue = rawValue & Self.allMask
    }

    static let defaultOption = ExecutionLogFilterPreference(rawValue: allMask)

    private static let allMask = ExecutionLogLevel.allCases.reduce(0) { partial, level in
        partial | bit(for: level)
    }

    var enabledLevels: Set<ExecutionLogLevel> {
        Set(
            ExecutionLogLevel.allCases.filter { level in
                rawValue & Self.bit(for: level) != 0
            }
        )
    }

    func contains(_ level: ExecutionLogLevel) -> Bool {
        rawValue & Self.bit(for: level) != 0
    }

    func updating(_ level: ExecutionLogLevel, isEnabled: Bool) -> ExecutionLogFilterPreference {
        let bit = Self.bit(for: level)
        let updatedRawValue = isEnabled ? (rawValue | bit) : (rawValue & ~bit)
        return ExecutionLogFilterPreference(rawValue: updatedRawValue)
    }

    static func all() -> ExecutionLogFilterPreference {
        defaultOption
    }

    private static func bit(for level: ExecutionLogLevel) -> Int {
        switch level {
        case .debug:
            return 1 << 0
        case .info:
            return 1 << 1
        case .warning:
            return 1 << 2
        case .error:
            return 1 << 3
        }
    }
}

extension ExecutionLogFilterPreference: UserDefaultSettable {
    static func getKey() -> String {
        "com.zizicici.common.settings.ExecutionLogFilterPreference"
    }

    static func getHeader() -> String? {
        String(localized: "settings.logFilter.header")
    }

    static func getFooter() -> String? {
        String(localized: "settings.logFilter.footer")
    }

    func getName() -> String {
        let names = enabledLevels
            .sorted { $0.rawValue < $1.rawValue }
            .map { $0.rawValue.uppercased() }
        return names.isEmpty ? "None" : names.joined(separator: " / ")
    }

    static func getTitle() -> String {
        String(localized: "settings.logFilter.header")
    }

    static func getOptions() -> [ExecutionLogFilterPreference] {
        [defaultOption]
    }
}
