import Combine
import Foundation
import os
import UIKit
import WiFiAware

private let peerDirectoryLog = Logger(subsystem: "com.zizicici.watermelon", category: "PeerDeviceDirectory")

@MainActor
final class PeerDeviceDirectory: ObservableObject {
    nonisolated static let bonjourNameDidChange = Notification.Name("PeerDeviceBonjourNameDidChange")
    nonisolated static let advertisementDidChange = Notification.Name("PeerDeviceAdvertisementDidChange")
    static let displayNameKey = "peer.device.bonjourDisplayName"
    static func validDisplayName(_ raw: String) -> String? {
        let name = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !name.isEmpty, name.count <= 80, name.utf8.count <= 250,
              !name.unicodeScalars.contains(where: CharacterSet.controlCharacters.contains) else { return nil }
        return name
    }

    static func customDisplayName(in preferences: UserDefaults) -> String? {
        preferences.string(forKey: displayNameKey).flatMap(validDisplayName)
    }

    private static var bonjourRegistration: (owner: UUID, name: String)?
    static var registeredBonjourName: String? { bonjourRegistration?.name }

    typealias DeviceUpdates = @MainActor (@escaping @MainActor ([PeerDiscoveredDevice]) -> Void) async throws -> Void

    @Published private(set) var pairedDevices: [PeerDiscoveredDevice] = []
    private(set) var hasLoadedPairedDevices = false
    let supportsNearby: Bool
    private let deviceUpdates: DeviceUpdates
    private var pairedDevicesRevision: UInt64 = 0
    private var observationID: UUID?
    private var updateID: UUID?

    init(supportsNearby: Bool? = nil, deviceUpdates: DeviceUpdates? = nil) {
        if let supportsNearby { self.supportsNearby = supportsNearby }
        else if #available(iOS 26.0, *) { self.supportsNearby = WiFiAwarePeerDiscovery.isSupported }
        else { self.supportsNearby = false }
        self.deviceUpdates = deviceUpdates ?? Self.observeSystemPairedDevices
    }

    func replacePairedDevices(_ devices: [PeerDiscoveredDevice]) {
        hasLoadedPairedDevices = true
        pairedDevicesRevision &+= 1
        pairedDevices = devices
    }

    func waitForPairing(of id: String) async {
        guard !pairedDevices.contains(where: { $0.id == id }), !Task.isCancelled else { return }
        let (updates, output) = AsyncStream<Void>.makeStream()
        let observer = $pairedDevices.sink { devices in
            if devices.contains(where: { $0.id == id }) { output.finish() }
        }
        let refresh = Task { await refreshPairedDevices() }
        let timeout = Task {
            do { try await Task.sleep(for: .seconds(3)) } catch { return }
            output.finish()
        }
        defer { observer.cancel(); refresh.cancel(); timeout.cancel() }
        var iterator = updates.makeAsyncIterator()
        _ = await iterator.next()
    }

    private func refreshPairedDevices() async {
        guard supportsNearby, #available(iOS 26.0, *) else { return }
        let revision = pairedDevicesRevision
        guard let devices = try? await Self.systemPairedDevices(),
              !Task.isCancelled, pairedDevicesRevision == revision else { return }
        replacePairedDevices(devices)
    }

    @available(iOS 26.0, *)
    static func systemPairedDevices() async throws -> [PeerDiscoveredDevice]? {
        try await WAPairedDevice.allDevices.current().map(discoveredDevices)
    }

    func observePairedDevices() async {
        guard supportsNearby, !Task.isCancelled else { return }
        let token = UUID()
        observationID = token
        let cancelled = OSAllocatedUnfairLock(initialState: false)
        await withTaskCancellationHandler {
            defer {
                if observationID == token { observationID = nil; updateID = nil }
            }
            var attempt = 0
            while !Task.isCancelled, observationID == token {
                let cycle = UUID(), startedAt = ContinuousClock.now
                updateID = cycle
                do {
                    try await deviceUpdates { [weak self] devices in
                        guard !cancelled.withLock({ $0 }), let self,
                              self.observationID == token, self.updateID == cycle else { return }
                        self.replacePairedDevices(devices)
                    }
                } catch {
                    guard !Task.isCancelled, observationID == token else { return }
                    peerDirectoryLog.error("Paired device observation failed: \(error.localizedDescription, privacy: .public)")
                }
                guard !Task.isCancelled, observationID == token else { return }
                updateID = nil
                if startedAt.duration(to: .now) >= .seconds(30) { attempt = 0 }
                let delay = Duration.seconds(min(1 << attempt, 30))
                attempt = min(attempt + 1, 5)
                do { try await Task.sleep(for: delay) } catch { return }
            }
        } onCancel: {
            cancelled.withLock { $0 = true }
        }
    }

    private static func observeSystemPairedDevices(_ receive: @escaping @MainActor ([PeerDiscoveredDevice]) -> Void) async throws {
        guard #available(iOS 26.0, *) else { return }
        for try await devices in WAPairedDevice.allDevices {
            try Task.checkCancellation()
            receive(discoveredDevices(devices))
        }
    }

    @available(iOS 26.0, *)
    private static func discoveredDevices(_ devices: WAPairedDevice.Devices) -> [PeerDiscoveredDevice] {
        devices.values.map { WiFiAwarePeerDiscovery.device($0) }
    }

    static func localBonjourName() -> String {
        registeredBonjourName ?? (try? PeerDeviceIdentityStore.loadContext().bonjourName) ?? "Watermelon"
    }

    static func updateBonjourRegistration(name: String?, owner: UUID) {
        guard name != nil || bonjourRegistration?.owner == owner else { return }
        let previous = registeredBonjourName
        bonjourRegistration = name.map { (owner, $0) }
        if previous != registeredBonjourName {
            NotificationCenter.default.post(name: bonjourNameDidChange, object: nil)
        }
    }
}
