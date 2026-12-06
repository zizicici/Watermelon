import Combine
import DeviceDiscoveryUI
import Network
import UIKit
import WiFiAware

@available(iOS 26.0, *)
@MainActor
final class AddWiFiAwareDeviceFlow: NSObject, UIAdaptivePresentationControllerDelegate {
    private enum Event {
        case picked(WAEndpoint)
        case paired(PeerDiscoveredDevice)
        case pickedSystemPair(PeerDiscoveredDevice)
        case closed(Error?)
        case finished
    }

    private var onDismiss: (() -> Void)?

    func presentationControllerDidDismiss(_ presentationController: UIPresentationController) { onDismiss?() }

    static func receive(from presenter: UIViewController, service: PeerDeviceNodeService) async {
        await service.withNearbyPairing { listener in
            let updates = WAPairedDevice.allDevices.makeAsyncIterator()
            let initial = try? await updates.next()
            guard !Task.isCancelled, presenter.viewIfLoaded?.window != nil,
                  presenter.presentedViewController == nil else { return }

            let pairing = DDDevicePairingViewController(listenerProvider: listener, access: .permanent)
            presenter.present(pairing, animated: ConsideringUser.animated)
            var didPair = false
            let observation = Task {
                guard var previous = initial else { return }
                while !Task.isCancelled, let devices = try? await updates.next() {
                    if devices.keys.contains(where: { previous[$0] == nil }) {
                        didPair = true
                        return
                    }
                    previous = devices
                }
            }
            defer { observation.cancel() }
            while pairing.presentingViewController != nil, !didPair, !Task.isCancelled {
                do { try await Task.sleep(for: .milliseconds(200)) } catch { break }
            }
            await dismiss(pairing)
        }
    }

    func select(from presenter: UIViewController, directory: PeerDeviceDirectory) async throws -> PeerDiscoveredDevice? {
        guard let subscription = WiFiAwarePeerDiscovery.subscribableService else { throw PeerDiscoveryError.unavailable }
        let browser = WASubscriberBrowser.wifiAware(.connecting(to: .userSpecifiedDevices, from: subscription))
        guard let picker = DDDevicePickerViewController(browseDescriptor: browser.makeDescriptor(),
            parameters: browser.configureParameters(nil), access: .permanent) else { throw PeerDiscoveryError.unavailable }

        let initial = try? await PeerDeviceDirectory.systemPairedDevices()
        let cachedIDs = directory.hasLoadedPairedDevices ? Set(directory.pairedDevices.map(\.id)) : nil
        var session = NearbyPairingSession(initialIDs: initial.map { Set($0.map(\.id)) } ?? cachedIDs)
        try Task.checkCancellation()
        guard presenter.viewIfLoaded?.window != nil, presenter.presentedViewController == nil else { throw CancellationError() }
        let (events, output) = AsyncStream<Event>.makeStream()
        let observation = directory.$pairedDevices.dropFirst().sink { devices in
            guard directory.hasLoadedPairedDevices else { return }
            if let newDevice = session.newlyPaired(in: devices) { output.yield(.paired(newDevice)) }
        }
        picker.modalPresentationStyle = .pageSheet
        onDismiss = { output.yield(.closed(nil)) }
        picker.presentationController?.delegate = self
        await withCheckedContinuation { continuation in
            presenter.present(picker, animated: ConsideringUser.animated) { continuation.resume() }
        }
        let endpointTask = Task {
            do {
                let raw = try await picker.endpoint
                do {
                    let endpoint = try await Self.pairedEndpoint(for: raw, subscription: subscription)
                    output.yield(.picked(endpoint))
                } catch { output.yield(.closed(error)) }
            } catch {
                output.yield(.closed(Self.isCancellation(error) ? nil : error))
            }
        }
        var closing: Task<Void, Never>?
        var failure: Error?
        defer {
            closing?.cancel()
            observation.cancel()
            endpointTask.cancel()
            onDismiss = nil
            output.finish()
        }
        for await event in events {
            try Task.checkCancellation()
            switch event {
            case .picked(let endpoint):
                await Self.dismiss(picker)
                return WiFiAwarePeerDiscovery.device(at: endpoint)
            case .paired(let device):
                guard session.newlyPaired(in: directory.pairedDevices)?.id == device.id else { continue }
                await Self.dismiss(picker)
                guard session.newlyPaired(in: directory.pairedDevices)?.id == device.id else { return nil }
                return device
            case .closed(let error):
                if let error { failure = error }
                await Self.dismiss(picker)
                if closing == nil {
                    // DeviceDiscoveryUI may close before WiFiAware publishes the new pairing.
                    closing = Task {
                        if let devices = try? await PeerDeviceDirectory.systemPairedDevices() {
                            if let device = session.newlyPaired(in: devices) {
                                output.yield(.pickedSystemPair(device))
                                return
                            }
                        }
                        try? await Task.sleep(for: .seconds(8))
                        output.yield(.finished)
                    }
                }
            case .pickedSystemPair(let device):
                return device
            case .finished:
                if let failure { throw failure }
                return nil
            }
        }
        await Self.dismiss(picker)
        throw CancellationError()
    }

    private static func isCancellation(_ error: Error) -> Bool {
        if error is CancellationError { return true }
        if case .posix(.ECANCELED) = error as? NWError { return true }
        let error = error as NSError
        return error.domain == NSCocoaErrorDomain && error.code == NSUserCancelledError
    }

    @available(iOS 26.0, *)
    private static func pairedEndpoint(for endpoint: NWEndpoint, subscription: WASubscribableService) async throws -> WAEndpoint {
        try Task.checkCancellation()
        if #available(iOS 26.4, *) {
            guard let selected = endpoint.wifiAware else { throw PeerDiscoveryError.unavailable }
            return selected
        }

        // Earlier systems expose the paired device only through a typed browse result.
        let provider = WASubscriberBrowser.wifiAware(.connecting(to: .allPairedDevices, from: subscription))
        let browser = NWBrowser(for: provider.makeDescriptor(), using: provider.configureParameters(nil))
        let (matches, output) = AsyncThrowingStream<WAEndpoint, Error>.makeStream()
        browser.browseResultsChangedHandler = { results, _ in
            guard let result = results.first(where: { $0.endpoint == endpoint }) else { return }
            do {
                guard let selected = try provider.makeEndpoint(from: result) else { throw PeerDiscoveryError.unavailable }
                output.yield(selected)
                output.finish()
            } catch { output.finish(throwing: error) }
        }
        browser.stateUpdateHandler = { state in
            if case .failed(let error) = state { output.finish(throwing: error) }
        }
        let timeout = Task {
            try await Task.sleep(for: .seconds(15))
            output.finish(throwing: PeerDiscoveryError.timedOut)
        }
        defer { browser.cancel(); timeout.cancel() }
        browser.start(queue: .main)
        var iterator = matches.makeAsyncIterator()
        guard let selected = try await iterator.next() else { throw CancellationError() }
        try Task.checkCancellation()
        return selected
    }

    private static func dismiss(_ controller: UIViewController) async {
        guard controller.presentingViewController != nil else { return }
        if controller.isBeingDismissed {
            await PresentationDismissalSequencer.waitUntilDismissed { controller.presentingViewController != nil }
        } else {
            await withCheckedContinuation { continuation in
                controller.dismiss(animated: ConsideringUser.animated) { continuation.resume() }
            }
        }
    }
}

struct NearbyPairingSession {
    private var initialIDs: Set<String>?
    private var observedIDs = Set<String>()

    init(initialIDs: Set<String>? = nil) { self.initialIDs = initialIDs }

    mutating func newlyPaired(in devices: [PeerDiscoveredDevice]) -> PeerDiscoveredDevice? {
        guard let initialIDs else {
            initialIDs = Set(devices.map(\.id))
            return nil
        }
        observedIDs.formUnion(devices.lazy.map(\.id).filter { !initialIDs.contains($0) })
        guard observedIDs.count == 1 else { return nil }
        return devices.first { observedIDs.contains($0.id) }
    }
}
