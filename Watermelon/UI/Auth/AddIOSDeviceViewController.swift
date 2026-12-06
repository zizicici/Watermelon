import Combine
import UIKit

final class AddIOSDeviceViewController: UITableViewController {
    private let service: PeerDeviceNodeService
    private let shouldPopToRootOnSave: Bool
    private let onSaved: (ServerProfileRecord, String) -> Void
    private var setupStarted = false
    private var committing = false
    private var pairingTask: Task<Void, Never>?
    private var browser: PeerDiscoveryModel?
    private var browserObserver: AnyCancellable?
    private var devices: [PeerDiscoveredDevice] = []
    private let spinner = UIActivityIndicatorView(style: .medium)
    init(service: PeerDeviceNodeService,
         shouldPopToRootOnSave: Bool, onSaved: @escaping (ServerProfileRecord, String) -> Void) {
        self.service = service
        self.shouldPopToRootOnSave = shouldPopToRootOnSave
        self.onSaved = onSaved
        super.init(style: .insetGrouped)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    deinit {
        pairingTask?.cancel()
        if let browser { Task { @MainActor in browser.stop(); await browser.awaitDrain() } }
        if setupStarted { let service = service; Task { @MainActor in service.endSetup() } }
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        title = IOSDeviceConnectionMethod.bonjour.title
        tableView.backgroundColor = .appBackground
        setupStarted = true
        service.beginSetup()
        startBrowsing()
    }

    override func viewWillDisappear(_ animated: Bool) {
        super.viewWillDisappear(animated)
        guard isMovingFromParent || isBeingDismissed || navigationController?.isBeingDismissed == true else { return }
        if let coordinator = transitionCoordinator, coordinator.isInteractive {
            coordinator.notifyWhenInteractionChanges { [weak self] context in
                if !context.isCancelled {
                    self?.pairingTask?.cancel()
                }
            }
        } else {
            pairingTask?.cancel()
        }
    }

    override func viewDidDisappear(_ animated: Bool) {
        super.viewDidDisappear(animated)
        if isMovingFromParent || isBeingDismissed || navigationController?.isBeingDismissed == true {
            browserObserver = nil
            browser?.stop()
            if setupStarted { setupStarted = false; service.endSetup() }
        }
    }

    @objc private func startBrowsing() {
        if browser == nil {
            let model = service.makeBrowser()
            browser = model
            browserObserver = model.objectWillChange.sink { [weak self] _ in
                Task { @MainActor [weak self] in self?.updateBrowser() }
            }
        }
        browser?.start()
        updateBrowser()
    }

    private func updateBrowser() {
        guard setupStarted, !committing else { return }
        devices = browser?.devices ?? []
        tableView.reloadSections(IndexSet(integer: 0), with: .none)
        if browser?.running == true {
            spinner.startAnimating()
            navigationItem.rightBarButtonItem = .init(customView: spinner)
        } else {
            spinner.stopAnimating()
            navigationItem.rightBarButtonItem = .init(barButtonSystemItem: .refresh, target: self, action: #selector(startBrowsing))
        }
    }

    override func numberOfSections(in tableView: UITableView) -> Int { 1 }
    override func tableView(_ tableView: UITableView, numberOfRowsInSection section: Int) -> Int { devices.count }

    override func tableView(_ tableView: UITableView, titleForHeaderInSection section: Int) -> String? {
        String(localized: "peer.device")
    }

    override func tableView(_ tableView: UITableView, titleForFooterInSection section: Int) -> String? {
        committing ? nil : browser?.status
    }

    override func tableView(_ tableView: UITableView, cellForRowAt indexPath: IndexPath) -> UITableViewCell {
        let cell = UITableViewCell(style: .default, reuseIdentifier: nil)
        cell.textLabel?.text = devices[indexPath.row].name
        return cell
    }

    override func tableView(_ tableView: UITableView, didSelectRowAt indexPath: IndexPath) {
        tableView.deselectRow(at: indexPath, animated: true)
        guard !committing, devices.indices.contains(indexPath.row) else { return }
        addBonjourDevice(devices[indexPath.row])
    }

    private func addBonjourDevice(_ device: PeerDiscoveredDevice) {
        committing = true
        browser?.stop()
        spinner.stopAnimating()
        devices = [device]
        tableView.reloadSections(IndexSet(integer: 0), with: .none)
        tableView.isUserInteractionEnabled = false
        navigationItem.rightBarButtonItem = nil
        navigationItem.prompt = String(localized: "peer.status.connecting")
        pairingTask = Task { [weak self, service] in
            do {
                let profile = try await service.addBonjourDevice(device) { [weak self] status in
                    self?.navigationItem.prompt = status
                }
                guard let self else { return }
                self.pairingTask = nil
                guard !Task.isCancelled else { return }
                self.finishSaving(profile)
            } catch {
                guard let self else { return }
                self.pairingTask = nil
                self.navigationItem.prompt = nil
                self.tableView.isUserInteractionEnabled = true
                self.committing = false
                if self.setupStarted, !Task.isCancelled {
                    self.startBrowsing()
                    self.presentError(error)
                }
            }
        }
    }

    private func finishSaving(_ profile: ServerProfileRecord) {
        StorageProfileSaveTransition.completeCreate(from: self, shouldPopToRoot: shouldPopToRootOnSave) { [onSaved] in
            onSaved(profile, "")
        }
    }

    private func presentError(_ error: Error) {
        let alert = UIAlertController(title: String(localized: "common.error"), message: error.localizedDescription, preferredStyle: .alert)
        alert.addAction(.init(title: String(localized: "common.ok"), style: .cancel))
        present(alert, animated: ConsideringUser.animated)
    }
}
