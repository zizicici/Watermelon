import Combine
import UIKit

final class IOSNodeDiscoverySettingsViewController: UITableViewController {
    private enum Row {
        case mode(IOSDeviceConnectionMethod, PeerNodeReceivingMode)
        case name
        case authorized(IOSDeviceIncomingAuthorization)
    }

    private let service: PeerDeviceNodeService
    private var authorizedDevices: [IOSDeviceIncomingAuthorization] = []
    private var observation: AnyCancellable?

    init(service: PeerDeviceNodeService) {
        self.service = service
        super.init(style: .insetGrouped)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    override func viewDidLoad() {
        super.viewDidLoad()
        title = String(localized: "peer.discovery.setting")
        tableView.backgroundColor = .appBackground
        observation = service.$receivingModes.combineLatest(service.$bonjourName, service.$receivingErrors, service.$servingConnection)
            .receive(on: RunLoop.main).sink { [weak self] _ in self?.refresh() }
    }

    override func viewWillAppear(_ animated: Bool) {
        super.viewWillAppear(animated)
        refresh()
    }

    private func refresh() {
        authorizedDevices = (try? service.profiles.incomingAuthorizations()) ?? []
        tableView.reloadData()
    }

    override func numberOfSections(in tableView: UITableView) -> Int {
        authorizedDevices.isEmpty ? 2 : 3
    }

    override func tableView(_ tableView: UITableView, numberOfRowsInSection section: Int) -> Int {
        switch section {
        case 0: PeerNodeReceivingMode.options(for: .bonjour).count + 1
        case 1: PeerNodeReceivingMode.options(for: .nearby).count
        default: authorizedDevices.count
        }
    }

    override func tableView(_ tableView: UITableView, titleForHeaderInSection section: Int) -> String? {
        switch section {
        case 0: IOSDeviceConnectionMethod.bonjour.technologyName
        case 1: IOSDeviceConnectionMethod.nearby.technologyName
        default: String(localized: "peer.authorization.devices")
        }
    }

    override func tableView(_ tableView: UITableView, titleForFooterInSection section: Int) -> String? {
        switch section {
        case 0: service.receivingErrors[.bonjour]
        case 1: service.receivingErrors[.nearby]
        default: nil
        }
    }

    private func row(at indexPath: IndexPath) -> Row {
        if indexPath.section == 2 { return .authorized(authorizedDevices[indexPath.row]) }
        let method: IOSDeviceConnectionMethod = indexPath.section == 0 ? .bonjour : .nearby
        let modes = PeerNodeReceivingMode.options(for: method)
        if method == .bonjour, indexPath.row == modes.count { return .name }
        return .mode(method, modes[indexPath.row])
    }

    private func isAvailable(_ mode: PeerNodeReceivingMode, for method: IOSDeviceConnectionMethod) -> Bool {
        mode == .disabled || method == .bonjour || service.supportsNearbyReceiving
    }

    override func tableView(_ tableView: UITableView, cellForRowAt indexPath: IndexPath) -> UITableViewCell {
        switch row(at: indexPath) {
        case let .mode(method, mode):
            let cell = UITableViewCell(style: .default, reuseIdentifier: nil)
            cell.textLabel?.text = mode.title
            cell.textLabel?.font = .preferredFont(forTextStyle: .body, compatibleWith: traitCollection)
            cell.textLabel?.adjustsFontForContentSizeCategory = true
            cell.textLabel?.numberOfLines = 0
            if service.receivingMode(for: method) == mode {
                cell.accessoryType = .checkmark
                cell.accessibilityTraits.insert(.selected)
            }
            if !isAvailable(mode, for: method) {
                cell.textLabel?.textColor = .tertiaryLabel
                cell.isUserInteractionEnabled = false
                cell.accessibilityTraits.insert(.notEnabled)
            }
            return cell
        case .name:
            return nameCell()
        case .authorized(let device):
            let cell = UITableViewCell(style: .value1, reuseIdentifier: nil)
            cell.textLabel?.text = device.name
            cell.detailTextLabel?.text = device.method.technologyName
            cell.selectionStyle = .none
            return cell
        }
    }

    override func tableView(_ tableView: UITableView, didSelectRowAt indexPath: IndexPath) {
        tableView.deselectRow(at: indexPath, animated: true)
        switch row(at: indexPath) {
        case let .mode(method, mode):
            guard isAvailable(mode, for: method) else { return }
            service.setReceivingMode(mode, for: method)
        case .name:
            editName()
        case .authorized:
            break
        }
    }

    override func tableView(_ tableView: UITableView, trailingSwipeActionsConfigurationForRowAt indexPath: IndexPath) -> UISwipeActionsConfiguration? {
        guard case .authorized(let device) = row(at: indexPath) else { return nil }
        let revoke = UIContextualAction(style: .destructive, title: String(localized: "peer.authorization.revoke")) { [weak self] _, _, complete in
            guard let self else { complete(false); return }
            do {
                try self.service.profiles.revokeIncoming(device)
                complete(true)
                self.refresh()
            } catch { complete(false); self.showError(error) }
        }
        return UISwipeActionsConfiguration(actions: [revoke])
    }

    private func editName() {
        let alert = UIAlertController(title: String(localized: "peer.discovery.name"), message: nil, preferredStyle: .alert)
        alert.addTextField { [service, traitCollection] field in
            field.text = service.bonjourName
            field.clearButtonMode = .whileEditing
            field.autocapitalizationType = .none
            field.autocorrectionType = .no
            field.font = .preferredFont(forTextStyle: .body, compatibleWith: traitCollection)
            field.adjustsFontForContentSizeCategory = true
        }
        alert.addAction(UIAlertAction(title: String(localized: "common.cancel"), style: .cancel))
        let save = UIAlertAction(title: String(localized: "common.save"), style: .default) { [weak self, weak alert] _ in
            guard let self, let text = alert?.textFields?.first?.text else { return }
            do { try self.service.setBonjourDisplayName(text) } catch { self.showError(error) }
        }
        save.isEnabled = false
        if let field = alert.textFields?.first {
            field.addAction(UIAction { [weak field, weak save, service] _ in
                let name = PeerDeviceDirectory.validDisplayName(field?.text ?? "")
                save?.isEnabled = name != nil && name != service.bonjourName
            }, for: .editingChanged)
        }
        alert.addAction(save)
        alert.preferredAction = save
        present(alert, animated: ConsideringUser.animated)
    }

    private func showError(_ error: Error) {
        let alert = UIAlertController(title: String(localized: "common.error"), message: error.localizedDescription, preferredStyle: .alert)
        alert.addAction(UIAlertAction(title: String(localized: "common.ok"), style: .cancel))
        present(alert, animated: ConsideringUser.animated)
    }

    private func nameCell() -> UITableViewCell {
        let cell = UITableViewCell(style: .value1, reuseIdentifier: nil)
        cell.textLabel?.text = String(localized: "auth.section.name")
        cell.textLabel?.font = .preferredFont(forTextStyle: .body, compatibleWith: traitCollection)
        cell.textLabel?.adjustsFontForContentSizeCategory = true
        cell.detailTextLabel?.text = service.bonjourName
        cell.detailTextLabel?.font = .preferredFont(forTextStyle: .body, compatibleWith: traitCollection)
        cell.detailTextLabel?.adjustsFontForContentSizeCategory = true
        cell.detailTextLabel?.numberOfLines = 0
        cell.accessoryType = .disclosureIndicator
        return cell
    }
}
