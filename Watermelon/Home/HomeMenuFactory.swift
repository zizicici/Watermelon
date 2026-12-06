import UIKit

enum NewStorageDestination: Hashable {
    case smb
    case smbDiscovery
    case webdav
    case externalVolume
    case s3
    case sftp
    case onedrive
    case dropbox
    case googleDrive
    case iosDevice(IOSDeviceConnectionMethod, pairedID: String? = nil)
}

enum InboxTransferDestination {
    case profile(ServerProfileRecord)
    case browserLink
    case newStorage(NewStorageDestination)
}

@MainActor
struct HomeMenuFactory {
    private static let browserLinkWebsite = "https://wmlink.app"

    struct Hooks {
        var refreshLocalLibraryMenu: () -> Void
        var openLocalAlbumPicker: () -> Void
        var openBrowserLinkScanner: () -> Void
        var openNewStorageFlow: (NewStorageDestination) -> Void
        var openManageProfiles: () -> Void
        var openCurrentProfileSettings: () -> Void
        var scrollToMonth: (LibraryMonthKey) -> Void
        var openLocalIndex: () -> Void
        var openDuplicates: () -> Void
        var waitForNearbyPairing: () -> Void
    }

    private static let monthFormatter: DateFormatter = {
        let f = DateFormatter()
        f.setLocalizedDateFormatFromTemplate("MMM")
        return f
    }()

    private static let yearFormatter: DateFormatter = {
        let f = DateFormatter()
        f.setLocalizedDateFormatFromTemplate("yyyy")
        return f
    }()

    let store: HomeScreenStore
    let hooks: Hooks

    func buildLocalLibrary(isPad: Bool) -> UIMenu {
        let isSpecificAlbums = store.localLibraryScope.isSpecificAlbums
        let attributes: UIMenuElement.Attributes = store.canChangeLocalSource ? [] : .disabled
        let deviceMenu = HomeLocalLibraryMenu.deviceMenu(
            scope: store.localLibraryScope,
            isPad: isPad,
            attributes: attributes
        ) { [store, hooks] scope in
            store.setLocalLibraryScope(scope)
            hooks.refreshLocalLibraryMenu()
        }

        let specificAlbumsAction = UIAction(
            title: String(localized: "home.localSource.specificAlbums"),
            image: UIImage(systemName: "photo.stack"),
            attributes: attributes,
            state: isSpecificAlbums ? .on : .off
        ) { [hooks] _ in
            hooks.openLocalAlbumPicker()
        }

        let localIndexAction = UIAction(
            title: String(localized: "home.localIndex.title"),
            image: UIImage(systemName: "square.stack.3d.up"),
            attributes: attributes
        ) { [hooks] _ in
            hooks.openLocalIndex()
        }

        let duplicatesAction = UIAction(
            title: String(localized: "home.menu.duplicates"),
            image: UIImage(systemName: "rectangle.on.rectangle.slash"),
            attributes: attributes
        ) { [hooks] _ in
            hooks.openDuplicates()
        }

        let toolsSection = UIMenu(
            title: "",
            options: .displayInline,
            children: [localIndexAction, duplicatesAction]
        )

        return UIMenu(children: [deviceMenu, specificAlbumsAction, toolsSection])
    }

    func buildDestination() -> UIMenu {
        let peer = store.connectionController.peerConnection
        let activeProfile = peer?.profile ?? (store.connectionState.isConnected ? store.connectionState.activeProfile : nil)
        let hasCurrentNode = activeProfile != nil || peer != nil
        let busyAttributes: UIMenuElement.Attributes = store.canInteractWithRemoteNode ? [] : .disabled
        let linkAttributes: UIMenuElement.Attributes = store.canInteractWithRemoteNode &&
            !store.connectionController.hasPendingConnectionIntent && !store.connectionState.isConnected ? [] : .disabled

        var connectionChildren: [UIMenuElement] = []
        if hasCurrentNode {
            let disconnectAction = UIAction(
                title: String(localized: "home.menu.disconnect"),
                image: UIImage(systemName: "xmark.circle"),
                attributes: busyAttributes
            ) { [store] _ in
                store.disconnect()
            }
            if let activeProfile, !activeProfile.isBrowserLinkProfile {
                let currentProfileAction = UIAction(
                    title: String(localized: "home.menu.configureCurrentNode"),
                    image: UIImage(systemName: "slider.horizontal.3"),
                    attributes: busyAttributes
                ) { [hooks] _ in
                    hooks.openCurrentProfileSettings()
                }
                connectionChildren.append(contentsOf: [currentProfileAction, disconnectAction])
            } else { connectionChildren.append(disconnectAction) }
        } else {
            connectionChildren.append(contentsOf: buildProfileSwitchSections(
                excluding: activeProfile,
                attributes: busyAttributes
            ))
        }

        let connectionTitle = activeProfile.map {
            $0.isBrowserLinkProfile
                ? "\($0.name)\n\(String(localized: "link.node.backupToComputer"))"
                : "\($0.name)\n\($0.storageProfile.displaySubtitle)"
        } ?? peer?.name ?? String(localized: "home.overlay.connectNode")
        let connectionImage: UIImage? = if let activeProfile {
            activeProfile.isBrowserLinkProfile
                ? UIImage(systemName: "desktopcomputer")
                : StorageNodeIcon.image(for: activeProfile.storageProfile.storageType)
        } else {
            peer == nil ? UIImage(systemName: "link") : StorageNodeIcon.image(for: .iosDevice)
        }
        let connectionMenu = UIMenu(
            title: connectionTitle,
            image: connectionImage,
            options: hasCurrentNode ? .displayInline : [],
            children: connectionChildren
        )

        let manageSection = UIMenu(
            title: "",
            options: .displayInline,
            children: [makeAddStorageMenu(), makeManageProfilesAction()]
        )
        let service = store.peerDeviceService
        let groups = [IOSDeviceConnectionMethod.bonjour, .nearby].map { method in
            receivingModeMenu(for: method, service: service)
        }
        let discoveryMenu = UIMenu(title: String(localized: "peer.discovery.setting"),
            image: UIImage(systemName: "antenna.radiowaves.left.and.right"), children: groups)
        var connectionSectionChildren: [UIMenuElement] = [connectionMenu, discoveryMenu]
        if !store.connectionState.isConnected {
            let browserLinkAction = UIAction(
                title: String(localized: "link.node.backupToComputer"),
                subtitle: Self.browserLinkWebsite,
                image: UIImage(systemName: "desktopcomputer"),
                attributes: linkAttributes
            ) { [hooks] _ in
                hooks.openBrowserLinkScanner()
            }
            connectionSectionChildren.append(browserLinkAction)
        }
        if hasCurrentNode, activeProfile?.isBrowserLinkProfile != true, let switchNodeMenu = buildSwitchNode() {
            connectionSectionChildren.append(switchNodeMenu)
        }
        let connectionSection = UIMenu(title: "", options: .displayInline, children: connectionSectionChildren)
        let rootChildren: [UIMenuElement] = [manageSection, connectionSection]
        return UIMenu(children: rootChildren)
    }

    func buildInboxTransferDestination(
        onSelect: @escaping (InboxTransferDestination) -> Void
    ) -> UIMenu {
        let canChoose = store.canInteractWithRemoteNode && !store.connectionController.hasPendingConnectionIntent
        let attributes: UIMenuElement.Attributes = canChoose ? [] : .disabled
        let activeProfile = store.connectionState.isConnected ? store.connectionState.activeProfile : nil
        var profiles = store.savedProfiles.filter { $0.resolvedStorageType.supportsRepositoryStorage }
        if let activeProfile, activeProfile.resolvedStorageType.supportsRepositoryStorage,
           !profiles.contains(where: { $0.runtimeConnectionIdentity == activeProfile.runtimeConnectionIdentity }) {
            profiles.insert(activeProfile, at: 0)
        }

        var profilesByType: [StorageType: [UIAction]] = [:]
        var browserLinkActions: [UIAction] = []
        for profile in profiles {
            var subtitle = profile.isBrowserLinkProfile
                ? Self.browserLinkWebsite
                : profile.storageProfile.displaySubtitle
            if let id = profile.id, store.reachability(for: id) == .unreachable {
                subtitle = String(localized: "home.menu.offlineMarker") + subtitle
            }
            let action = UIAction(
                title: profile.name,
                subtitle: subtitle,
                image: profile.isBrowserLinkProfile
                    ? UIImage(systemName: "desktopcomputer")
                    : StorageNodeIcon.image(for: profile.storageProfile.storageType),
                attributes: attributes
            ) { _ in
                onSelect(.profile(profile))
            }
            if profile.isBrowserLinkProfile {
                browserLinkActions.append(action)
            } else {
                profilesByType[profile.storageProfile.storageType, default: []].append(action)
            }
        }

        var children: [UIMenuElement] = []
        children.append(contentsOf: browserLinkActions)
        for type in StorageType.nodeTypeDisplayOrder {
            guard let actions = profilesByType[type], !actions.isEmpty else { continue }
            children.append(UIMenu(
                title: type.sectionHeaderText,
                options: .displayInline,
                children: Array(actions.reversed())
            ))
        }
        children.append(UIAction(
            title: String(localized: "transfer.destination.computer"),
            subtitle: Self.browserLinkWebsite,
            image: UIImage(systemName: "desktopcomputer"),
            attributes: attributes
        ) { _ in
            onSelect(.browserLink)
        })
        children.append(makeInboxTransferAddStorageMenu(attributes: attributes, onSelect: onSelect))
        return UIMenu(children: Array(children.reversed()))
    }

    private func buildSwitchNode() -> UIMenu? {
        let activeProfile = store.connectionState.isConnected ? store.connectionState.activeProfile : nil
        let busyAttributes: UIMenuElement.Attributes = store.canInteractWithRemoteNode ? [] : .disabled
        let profileSections = buildProfileSwitchSections(excluding: activeProfile, attributes: busyAttributes)
        guard !profileSections.isEmpty else { return nil }
        return UIMenu(
            title: String(localized: "home.menu.switchNode"),
            children: profileSections
        )
    }

    func buildCategory(for intent: MonthIntent) -> UIMenu {
        let months = store.selection.months(for: intent)
        var byYear: [Int: [LibraryMonthKey]] = [:]
        for month in months { byYear[month.year, default: []].append(month) }

        let yearMenus = byYear.keys.sorted().map { year -> UIMenu in
            let actions = (byYear[year] ?? []).map { month -> UIAction in
                let row = store.rowLookup[month]
                let monthDate = Calendar.current.date(from: DateComponents(year: 2000, month: month.month))
                let title = monthDate.map(Self.monthFormatter.string(from:)) ?? String(format: "%02d", month.month)
                var parts: [String] = []
                if let lc = row?.local?.assetCount { parts.append(String(format: String(localized: "home.data.localCount"), lc)) }
                if let rc = row?.remote?.assetCount { parts.append(String(format: String(localized: "home.data.remoteCount"), rc)) }
                let subtitle = parts.isEmpty ? nil : ListFormatter.localizedString(byJoining: parts)
                return UIAction(title: title, subtitle: subtitle) { [hooks] _ in
                    hooks.scrollToMonth(month)
                }
            }
            let yearDate = Calendar.current.date(from: DateComponents(year: year))
            let yearTitle = yearDate.map(Self.yearFormatter.string(from:)) ?? String(year)
            return UIMenu(title: yearTitle, options: .displayInline, children: actions)
        }
        return UIMenu(children: yearMenus)
    }

    private func buildProfileSwitchSections(
        excluding activeProfile: ServerProfileRecord?,
        attributes: UIMenuElement.Attributes
    ) -> [UIMenuElement] {
        var profilesByType: [StorageType: [UIAction]] = [:]
        for profile in store.savedProfiles {
            if let active = activeProfile, active.id == profile.id { continue }
            let storageType = profile.storageProfile.storageType
            var subtitle = profile.storageProfile.displaySubtitle
            if let id = profile.id, store.reachability(for: id) == .unreachable {
                subtitle = String(localized: "home.menu.offlineMarker") + subtitle
            }
            let action = UIAction(
                title: profile.name,
                subtitle: subtitle,
                image: StorageNodeIcon.image(for: storageType),
                attributes: attributes
            ) { [store] _ in
                store.connectProfile(profile)
            }
            profilesByType[storageType, default: []].append(action)
        }

        var sections: [UIMenuElement] = []
        for type in StorageType.nodeTypeDisplayOrder {
            guard let actions = profilesByType[type], !actions.isEmpty else { continue }
            sections.append(UIMenu(title: type.sectionHeaderText, options: .displayInline, children: actions))
        }
        return sections
    }

    private func makeAddStorageMenu() -> UIMenu {
        let children = StorageType.nodeTypeDisplayOrder.map {
            Self.makeAddStorageElement(for: $0, nearbyAvailable: store.peerDeviceService.canPickNearbyDevice,
                unaddedNearby: { [store] in store.peerDeviceService.unaddedNearbyDevices(among: store.savedProfiles) },
                open: hooks.openNewStorageFlow)
        }
        return UIMenu(
            title: String(localized: "home.menu.addStorage"),
            image: UIImage(systemName: "plus.circle"),
            children: children
        )
    }

    private func makeInboxTransferAddStorageMenu(
        attributes: UIMenuElement.Attributes,
        onSelect: @escaping (InboxTransferDestination) -> Void
    ) -> UIMenu {
        UIMenu(
            title: String(localized: "home.menu.addStorage"),
            image: UIImage(systemName: "plus.circle"),
            children: StorageType.repositoryStorageTypes.reversed().map { type in
                Self.makeAddStorageElement(for: type, nearbyAvailable: false, attributes: attributes) { destination in
                    onSelect(.newStorage(destination))
                }
            }
        )
    }

    private func receivingModeMenu(for method: IOSDeviceConnectionMethod, service: PeerDeviceNodeService) -> UIMenu {
        let supported = method == .bonjour || service.supportsNearbyReceiving
        var actions = PeerNodeReceivingMode.options(for: method).map { mode in
            UIAction(title: mode.title, attributes: supported || mode == .disabled ? [] : .disabled,
                state: service.receivingMode(for: method) == mode ? .on : .off) { _ in
                service.setReceivingMode(mode, for: method)
            }
        }
        if method == .nearby {
            actions.append(UIAction(title: String(localized: "peer.pair.host"), image: UIImage(systemName: "link"),
                attributes: service.canShowNearbyPairing ? [] : .disabled) { [hooks] _ in
                hooks.waitForNearbyPairing()
            })
        }
        return UIMenu(title: method.technologyName, options: .displayInline, children: actions)
    }

    static func makeAddStorageElement(for type: StorageType, nearbyAvailable: Bool,
                                      unaddedNearby: (() -> [PeerDiscoveredDevice])? = nil,
                                      attributes: UIMenuElement.Attributes = [],
                                      open: @escaping (NewStorageDestination) -> Void) -> UIMenuElement {
        let image = StorageNodeIcon.image(for: type)
        let destination: NewStorageDestination
        switch type {
        case .smb:
            return UIMenu(title: type.sectionHeaderText, image: image, children: [
                UIAction(title: String(localized: "home.menu.smbManual"), attributes: attributes) { _ in open(.smb) },
                UIAction(title: String(localized: "home.menu.smbDiscovery"), image: UIImage(systemName: "bonjour"),
                         attributes: attributes) { _ in open(.smbDiscovery) }
            ])
        case .iosDevice:
            let bonjour = IOSDeviceConnectionMethod.bonjour, nearby = IOSDeviceConnectionMethod.nearby
            let lan = UIAction(title: bonjour.title, subtitle: bonjour.technologyName, attributes: attributes) { _ in open(.iosDevice(.bonjour)) }
            let pair = UIAction(title: nearby.title, subtitle: nearby.technologyName,
                attributes: nearbyAvailable ? attributes : .disabled) { _ in open(.iosDevice(.nearby)) }
            guard nearbyAvailable, let unaddedNearby else {
                return UIMenu(title: type.sectionHeaderText, image: image, children: [lan, pair])
            }
            let choices = UIDeferredMenuElement.uncached { completion in
                let devices = unaddedNearby()
                guard !devices.isEmpty else { completion([pair]); return }
                var actions = devices.map { device in
                    UIAction(title: device.name, attributes: attributes) { _ in open(.iosDevice(.nearby, pairedID: device.id)) }
                }
                actions.append(UIAction(title: String(localized: "peer.pair.host"), image: UIImage(systemName: "link"),
                    attributes: attributes) { _ in open(.iosDevice(.nearby)) })
                let menu = UIMenu(title: nearby.title, children: actions)
                menu.subtitle = nearby.technologyName
                completion([menu])
            }
            return UIMenu(title: type.sectionHeaderText, image: image, children: [lan, choices])
        case .externalVolume: destination = .externalVolume
        case .webdav: destination = .webdav
        case .s3: destination = .s3
        case .sftp: destination = .sftp
        case .onedrive: destination = .onedrive
        case .dropbox: destination = .dropbox
        case .googleDrive: destination = .googleDrive
        }
        return UIAction(title: type.sectionHeaderText, image: image, attributes: attributes) { _ in open(destination) }
    }

    private func makeManageProfilesAction() -> UIAction {
        UIAction(
            title: String(localized: "more.item.manageStorage"),
            image: UIImage(systemName: "list.bullet")
        ) { [hooks] _ in
            hooks.openManageProfiles()
        }
    }
}
