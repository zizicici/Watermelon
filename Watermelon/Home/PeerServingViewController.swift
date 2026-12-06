import SnapKit
import UIKit

final class PeerServingViewController: UIViewController {
    private let deviceName: String
    private let disconnect: () -> Void

    init(deviceName: String, disconnect: @escaping () -> Void) {
        self.deviceName = deviceName
        self.disconnect = disconnect
        super.init(nibName: nil, bundle: nil)
        modalPresentationStyle = .fullScreen
        isModalInPresentation = true
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground

        let heading = UILabel()
        heading.text = String(localized: "peer.serving.title")
        heading.font = .preferredFont(forTextStyle: .headline)
        heading.accessibilityTraits.insert(.header)

        let peer = UILabel()
        peer.text = String.localizedStringWithFormat(String(localized: "peer.serving.connected"), deviceName)
        peer.font = .preferredFont(forTextStyle: .subheadline)
        peer.textColor = .secondaryLabel
        for label in [heading, peer] {
            label.textAlignment = .center
            label.numberOfLines = 0
            label.adjustsFontForContentSizeCategory = true
        }

        var configuration = UIButton.Configuration.plain()
        configuration.title = String(localized: "home.menu.disconnect")
        configuration.titleLineBreakMode = .byWordWrapping
        let button = UIButton(configuration: configuration, primaryAction: UIAction { [disconnect] _ in disconnect() })
        button.snp.makeConstraints { $0.height.greaterThanOrEqualTo(44) }

        let scrollView = UIScrollView()
        view.addSubview(scrollView)
        scrollView.snp.makeConstraints { $0.edges.equalTo(view.safeAreaLayoutGuide) }

        let content = scrollView.contentLayoutGuide
        let stack = UIStackView(arrangedSubviews: [heading, peer, button])
        stack.axis = .vertical
        stack.alignment = .center
        stack.spacing = 6
        stack.setCustomSpacing(16, after: peer)
        scrollView.addSubview(stack)
        content.snp.makeConstraints { make in
            make.width.equalTo(scrollView.frameLayoutGuide)
            make.height.equalTo(scrollView.frameLayoutGuide).priority(.low)
        }
        stack.snp.makeConstraints { make in
            make.leading.trailing.equalTo(content).inset(24)
            make.centerY.equalTo(content)
            make.top.greaterThanOrEqualTo(content).offset(24)
        }
    }
}
