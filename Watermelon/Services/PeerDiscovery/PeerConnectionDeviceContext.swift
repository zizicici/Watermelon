import Foundation

@MainActor
final class PeerConnectionDeviceContext {
    private var token: UUID?
    private(set) var device: PeerDiscoveredDevice?
    var isActive: Bool { token != nil }

    func begin(device: PeerDiscoveredDevice? = nil) -> UUID {
        let token = UUID()
        self.token = token
        self.device = device
        return token
    }

    func end() {
        token = nil
        device = nil
    }

    func resolve(for token: UUID, using lookup: @MainActor () async throws -> PeerDiscoveredDevice?) async throws {
        try Task.checkCancellation()
        guard self.token == token else { throw CancellationError() }
        guard device == nil else { return }
        let device = try await lookup()
        try Task.checkCancellation()
        guard self.token == token else { throw CancellationError() }
        self.device = device
    }
}
