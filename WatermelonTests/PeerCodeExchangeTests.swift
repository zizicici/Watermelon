#if DEBUG
import Network
import XCTest
@testable import Watermelon

@MainActor
final class PeerCodeExchangeTests: XCTestCase {
    private let host = String(repeating: "a", count: 64)
    private let client = String(repeating: "b", count: 64)

    func testProofBindsCodeIdentitiesChannelAndRoles() throws {
        let binding = Data(repeating: 1, count: 32)
        for (secret, peer, channel) in [("000020", client, binding),
                                        ("000019", String(repeating: "c", count: 64), binding),
                                        ("000019", client, Data(repeating: 2, count: 32))] {
            let a = try PeerCodeExchange(host: true, code: "000019", hostID: host, clientID: client, channelBinding: binding)
            let b = try PeerCodeExchange(host: false, code: secret, hostID: host, clientID: peer, channelBinding: channel)
            let hostProof = try a.finish(remoteMessage: b.message)
            let clientProof = try b.finish(remoteMessage: a.message)
            XCTAssertFalse(hostProof.verifies(clientProof.local))
            XCTAssertFalse(clientProof.verifies(hostProof.local))
            XCTAssertFalse(hostProof.verifies(hostProof.local))
        }
    }

    func testFreshExchangesCanAuthenticateOnlyOnTheSameTLSChannel() async throws {
        let parameters = BonjourPeerDiscovery.parameters()
        parameters.requiredLocalEndpoint = .hostPort(host: .ipv4(.loopback), port: .any)
        let listener = try NWListener(using: parameters)
        let listening = expectation(description: "listener ready")
        let bound = expectation(description: "both TLS endpoints ready")
        bound.expectedFulfillmentCount = 2
        var server: NWConnection?
        listener.stateUpdateHandler = { if case .ready = $0 { listening.fulfill() } }
        listener.newConnectionHandler = { connection in
            MainActor.assumeIsolated {
                server = connection
                connection.stateUpdateHandler = { if case .ready = $0 { bound.fulfill() } }
                connection.start(queue: .main)
            }
        }
        listener.start(queue: .main)
        defer { listener.cancel(); server?.cancel() }
        await fulfillment(of: [listening], timeout: 5)
        let socket = NWConnection(host: .ipv4(.loopback), port: try XCTUnwrap(listener.port), using: BonjourPeerDiscovery.parameters())
        socket.stateUpdateHandler = { if case .ready = $0 { bound.fulfill() } }
        socket.start(queue: .main)
        defer { socket.cancel() }
        await fulfillment(of: [bound], timeout: 5)
        let serverBinding = try XCTUnwrap(BonjourPeerDiscovery.channelBinding(try XCTUnwrap(server)))
        let clientBinding = try XCTUnwrap(BonjourPeerDiscovery.channelBinding(socket))
        let a = try PeerCodeExchange(host: true, code: "000019", hostID: host, clientID: client, channelBinding: serverBinding)
        let b = try PeerCodeExchange(host: false, code: "000019", hostID: host, clientID: client, channelBinding: clientBinding)
        let hostProof = try a.finish(remoteMessage: b.message)
        let clientProof = try b.finish(remoteMessage: a.message)
        XCTAssertTrue(hostProof.verifies(clientProof.local))
        XCTAssertTrue(clientProof.verifies(hostProof.local))
        let next = try PeerCodeExchange(host: true, code: "000019", hostID: host, clientID: client, channelBinding: serverBinding)
        XCTAssertNotEqual(a.message, next.message)
        XCTAssertFalse(try next.finish(remoteMessage: b.message).verifies(clientProof.local))
    }
}
#endif
