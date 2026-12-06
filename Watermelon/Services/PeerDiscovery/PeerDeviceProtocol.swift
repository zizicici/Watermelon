import Foundation

enum PeerDeviceProtocol {
    static let service = "_wm-device._tcp"
    static let maximumPayload = 65_536
    static let maximumInputChunk = 131_072
    static let maximumFramesPerBatch = 64
    static let version: UInt16 = 1

    enum Failure: Error, Equatable {
        case invalidFrame, excessiveLength, unknownMessage
    }

    struct Frame: Equatable, Sendable {
        enum Kind: UInt16, Sendable {
            case hello = 1, authentication = 2, ping = 3, pong = 4
            case authorizationDenied = 5
            case pairingMessage = 6, pairingProof = 7, trustedReconnect = 8
            case transferRequest = 10, transferReply = 11, transferChunk = 12
            case libraryRequest = 13, libraryReply = 14, libraryChanged = 15
            case transferReset = 16
        }
        let kind: Kind
        let requestID: UInt64
        let payload: Data

        func encode() throws -> Data {
            guard payload.count <= maximumPayload else { throw Failure.excessiveLength }
            var bytes: [UInt8] = [0x57, 0x4d, 0x44, 0x56, 1, 1]
            Self.append(UInt64(kind.rawValue), count: 2, to: &bytes)
            Self.append(UInt64(payload.count), count: 4, to: &bytes)
            Self.append(requestID, count: 8, to: &bytes)
            var data = Data(bytes)
            data.append(payload)
            return data
        }

        private static func append(_ value: UInt64, count: Int, to bytes: inout [UInt8]) {
            for offset in stride(from: (count - 1) * 8, through: 0, by: -8) {
                bytes.append(UInt8(truncatingIfNeeded: value >> offset))
            }
        }
    }

    struct Parser {
        private var buffer = Data()
        private var expectedLength = 20
        mutating func nextFrame(in input: Data, offset: inout Data.Index) throws -> Frame? {
            guard input.count <= maximumInputChunk else { throw Failure.excessiveLength }
            while offset < input.endIndex {
                let count = min(expectedLength - buffer.count, input.distance(from: offset, to: input.endIndex))
                let end = input.index(offset, offsetBy: count)
                buffer.append(contentsOf: input[offset..<end])
                offset = end
                guard buffer.count == expectedLength else { continue }
                if expectedLength == 20 {
                    let bytes = Array(buffer)
                    guard Array(bytes.prefix(6)) == [0x57, 0x4d, 0x44, 0x56, 1, 1] else {
                        throw Failure.invalidFrame
                    }
                    let length = Int(Self.number(bytes[8..<12]))
                    guard length <= maximumPayload else { throw Failure.excessiveLength }
                    let type = UInt16(Self.number(bytes[6..<8]))
                    guard Frame.Kind(rawValue: type) != nil else {
                        throw Failure.unknownMessage
                    }
                    expectedLength = 20 + length
                    if length > 0 { continue }
                }
                let bytes = Array(buffer.prefix(20))
                guard let kind = Frame.Kind(rawValue: UInt16(Self.number(bytes[6..<8]))) else { throw Failure.unknownMessage }
                let frame = Frame(kind: kind, requestID: Self.number(bytes[12..<20]), payload: Data(buffer.dropFirst(20)))
                buffer.removeAll(keepingCapacity: true)
                expectedLength = 20
                return frame
            }
            return nil
        }

        private static func number(_ bytes: ArraySlice<UInt8>) -> UInt64 {
            bytes.reduce(0) { ($0 << 8) | UInt64($1) }
        }
    }
}
