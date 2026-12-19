import Darwin
import Foundation

enum UIControlCommand: Equatable, Sendable {
    case status
    case refreshUsage
    case useResetCredit(account: String, creditID: String, requestID: String)
    case setAccountRole(pool: String, account: String, role: AccountRole)
    case setPreferred(pool: String, account: String?)
    case setUseCredits(account: String, enabled: Bool)
    case startLogin(account: String)
    case connectExistingLogin(account: String)
    case loginStatus(sessionID: String)

    func encoded() throws -> Data {
        let object: [String: Any]
        switch self {
        case .status:
            object = ["command": "ui_status"]
        case .refreshUsage:
            object = ["command": "ui_refresh_usage"]
        case .useResetCredit(let account, let creditID, let requestID):
            object = ["command": "ui_use_reset_credit", "account": account, "credit_id": creditID,
                      "request_id": requestID, "confirm": true]
        case .setPreferred(let pool, let account):
            object = [
                "command": "ui_set_preferred",
                "pool": pool,
                "account": account ?? NSNull(),
            ]
        case .setAccountRole(let pool, let account, let role):
            object = ["command": "ui_set_account_role", "pool": pool, "account": account, "role": role.rawValue]
        case .setUseCredits(let account, let enabled):
            object = ["command": "ui_set_use_credits", "account": account, "enabled": enabled]
        case .startLogin(let account):
            object = ["command": "ui_start_login", "account": account]
        case .connectExistingLogin(let account):
            object = ["command": "ui_connect_existing_login", "account": account]
        case .loginStatus(let sessionID):
            object = ["command": "ui_login_status", "session_id": sessionID]
        }
        var data = try JSONSerialization.data(withJSONObject: object, options: [.sortedKeys])
        data.append(0x0A)
        return data
    }
}

enum ControlSocketError: LocalizedError {
    case invalidPath(String)
    case socketCreation(Int32)
    case connection(String, Int32)
    case writeFailed(Int32)
    case readFailed(Int32)
    case oversizedResponse
    case emptyResponse
    case malformedResponse
    case daemon(String)

    var errorDescription: String? {
        switch self {
        case .invalidPath(let path): return "Control socket path is too long: \(path)"
        case .socketCreation(let code): return "Could not create control socket (errno \(code))."
        case .connection(let path, let code): return "Could not connect to \(path) (errno \(code))."
        case .writeFailed(let code): return "Could not send control request (errno \(code))."
        case .readFailed(let code): return "Could not read control response (errno \(code))."
        case .oversizedResponse: return "The daemon returned an oversized response."
        case .emptyResponse: return "The daemon returned an empty response."
        case .malformedResponse: return "The daemon returned an invalid response."
        case .daemon(let message): return message
        }
    }
}

protocol ControlServing: Sendable {
    func status() async throws -> UIStatusSnapshot
    func refreshUsage() async throws
    func useResetCredit(account: String, creditID: String, requestID: String) async throws -> ResetResultSnapshot
    func setAccountRole(pool: String, account: String, role: AccountRole) async throws -> UIStatusSnapshot
    func setPreferred(pool: String, account: String?) async throws -> UIStatusSnapshot?
    func setUseCredits(account: String, enabled: Bool) async throws -> UIStatusSnapshot
    func startLogin(account: String) async throws -> LoginSnapshot
    func connectExistingLogin(account: String) async throws
    func loginStatus(sessionID: String) async throws -> LoginSnapshot
}

final class ControlSocketClient: ControlServing, @unchecked Sendable {
    static let maximumResponseBytes = 1_048_576

    let socketPath: String

    init(environment: [String: String] = ProcessInfo.processInfo.environment) {
        if let override = environment["COMRADEX_CONTROL_SOCKET"], !override.isEmpty {
            socketPath = (override as NSString).expandingTildeInPath
        } else {
            socketPath = FileManager.default.homeDirectoryForCurrentUser
                .appendingPathComponent(".config/comradex/state/control.sock").path
        }
    }

    init(socketPath: String) {
        self.socketPath = socketPath
    }

    func status() async throws -> UIStatusSnapshot {
        let data = try await request(.status)
        return try Self.decode(UIStatusSnapshot.self, from: data, preferredKeys: ["status", "ui_status", "snapshot", "payload", "result"])
    }

    func refreshUsage() async throws {
        let data = try await request(.refreshUsage)
        _ = try Self.decode(UIStatusSnapshot.self, from: data, preferredKeys: ["status"])
    }

    func useResetCredit(account: String, creditID: String, requestID: String) async throws -> ResetResultSnapshot {
        let data = try await request(.useResetCredit(account: account, creditID: creditID, requestID: requestID))
        return try Self.decode(ResetResultSnapshot.self, from: data, preferredKeys: ["reset_result"])
    }

    func setPreferred(pool: String, account: String?) async throws -> UIStatusSnapshot? {
        _ = try await request(.setPreferred(pool: pool, account: account))
        return nil
    }

    func setAccountRole(pool: String, account: String, role: AccountRole) async throws -> UIStatusSnapshot {
        let data = try await request(.setAccountRole(pool: pool, account: account, role: role))
        return try Self.decode(UIStatusSnapshot.self, from: data, preferredKeys: ["status"])
    }

    func setUseCredits(account: String, enabled: Bool) async throws -> UIStatusSnapshot {
        let data = try await request(.setUseCredits(account: account, enabled: enabled))
        return try Self.decode(UIStatusSnapshot.self, from: data, preferredKeys: ["status"])
    }

    func startLogin(account: String) async throws -> LoginSnapshot {
        let data = try await request(.startLogin(account: account))
        return try Self.decode(LoginSnapshot.self, from: data, preferredKeys: ["login", "login_status", "payload", "result"])
    }

    func connectExistingLogin(account: String) async throws {
        struct Acknowledgement: Decodable { let ok: Bool }
        let data = try await request(.connectExistingLogin(account: account))
        let response = try Self.decode(Acknowledgement.self, from: data, preferredKeys: [])
        guard response.ok else { throw ControlSocketError.malformedResponse }
    }

    func loginStatus(sessionID: String) async throws -> LoginSnapshot {
        let data = try await request(.loginStatus(sessionID: sessionID))
        return try Self.decode(LoginSnapshot.self, from: data, preferredKeys: ["login", "login_status", "payload", "result"])
    }

    private func request(_ command: UIControlCommand) async throws -> Data {
        let path = socketPath
        let requestData = try command.encoded()
        let timeoutSeconds: Int
        if case .useResetCredit = command { timeoutSeconds = 120 } else { timeoutSeconds = 2 }
        return try await Task.detached(priority: .userInitiated) {
            try Self.send(requestData, to: path, timeoutSeconds: timeoutSeconds)
        }.value
    }

    static func decode<T: Decodable>(_ type: T.Type, from data: Data, preferredKeys: [String]) throws -> T {
        let root = try JSONSerialization.jsonObject(with: data)
        guard let object = root as? [String: Any] else { throw ControlSocketError.malformedResponse }
        if object["ok"] as? Bool == false {
            throw ControlSocketError.daemon(object["error"] as? String ?? "Control request failed.")
        }
        var payload: Any = object
        for key in preferredKeys {
            if let candidate = object[key], !(candidate is NSNull) {
                payload = candidate
                break
            }
        }
        let payloadData = try JSONSerialization.data(withJSONObject: payload)
        return try JSONDecoder().decode(type, from: payloadData)
    }

    static func send(_ data: Data, to path: String, timeoutSeconds: Int = 2) throws -> Data {
        let utf8 = Array(path.utf8CString)
        guard utf8.count <= MemoryLayout.size(ofValue: sockaddr_un().sun_path) else {
            throw ControlSocketError.invalidPath(path)
        }

        let descriptor = Darwin.socket(AF_UNIX, SOCK_STREAM, 0)
        guard descriptor >= 0 else { throw ControlSocketError.socketCreation(errno) }
        defer { Darwin.close(descriptor) }

        var timeout = timeval(tv_sec: timeoutSeconds, tv_usec: 0)
        setsockopt(descriptor, SOL_SOCKET, SO_RCVTIMEO, &timeout, socklen_t(MemoryLayout<timeval>.size))
        setsockopt(descriptor, SOL_SOCKET, SO_SNDTIMEO, &timeout, socklen_t(MemoryLayout<timeval>.size))
        var noSignal: Int32 = 1
        setsockopt(descriptor, SOL_SOCKET, SO_NOSIGPIPE, &noSignal, socklen_t(MemoryLayout<Int32>.size))

        var address = sockaddr_un()
        address.sun_family = sa_family_t(AF_UNIX)
        withUnsafeMutableBytes(of: &address.sun_path) { destination in
            utf8.withUnsafeBytes { source in
                destination.copyBytes(from: source)
            }
        }
        let addressLength = socklen_t(MemoryLayout<sa_family_t>.size + utf8.count)
        address.sun_len = UInt8(addressLength)
        let connected = withUnsafePointer(to: &address) { pointer in
            pointer.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.connect(descriptor, $0, addressLength)
            }
        }
        guard connected == 0 else { throw ControlSocketError.connection(path, errno) }

        try data.withUnsafeBytes { rawBuffer in
            guard let baseAddress = rawBuffer.baseAddress else { return }
            var sent = 0
            while sent < rawBuffer.count {
                let count = Darwin.write(descriptor, baseAddress.advanced(by: sent), rawBuffer.count - sent)
                guard count > 0 else { throw ControlSocketError.writeFailed(errno) }
                sent += count
            }
        }

        var response = Data()
        var buffer = [UInt8](repeating: 0, count: 4096)
        while response.count <= maximumResponseBytes {
            let count = Darwin.read(descriptor, &buffer, buffer.count)
            if count < 0 { throw ControlSocketError.readFailed(errno) }
            if count == 0 { break }
            response.append(buffer, count: count)
            if let newline = response.firstIndex(of: 0x0A) {
                response = response.prefix(upTo: newline)
                break
            }
        }
        guard response.count <= maximumResponseBytes else { throw ControlSocketError.oversizedResponse }
        guard !response.isEmpty else { throw ControlSocketError.emptyResponse }
        return response
    }
}
