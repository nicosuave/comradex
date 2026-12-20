import ComradexWidgetCore
import Darwin
import Foundation

struct AgyUsageBucket: Equatable, Sendable {
    let id: String
    let label: String
    let shortLabel: String
    let description: String?
    let windowSeconds: UInt64?
    let remainingPercent: Int
    let resetsAtUnix: Int64?

    var summaryText: String {
        shortLabel.isEmpty ? "\(remainingPercent)% left" : "\(shortLabel) \(remainingPercent)% left"
    }
}

struct AgyUsageGroup: Equatable, Sendable {
    let name: String
    let description: String?
    /// Buckets ordered shortest window first.
    let buckets: [AgyUsageBucket]

    /// Models listed in `description`, if it follows the CLI's `"Models within this group: ..."` format.
    var modelNames: [String] {
        guard let description else { return [] }
        let prefix = "Models within this group:"
        guard description.lowercased().hasPrefix(prefix.lowercased()) else { return [] }
        return description.dropFirst(prefix.count)
            .split(separator: ",")
            .map { $0.trimmingCharacters(in: .whitespacesAndNewlines) }
            .filter { !$0.isEmpty }
    }

    /// The bucket that summarizes this group on its top-level menu row.
    /// Exhausted buckets win (preferring the one that resets last); otherwise the
    /// tightest bucket wins (preferring the shorter window on ties).
    var summaryBucket: AgyUsageBucket? {
        let exhausted = buckets.filter { $0.remainingPercent == 0 }
        if !exhausted.isEmpty {
            return exhausted.max { left, right in
                let leftReset = left.resetsAtUnix ?? 0
                let rightReset = right.resetsAtUnix ?? 0
                if leftReset != rightReset { return leftReset < rightReset }
                return (left.windowSeconds ?? 0) < (right.windowSeconds ?? 0)
            }
        }
        return buckets.min { $0.remainingPercent < $1.remainingPercent }
    }
}

struct AgyUsageSnapshot: Equatable, Sendable {
    let groups: [AgyUsageGroup]
    let description: String?
    let responseText: String?
    let fetchedAt: Date
}

enum AgyUsageState: Equatable, Sendable {
    case notInstalled
    case loading
    case loaded(AgyUsageSnapshot, staleError: String? = nil)
    case signInRequired(String)
    case failed(String)

    var isVisible: Bool {
        if case .notInstalled = self { return false }
        return true
    }
}

enum AgyUsageError: LocalizedError, Equatable, Sendable {
    case launchFailed(String)
    case timedOut
    case signInRequired(String)
    case commandFailed(String)
    case malformedOutput(String)

    var errorDescription: String? {
        switch self {
        case .launchFailed(let message): return message
        case .timedOut: return "Timed out waiting for agy usage."
        case .signInRequired(let message): return message
        case .commandFailed(let message): return message
        case .malformedOutput(let message): return message
        }
    }
}

protocol AgyUsageServing: Sendable {
    func resolveExecutable() -> String?
    func fetchUsage(executablePath: String) async throws -> AgyUsageSnapshot
}

struct AgyUsageClient: AgyUsageServing, Sendable {
    static let maximumOutputBytes = 1_048_576
    static let defaultTimeoutSeconds: TimeInterval = 15

    let environment: [String: String]
    let homeDirectory: String
    let timeoutSeconds: TimeInterval

    init(
        environment: [String: String] = ProcessInfo.processInfo.environment,
        homeDirectory: String = FileManager.default.homeDirectoryForCurrentUser.path,
        timeoutSeconds: TimeInterval = defaultTimeoutSeconds
    ) {
        self.environment = environment
        self.homeDirectory = homeDirectory
        self.timeoutSeconds = timeoutSeconds
    }

    func resolveExecutable() -> String? {
        Self.resolveExecutable(environment: environment, homeDirectory: homeDirectory)
    }

    static func resolveExecutable(
        environment: [String: String] = ProcessInfo.processInfo.environment,
        homeDirectory: String = FileManager.default.homeDirectoryForCurrentUser.path
    ) -> String? {
        if let override = environment["AGY_EXECUTABLE"]?.trimmingCharacters(in: .whitespacesAndNewlines),
           !override.isEmpty
        {
            let expanded = expandTilde(override, homeDirectory: homeDirectory)
            if expanded.contains("/") {
                return isExecutableFile(atPath: expanded) ? expanded : nil
            }
            return searchPath(named: expanded, pathValue: environment["PATH"])
        }

        if let found = searchPath(named: "agy", pathValue: environment["PATH"]) {
            return found
        }

        // GUI apps launched by LaunchServices inherit a minimal PATH without Homebrew or ~/.local/bin.
        let standardCandidates = [
            "/opt/homebrew/bin/agy",
            "/usr/local/bin/agy",
            "\(homeDirectory)/.local/bin/agy",
            "\(homeDirectory)/.antigravity/bin/agy",
            "\(homeDirectory)/.gemini/antigravity-cli/bin/agy",
            "/Applications/Antigravity.app/Contents/Resources/app/bin/agy",
        ]
        return standardCandidates.first { isExecutableFile(atPath: $0) }
    }

    func fetchUsage(executablePath: String) async throws -> AgyUsageSnapshot {
        let result = try await Self.run(
            executablePath: executablePath,
            arguments: ["usage", "--json"],
            environment: environment,
            timeoutSeconds: timeoutSeconds
        )
        return try Self.parse(
            stdout: result.stdout,
            stderr: result.stderr,
            exitCode: result.exitCode,
            now: Date()
        )
    }

    struct CommandOutput: Sendable {
        let stdout: Data
        let stderr: Data
        let exitCode: Int32
    }

    static func run(
        executablePath: String,
        arguments: [String],
        environment: [String: String],
        timeoutSeconds: TimeInterval
    ) async throws -> CommandOutput {
        try Task.checkCancellation()

        let process = Process()
        process.executableURL = URL(fileURLWithPath: executablePath)
        process.arguments = arguments
        process.environment = environment
        process.standardInput = FileHandle.nullDevice

        let stdoutPipe = Pipe()
        let stderrPipe = Pipe()
        process.standardOutput = stdoutPipe
        process.standardError = stderrPipe

        let state = ProcessState(process: process)

        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                let group = DispatchGroup()
                group.enter()
                process.terminationHandler = { _ in
                    group.leave()
                }

                guard state.beginLaunch() else {
                    process.terminationHandler = nil
                    try? stdoutPipe.fileHandleForReading.close()
                    try? stdoutPipe.fileHandleForWriting.close()
                    try? stderrPipe.fileHandleForReading.close()
                    try? stderrPipe.fileHandleForWriting.close()
                    continuation.resume(throwing: CancellationError())
                    return
                }

                do {
                    try process.run()
                } catch {
                    process.terminationHandler = nil
                    try? stdoutPipe.fileHandleForReading.close()
                    try? stdoutPipe.fileHandleForWriting.close()
                    try? stderrPipe.fileHandleForReading.close()
                    try? stderrPipe.fileHandleForWriting.close()
                    continuation.resume(throwing: AgyUsageError.launchFailed(error.localizedDescription))
                    return
                }

                state.markStarted()

                // Close parent copies of write ends so readers observe EOF when the child exits.
                try? stdoutPipe.fileHandleForWriting.close()
                try? stderrPipe.fileHandleForWriting.close()

                group.enter()
                DispatchQueue.global(qos: .utility).async {
                    let data = readBounded(from: stdoutPipe.fileHandleForReading, limit: maximumOutputBytes)
                    try? stdoutPipe.fileHandleForReading.close()
                    state.setStdout(data)
                    group.leave()
                }
                group.enter()
                DispatchQueue.global(qos: .utility).async {
                    let data = readBounded(from: stderrPipe.fileHandleForReading, limit: maximumOutputBytes)
                    try? stderrPipe.fileHandleForReading.close()
                    state.setStderr(data)
                    group.leave()
                }

                let timeoutItem = DispatchWorkItem {
                    state.timeout()
                }
                DispatchQueue.global(qos: .utility).asyncAfter(
                    deadline: .now() + max(0.05, timeoutSeconds),
                    execute: timeoutItem
                )

                group.notify(queue: DispatchQueue.global(qos: .utility)) {
                    timeoutItem.cancel()
                    let snapshot = state.snapshot()
                    if snapshot.timedOut {
                        continuation.resume(throwing: AgyUsageError.timedOut)
                    } else if snapshot.cancelled {
                        continuation.resume(throwing: CancellationError())
                    } else {
                        continuation.resume(returning: CommandOutput(
                            stdout: snapshot.stdout,
                            stderr: snapshot.stderr,
                            exitCode: process.terminationStatus
                        ))
                    }
                }
            }
        } onCancel: {
            state.cancel()
        }
    }

    static func parse(
        stdout: Data,
        stderr: Data,
        exitCode: Int32,
        now: Date = Date()
    ) throws -> AgyUsageSnapshot {
        let stderrText = cleanErrorText(String(decoding: stderr, as: UTF8.self))
        let stdoutText = cleanErrorText(String(decoding: stdout, as: UTF8.self))

        if exitCode != 0 {
            let message = extractJSONError(from: stdout)
                ?? (stderrText.isEmpty ? stdoutText : stderrText)
            let detail = message.isEmpty ? "agy usage exited with status \(exitCode)." : message
            if looksLikeSignInError(detail) {
                throw AgyUsageError.signInRequired(detail)
            }
            throw AgyUsageError.commandFailed(detail)
        }

        guard !stdout.isEmpty else {
            let detail = stderrText.isEmpty ? "agy usage returned empty output." : stderrText
            if looksLikeSignInError(detail) {
                throw AgyUsageError.signInRequired(detail)
            }
            throw AgyUsageError.malformedOutput(detail)
        }

        let decoded: RawAgyUsageEnvelope
        do {
            decoded = try JSONDecoder().decode(RawAgyUsageEnvelope.self, from: stdout)
        } catch {
            if !stderrText.isEmpty, looksLikeSignInError(stderrText) {
                throw AgyUsageError.signInRequired(stderrText)
            }
            throw AgyUsageError.malformedOutput("Could not decode agy usage JSON.")
        }

        if let status = decoded.status, status.caseInsensitiveCompare("SUCCESS") != .orderedSame {
            let detail = cleanErrorText(decoded.error ?? decoded.response ?? "agy usage reported status \(status).")
            if looksLikeSignInError(detail) {
                throw AgyUsageError.signInRequired(detail)
            }
            throw AgyUsageError.commandFailed(detail)
        }

        let groups = (decoded.command?.data?.groups ?? []).map { rawGroup -> AgyUsageGroup in
            let buckets = (rawGroup.buckets ?? []).compactMap(Self.normalizeBucket).sorted { left, right in
                let leftDuration = left.windowSeconds ?? .max
                let rightDuration = right.windowSeconds ?? .max
                if leftDuration != rightDuration { return leftDuration < rightDuration }
                return left.id < right.id
            }
            return AgyUsageGroup(
                name: rawGroup.name,
                description: nonEmpty(rawGroup.description),
                buckets: buckets
            )
        }

        return AgyUsageSnapshot(
            groups: groups,
            description: nonEmpty(decoded.command?.data?.description),
            responseText: nonEmpty(decoded.response),
            fetchedAt: now
        )
    }

    private static func normalizeBucket(_ raw: RawAgyUsageBucket) -> AgyUsageBucket? {
        guard let remainingFraction = raw.remainingFraction else { return nil }
        let clamped = min(1.0, max(0.0, remainingFraction))
        let remainingPercent = Int((clamped * 100).rounded())
        let (label, shortLabel, windowSeconds) = describeWindow(
            window: raw.window,
            fallbackName: raw.name,
            id: raw.id
        )
        let resetsAtUnix = raw.resetTime.flatMap(parseISO8601Unix)
        return AgyUsageBucket(
            id: raw.id ?? raw.window ?? label,
            label: label,
            shortLabel: shortLabel,
            description: nonEmpty(raw.description),
            windowSeconds: windowSeconds,
            remainingPercent: remainingPercent,
            resetsAtUnix: resetsAtUnix
        )
    }

    static func describeWindow(
        window: String?,
        fallbackName: String?,
        id: String?
    ) -> (label: String, shortLabel: String, seconds: UInt64?) {
        let normalized = window?.trimmingCharacters(in: .whitespacesAndNewlines).lowercased() ?? ""
        switch normalized {
        case "5h", "five_hour", "5-hour":
            return ("5-hour", "5h", 18_000)
        case "daily", "24h", "1d":
            return ("Daily", "24h", 86_400)
        case "weekly", "7d", "1w":
            return ("Weekly", "7d", 604_800)
        case "monthly", "30d":
            return ("Monthly", "30d", 2_592_000)
        default:
            break
        }

        if normalized.hasSuffix("h"), let hours = UInt64(normalized.dropLast()), hours > 0 {
            let seconds = hours * 3_600
            return (UsageWindow.durationTitle(TimeInterval(seconds)), "\(hours)h", seconds)
        }
        if normalized.hasSuffix("d"), let days = UInt64(normalized.dropLast()), days > 0 {
            let seconds = days * 86_400
            return (UsageWindow.durationTitle(TimeInterval(seconds)), "\(days)d", seconds)
        }

        let cleanedName = cleanBucketName(fallbackName)
        let label = cleanedName ?? nonEmpty(window) ?? nonEmpty(id) ?? "Usage"
        let shortLabel = nonEmpty(window) ?? cleanedName ?? ""
        return (label, shortLabel, nil)
    }

    private static func cleanBucketName(_ name: String?) -> String? {
        guard var value = nonEmpty(name) else { return nil }
        for suffix in [" Limit Remaining", " Remaining", " Limit"] {
            if value.count > suffix.count,
               value.range(of: suffix, options: [.anchored, .backwards, .caseInsensitive]) != nil
            {
                value = String(value.dropLast(suffix.count)).trimmingCharacters(in: .whitespacesAndNewlines)
            }
        }
        return value.isEmpty ? nil : value
    }

    private static func parseISO8601Unix(_ value: String) -> Int64? {
        let trimmed = value.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else { return nil }
        let formatter = ISO8601DateFormatter()
        formatter.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        if let date = formatter.date(from: trimmed) {
            return Int64(date.timeIntervalSince1970)
        }
        formatter.formatOptions = [.withInternetDateTime]
        guard let date = formatter.date(from: trimmed) else { return nil }
        return Int64(date.timeIntervalSince1970)
    }

    private static func extractJSONError(from data: Data) -> String? {
        guard !data.isEmpty,
              let envelope = try? JSONDecoder().decode(RawAgyUsageEnvelope.self, from: data)
        else { return nil }
        return nonEmpty(cleanErrorText(envelope.error ?? envelope.response ?? ""))
    }

    private static func cleanErrorText(_ text: String) -> String {
        let trimmed = text.trimmingCharacters(in: .whitespacesAndNewlines)
        if trimmed.lowercased().hasPrefix("error:") {
            return trimmed.dropFirst("error:".count).trimmingCharacters(in: .whitespacesAndNewlines)
        }
        return trimmed
    }

    private static func looksLikeSignInError(_ text: String) -> Bool {
        let lower = text.lowercased()
        return lower.contains("sign in")
            || lower.contains("signed out")
            || lower.contains("not authenticated")
            || lower.contains("please login")
            || lower.contains("log in")
    }

    private static func nonEmpty(_ text: String?) -> String? {
        guard let trimmed = text?.trimmingCharacters(in: .whitespacesAndNewlines), !trimmed.isEmpty else {
            return nil
        }
        return trimmed
    }

    private static func searchPath(named name: String, pathValue: String?) -> String? {
        guard let pathValue, !pathValue.isEmpty else { return nil }
        for entry in pathValue.split(separator: ":") {
            let candidate = URL(fileURLWithPath: String(entry)).appendingPathComponent(name).path
            if isExecutableFile(atPath: candidate) { return candidate }
        }
        return nil
    }

    private static func expandTilde(_ path: String, homeDirectory: String) -> String {
        if path == "~" { return homeDirectory }
        if path.hasPrefix("~/") { return homeDirectory + String(path.dropFirst()) }
        return path
    }

    private static func isExecutableFile(atPath path: String) -> Bool {
        var isDirectory: ObjCBool = false
        guard FileManager.default.fileExists(atPath: path, isDirectory: &isDirectory),
              !isDirectory.boolValue
        else { return false }
        return FileManager.default.isExecutableFile(atPath: path)
    }

    private static func readBounded(from handle: FileHandle, limit: Int) -> Data {
        var data = Data()
        while true {
            guard let chunk = try? handle.read(upToCount: 4096), !chunk.isEmpty else { break }
            if data.count < limit {
                let remaining = limit - data.count
                data.append(chunk.prefix(remaining))
            }
        }
        return data
    }
}

private final class ProcessState: @unchecked Sendable {
    private let lock = NSLock()
    private let process: Process
    private var started = false
    private var cancelled = false
    private var timedOut = false
    private var stdout = Data()
    private var stderr = Data()

    init(process: Process) {
        self.process = process
    }

    func beginLaunch() -> Bool {
        lock.lock()
        defer { lock.unlock() }
        return !cancelled
    }

    func markStarted() {
        lock.lock()
        started = true
        let shouldTerminate = cancelled || timedOut
        lock.unlock()
        if shouldTerminate {
            Self.terminate(process)
        }
    }

    func setStdout(_ data: Data) {
        lock.lock()
        stdout = data
        lock.unlock()
    }

    func setStderr(_ data: Data) {
        lock.lock()
        stderr = data
        lock.unlock()
    }

    func cancel() {
        lock.lock()
        cancelled = true
        let shouldTerminate = started
        lock.unlock()
        if shouldTerminate {
            Self.terminate(process)
        }
    }

    func timeout() {
        lock.lock()
        timedOut = true
        let shouldTerminate = started
        lock.unlock()
        if shouldTerminate {
            Self.terminate(process)
        }
    }

    func snapshot() -> (stdout: Data, stderr: Data, timedOut: Bool, cancelled: Bool) {
        lock.lock()
        defer { lock.unlock() }
        return (stdout, stderr, timedOut, cancelled)
    }

    private static func terminate(_ process: Process) {
        guard process.isRunning else { return }
        process.terminate()
        let pid = process.processIdentifier
        guard pid > 0 else { return }
        DispatchQueue.global(qos: .utility).asyncAfter(deadline: .now() + 1) {
            if process.isRunning {
                Darwin.kill(pid, SIGKILL)
            }
        }
    }
}

private struct RawAgyUsageEnvelope: Decodable {
    let status: String?
    let response: String?
    let error: String?
    let command: RawAgyCommand?
}

private struct RawAgyCommand: Decodable {
    let name: String?
    let data: RawAgyUsageData?
}

private struct RawAgyUsageData: Decodable {
    let description: String?
    let groups: [RawAgyUsageGroup]?
}

private struct RawAgyUsageGroup: Decodable {
    let name: String
    let description: String?
    let buckets: [RawAgyUsageBucket]?
}

private struct RawAgyUsageBucket: Decodable {
    let id: String?
    let name: String?
    let description: String?
    let window: String?
    let remainingFraction: Double?
    let resetTime: String?

    enum CodingKeys: String, CodingKey {
        case id, name, description, window
        case remainingFraction = "remaining_fraction"
        case resetTime = "reset_time"
    }
}
