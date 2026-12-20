import ComradexWidgetCore
import Foundation
import SwiftUI
import OSLog

@MainActor
final class ComradexStore: ObservableObject {
    @Published private(set) var snapshot: UIStatusSnapshot?
    @Published private(set) var agyUsage: AgyUsageState = .notInstalled
    @Published private(set) var login: LoginSnapshot?
    @Published private(set) var isRefreshing = false
    @Published private(set) var isRefreshingAgy = false
    @Published private(set) var updatingPool: String?
    @Published private(set) var connectingAccount: String?
    @Published private(set) var updatingCredits: String?
    @Published private(set) var resettingAccount: String?
    @Published private(set) var resetMessage: String?
    @Published private(set) var resetDetail: String?
    @Published private(set) var pendingResetCredits: [String: [String: ResetCreditSnapshot]] = [:]
    private var resetRequestIDs: [String: String] = [:]
    @Published private(set) var errorMessage: String?
    @Published private(set) var actionErrorMessage: String?
    @Published private(set) var lastSuccessfulRefresh: Date?
    @Published private(set) var claudeUsage: ClaudeUsageWindow
    private let logger = Logger(subsystem: "com.nicosuave.comradex.menu", category: "connection")

    static let agyRefreshInterval: TimeInterval = 5 * 60
    static let agyMenuOpenMinInterval: TimeInterval = 60

    var isLoginRunning: Bool { login?.state == .running }

    private let client: any ControlServing
    private let agyClient: (any AgyUsageServing)?
    private let widgetPublisher: WidgetUsagePublisher
    private let defaults: UserDefaults
    private let now: () -> Date
    private var loginTask: Task<Void, Never>?
    private var statusGeneration: UInt64 = 0
    private var lastAgyCheck: Date?
    private var agyRefreshPending = false

    convenience init(
        widgetPublisher: WidgetUsagePublisher? = nil,
        defaults: UserDefaults = .standard
    ) {
        self.init(
            client: ControlSocketClient(),
            agyClient: AgyUsageClient(),
            widgetPublisher: widgetPublisher,
            defaults: defaults
        )
    }

    init(
        client: any ControlServing,
        agyClient: (any AgyUsageServing)? = nil,
        widgetPublisher: WidgetUsagePublisher? = nil,
        defaults: UserDefaults = .standard,
        now: @escaping () -> Date = Date.init
    ) {
        self.client = client
        self.agyClient = agyClient
        self.widgetPublisher = widgetPublisher ?? WidgetUsagePublisher()
        self.defaults = defaults
        self.now = now
        claudeUsage = defaults.string(forKey: ClaudeUsageWindow.defaultsKey).flatMap(ClaudeUsageWindow.init) ?? .fiveHour
    }

    /// A display preference only; routing still considers every quota window.
    func setClaudeUsage(_ window: ClaudeUsageWindow) {
        guard window != claudeUsage else { return }
        claudeUsage = window
        defaults.set(window.rawValue, forKey: ClaudeUsageWindow.defaultsKey)
        if let snapshot { widgetPublisher.publish(snapshot, claudeUsage: window, userInitiated: true) }
    }

    /// The widget's view of the latest status, dated by when the daemon was last read so
    /// remote viewers can tell when the menu app lost its connection.
    var usageSnapshot: UsageSnapshot? {
        guard let snapshot, let lastSuccessfulRefresh else { return nil }
        return UsageSnapshot(status: snapshot, publishedAt: lastSuccessfulRefresh, claudeUsage: claudeUsage)
    }

    deinit { loginTask?.cancel() }

    func refresh(fetchUsage: Bool = false) async {
        guard !isRefreshing, updatingPool == nil, updatingCredits == nil, resettingAccount == nil else { return }
        let generation = statusGeneration
        isRefreshing = true
        defer { isRefreshing = false }
        if fetchUsage {
            do {
                try await client.refreshUsage()
            } catch {
                errorMessage = error.localizedDescription
                return
            }
        }
        await readStatus(generation: generation)
    }

    /// Refreshes local Antigravity (`agy`) usage independently of the Comradex daemon.
    /// When `minInterval` is positive, recent checks are reused so 5-second daemon polls
    /// do not spawn `agy usage --json` repeatedly.
    func refreshAgyUsage(minInterval: TimeInterval = 0) async {
        guard let agyClient else { return }
        if isRefreshingAgy {
            if minInterval == 0 { agyRefreshPending = true }
            return
        }
        let currentTime = now()
        if minInterval > 0, let lastCheck = lastAgyCheck, currentTime.timeIntervalSince(lastCheck) < minInterval {
            return
        }

        isRefreshingAgy = true
        defer { isRefreshingAgy = false }

        while true {
            agyRefreshPending = false
            guard let executablePath = agyClient.resolveExecutable() else {
                lastAgyCheck = now()
                agyUsage = .notInstalled
                return
            }

            if case .notInstalled = agyUsage {
                agyUsage = .loading
            }

            do {
                let fetched = try await agyClient.fetchUsage(executablePath: executablePath)
                lastAgyCheck = now()
                agyUsage = .loaded(fetched, staleError: nil)
            } catch is CancellationError {
                return
            } catch let error as AgyUsageError {
                lastAgyCheck = now()
                applyAgyError(error)
            } catch {
                lastAgyCheck = now()
                applyAgyError(.commandFailed(error.localizedDescription))
            }

            guard agyRefreshPending, !Task.isCancelled else { return }
        }
    }

    private func applyAgyError(_ error: AgyUsageError) {
        let message = error.localizedDescription
        if case .signInRequired = error {
            agyUsage = .signInRequired(message)
            return
        }
        if case .loaded(let previous, let previousError) = agyUsage {
            if previousError != message {
                logger.error("Agy usage refresh failed: \(message, privacy: .private)")
            }
            agyUsage = .loaded(previous, staleError: message)
            return
        }
        if agyUsage != .failed(message) {
            logger.error("Agy usage refresh failed: \(message, privacy: .private)")
        }
        agyUsage = .failed(message)
    }

    func apply(agyUsage state: AgyUsageState) {
        agyUsage = state
    }

    private func readStatus(generation: UInt64) async {
        do {
            let status = try await client.status()
            guard generation == statusGeneration else { return }
            apply(status: status)
        } catch is CancellationError {
            return
        } catch {
            guard generation == statusGeneration else { return }
            if errorMessage != error.localizedDescription {
                logger.error("Status refresh failed: \(error.localizedDescription, privacy: .private)")
            }
            errorMessage = error.localizedDescription
        }
    }

    func setPreferred(pool: String, account: String?) async {
        guard updatingPool == nil, resettingAccount == nil else { return }
        updatingPool = pool
        // A poll already in flight can contain the previous preference. Never let
        // it overwrite the authoritative read after the user's selection.
        statusGeneration &+= 1
        defer { updatingPool = nil }
        do {
            if let updated = try await client.setPreferred(pool: pool, account: account) {
                apply(status: updated)
            } else {
                await readStatus(generation: statusGeneration)
            }
            actionErrorMessage = nil
        } catch {
            actionErrorMessage = error.localizedDescription
        }
    }

    func setAccountRole(pool: String, account: String, role: AccountRole) async {
        guard updatingPool == nil, connectingAccount == nil, resettingAccount == nil else { return }
        updatingPool = pool
        statusGeneration &+= 1
        defer { updatingPool = nil }
        do {
            let updated = try await client.setAccountRole(pool: pool, account: account, role: role)
            apply(status: updated)
            actionErrorMessage = nil
        } catch {
            actionErrorMessage = error.localizedDescription
        }
    }

    /// Lets an account draw on its credit balance once its included usage is gone, or stops it.
    /// Turning it on is called only after the native confirmation dialog.
    func setUseCredits(account: String, enabled: Bool) async {
        guard updatingCredits == nil, updatingPool == nil, connectingAccount == nil, resettingAccount == nil else { return }
        updatingCredits = account
        // A poll already in flight can contain the previous setting.
        statusGeneration &+= 1
        defer { updatingCredits = nil }
        do {
            apply(status: try await client.setUseCredits(account: account, enabled: enabled))
            actionErrorMessage = nil
        } catch {
            actionErrorMessage = error.localizedDescription
        }
    }

    // Called only after the native confirmation dialog. Reuse the ID after an
    // ambiguous transport failure, and never choose a different credit on retry.
    func useResetCredit(account: String, creditID: String) async {
        guard resettingAccount == nil, updatingPool == nil, connectingAccount == nil, !isLoginRunning else { return }
        let key = "\(account)\n\(creditID)"
        let requestID = resetRequestIDs[key] ?? UUID().uuidString
        let selectedCredit = pendingResetCredits[account]?[creditID]
            ?? snapshot?.accounts.first(where: { $0.name == account })?.resetCredits?.credits?.first(where: { $0.id == creditID })
        resetRequestIDs[key] = requestID
        resettingAccount = account
        resetMessage = nil
        resetDetail = nil
        actionErrorMessage = nil
        statusGeneration &+= 1
        defer { resettingAccount = nil }
        do {
            let result = try await client.useResetCredit(account: account, creditID: creditID, requestID: requestID)
            resetRequestIDs[key] = nil
            pendingResetCredits[account]?[creditID] = nil
            let succeeded = result.code == "reset" || result.code == "already_redeemed"
            if !succeeded || result.refreshError != nil {
                resetMessage = "\(account): \(result.message)"
            }
            if let error = result.refreshError {
                resetDetail = "Usage refresh failed: \(error)"
            }
        } catch {
            if let selectedCredit { pendingResetCredits[account, default: [:]][creditID] = selectedCredit }
            resetMessage = "Reset not confirmed for \(account) — retry from its reset menu"
            resetDetail = "\(error.localizedDescription) Request ID: \(requestID)"
        }
        await readStatus(generation: statusGeneration)
    }

    func beginLogin(account: String) {
        guard !isLoginRunning, resettingAccount == nil else { return }
        loginTask?.cancel()
        // A new attempt must not inherit the previous account's code or session.
        let provider = snapshot?.accounts.first(where: { $0.name == account })?.isClaude == true ? "claude" : "codex"
        login = LoginSnapshot(account: account, provider: provider, state: .running)
        loginTask = Task { [weak self] in
            guard let self else { return }
            do {
                var current = try await client.startLogin(account: account)
                apply(login: current)
                while current.state == .running && !Task.isCancelled {
                    guard let sessionID = current.sessionID, !sessionID.isEmpty else {
                        throw ControlSocketError.malformedResponse
                    }
                    try await Task.sleep(nanoseconds: 1_000_000_000)
                    current = try await client.loginStatus(sessionID: sessionID)
                    apply(login: current)
                }
                if current.state == .succeeded { await refresh(fetchUsage: current.isClaude) }
            } catch is CancellationError {
                return
            } catch {
                apply(login: LoginSnapshot(account: account, provider: provider, sessionID: login?.sessionID, state: .failed, error: error.localizedDescription))
            }
        }
    }

    func connectExistingLogin(account: String) async {
        guard connectingAccount == nil, !isLoginRunning, updatingPool == nil, resettingAccount == nil else { return }
        connectingAccount = account
        defer { connectingAccount = nil }
        do {
            try await client.connectExistingLogin(account: account)
            // The daemon acknowledges before reloading. Wait until the new account
            // is visible instead of reporting the old inbound snapshot as success.
            for _ in 0..<40 {
                try await Task.sleep(nanoseconds: 250_000_000)
                if let updated = try? await client.status(),
                   let connected = updated.accounts.first(where: { $0.name == account }),
                   !connected.isInbound {
                    apply(status: updated)
                    actionErrorMessage = nil
                    return
                }
            }
            throw ControlSocketError.daemon("Login connection saved, but Comradex has not reconnected yet. Refresh to check its status.")
        } catch is CancellationError {
            return
        } catch {
            actionErrorMessage = error.localizedDescription
        }
    }

    func apply(status: UIStatusSnapshot) {
        if errorMessage != nil { logger.info("Status connection recovered") }
        snapshot = status
        lastSuccessfulRefresh = Date()
        errorMessage = nil
        widgetPublisher.publish(status, claudeUsage: claudeUsage)
    }

    func apply(login value: LoginSnapshot) {
        let sameAccount = value.account.isEmpty || value.account == login?.account
        let sameSession = value.sessionID == nil || login?.sessionID == nil || value.sessionID == login?.sessionID
        let previous = sameAccount && sameSession ? login : nil
        login = LoginSnapshot(
            account: value.account.isEmpty ? (previous?.account ?? "") : value.account,
            sessionID: value.sessionID ?? previous?.sessionID,
            state: value.state,
            verificationURI: value.verificationURI ?? previous?.verificationURI,
            userCode: value.userCode ?? previous?.userCode,
            error: value.error
        )
    }
}
