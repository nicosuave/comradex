import AppKit
import ComradexWidgetCore
import SwiftUI

private final class AccountRoleAction: NSObject {
    let pool: String
    let account: String
    let role: AccountRole

    init(pool: String, account: String, role: AccountRole) {
        self.pool = pool
        self.account = account
        self.role = role
    }
}

private final class CreditUseAction: NSObject {
    let account: AccountSnapshot
    init(account: AccountSnapshot) {
        self.account = account
    }
}

private final class ResetCreditAction: NSObject {
    let account: String
    let credit: ResetCreditSnapshot
    init(account: String, credit: ResetCreditSnapshot) {
        self.account = account
        self.credit = credit
    }
}

@MainActor
final class MenuBarController: NSObject, NSMenuDelegate {
    private let store: ComradexStore
    private var statusItem: NSStatusItem?
    private let menu = NSMenu()
    private var refreshTask: Task<Void, Never>?
    private var agyRefreshTask: Task<Void, Never>?
    private var pollingTask: Task<Void, Never>?
    private var loginWindowController: NSWindowController?
    private var isMenuOpen = false
    private var hasDeferredMenuUpdate = false
    private var usageRefreshPending = false
    private var poolLabels: [String: String] = [:]
    private let defaults: UserDefaults
    private var usageShareServer: UsageShareServer?

    var renderedMenu: NSMenu { menu }

    init(store: ComradexStore, defaults: UserDefaults = .standard) {
        self.store = store
        self.defaults = defaults
        super.init()
        menu.autoenablesItems = false
    }

    deinit {
        refreshTask?.cancel()
        agyRefreshTask?.cancel()
        pollingTask?.cancel()
        if let statusItem {
            NSStatusBar.system.removeStatusItem(statusItem)
        }
    }

    func start() {
        let statusItem = NSStatusBar.system.statusItem(withLength: NSStatusItem.variableLength)
        self.statusItem = statusItem
        statusItem.button?.image = StatusIcon.image
        statusItem.button?.imagePosition = .imageLeading
        menu.delegate = self
        statusItem.menu = menu
        if defaults.bool(forKey: UsageShareServer.enabledDefaultsKey) { startUsageSharing() }
        rebuildMenu()
        startPolling()
    }

    // The controller owns polling so completed requests also update the native menu.
    func startPolling(intervalNanoseconds: UInt64 = 5_000_000_000) {
        guard pollingTask == nil else { return }
        refreshStatus()
        refreshAgyUsage(minInterval: 0)
        pollingTask = Task { [weak self] in
            while !Task.isCancelled {
                do { try await Task.sleep(nanoseconds: intervalNanoseconds) }
                catch { return }
                guard !Task.isCancelled else { return }
                self?.refreshStatus()
                self?.refreshAgyUsage(minInterval: ComradexStore.agyRefreshInterval)
            }
        }
    }

    func showMenu() {
        statusItem?.button?.performClick(nil)
    }

    func stopPolling() {
        pollingTask?.cancel()
        pollingTask = nil
        refreshTask?.cancel()
        agyRefreshTask?.cancel()
        agyRefreshTask = nil
    }

    func menuWillOpen(_ menu: NSMenu) {
        rebuildMenu()
        isMenuOpen = true
        refreshStatus()
        refreshAgyUsage(minInterval: ComradexStore.agyMenuOpenMinInterval)
    }

    func menuDidClose(_ menu: NSMenu) {
        isMenuOpen = false
        if hasDeferredMenuUpdate {
            hasDeferredMenuUpdate = false
            rebuildMenu()
        }
        refreshStatus()
        refreshAgyUsage(minInterval: ComradexStore.agyMenuOpenMinInterval)
    }

    /// Accounts someone has to act on, named for the menu bar icon's tooltip.
    var attentionSummary: String? {
        let accounts = store.snapshot?.accounts ?? []
        let tasks = [
            ("Sign in again", accounts.filter(\.needsSignIn)),
            ("Check billing", accounts.filter(\.isSubscriptionBlocked)),
        ].filter { !$0.1.isEmpty }
        guard !tasks.isEmpty else { return nil }
        return tasks
            .map { task, accounts in "\(task): \(accounts.map(\.name).joined(separator: ", "))" }
            .joined(separator: "\n")
    }

    func rebuildMenu() {
        let attention = attentionSummary
        statusItem?.button?.title = attention == nil ? "" : "!"
        statusItem?.button?.toolTip = attention ?? "Comradex"
        menu.removeAllItems()

        let header = NSMenuItem(title: "Comradex", action: nil, keyEquivalent: "")
        if #available(macOS 14.4, *) {
            header.subtitle = connectionLabel
        } else {
            header.title = "Comradex · \(connectionLabel)"
        }
        header.image = NSImage(systemSymbolName: connectionIcon, accessibilityDescription: connectionLabel)
        header.toolTip = [
            store.lastSuccessfulRefresh.map { "Last updated: \($0.formatted(date: .omitted, time: .standard))" },
            store.errorMessage,
        ].compactMap { $0 }.joined(separator: "\n")
        menu.addItem(header)
        menu.addItem(.separator())

        if let snapshot = store.snapshot {
            addStatus(snapshot, showsAgySection: store.agyUsage.isVisible)
        } else if let error = store.errorMessage {
            addInformationalItem(
                error.contains("unknown variant") ? "Daemon update required" : "Comradex unavailable",
                icon: "exclamationmark.triangle.fill"
            )
        } else {
            addInformationalItem("Connecting…", icon: "arrow.triangle.2.circlepath")
        }

        addAgyUsage()

        if let message = store.resetMessage {
            addInformationalItem(message, icon: "arrow.counterclockwise")
            menu.items.last?.toolTip = store.resetDetail
            menu.items.last?.isEnabled = false
        }
        if let error = store.actionErrorMessage {
            addInformationalItem("Account change failed", icon: "exclamationmark.triangle.fill")
            menu.items.last?.toolTip = error
        }
        menu.addItem(.separator())
        if store.snapshot?.offersClaudeUsageChoice == true {
            menu.addItem(claudeUsageItem())
        }
        menu.addItem(usageSharingItem())
        menu.addItem(actionItem(
            title: store.isRefreshing ? "Refreshing…" : "Refresh",
            icon: "arrow.clockwise",
            action: #selector(refreshSelected(_:)),
            keyEquivalent: "r",
            enabled: !store.isRefreshing
        ))
        menu.addItem(actionItem(
            title: "Quit Comradex",
            action: #selector(quitSelected(_:)),
            keyEquivalent: "q"
        ))
    }

    private func addStatus(_ snapshot: UIStatusSnapshot, showsAgySection: Bool) {
        if snapshot.pools.isEmpty && snapshot.accounts.isEmpty {
            addInformationalItem("No pools or accounts configured", icon: "tray")
            return
        }

        let showsPoolHeaders = snapshot.pools.count > 1 || showsAgySection
        poolLabels = Self.poolLabels(snapshot)
        // Pools hold one provider each. List Codex before Claude, keeping configured order.
        let pools = snapshot.pools.filter { !Self.isClaudePool($0, in: snapshot) }
            + snapshot.pools.filter { Self.isClaudePool($0, in: snapshot) }
        for pool in pools {
            if showsPoolHeaders {
                menu.addItem(.sectionHeader(title: poolLabels[pool.name] ?? pool.name))
            }
            for member in pool.members {
                guard let account = snapshot.accounts.first(where: { $0.name == member }) else {
                    addInformationalItem("\(member) · Unavailable", icon: "questionmark.circle")
                    continue
                }
                addAccount(account, pool: pool)
            }
        }

        if snapshot.accounts.isEmpty {
            addInformationalItem("No accounts configured", icon: "tray")
        }

        let renderedAccountNames = Set(snapshot.pools.flatMap(\.members))
        for account in snapshot.accounts where !renderedAccountNames.contains(account.name) {
            addAccount(account, pool: nil)
        }
    }

    private func addAgyUsage() {
        switch store.agyUsage {
        case .notInstalled:
            return
        case .loading:
            menu.addItem(.sectionHeader(title: "Antigravity"))
            addInformationalItem("Loading usage…", icon: "arrow.triangle.2.circlepath")
        case .signInRequired(let message):
            menu.addItem(.sectionHeader(title: "Antigravity"))
            let item = NSMenuItem(title: "Antigravity · Sign-in required", action: nil, keyEquivalent: "")
            item.toolTip = message
            menu.addItem(item)
        case .failed(let message):
            menu.addItem(.sectionHeader(title: "Antigravity"))
            addInformationalItem("Usage unavailable", icon: "exclamationmark.triangle.fill")
            menu.items.last?.toolTip = message
        case .loaded(let snapshot, let staleError):
            menu.addItem(.sectionHeader(title: "Antigravity"))
            if snapshot.groups.isEmpty {
                let item = NSMenuItem(title: "No quota limits reported", action: nil, keyEquivalent: "")
                item.toolTip = staleError ?? snapshot.responseText ?? snapshot.description
                menu.addItem(item)
                return
            }
            for group in snapshot.groups {
                addAgyGroup(group)
            }
        }
    }

    private func addAgyGroup(_ group: AgyUsageGroup) {
        let detail = agyGroupDetail(group)
        let item = NSMenuItem(
            title: [group.name, detail.isEmpty ? nil : detail].compactMap { $0 }.joined(separator: " · "),
            action: nil,
            keyEquivalent: ""
        )
        let submenu = NSMenu()
        submenu.autoenablesItems = false
        if !group.buckets.isEmpty {
            submenu.addItem(.sectionHeader(title: "Usage Limits"))
            for bucket in group.buckets {
                let parts = [
                    bucket.label,
                    "\(bucket.remainingPercent)% left",
                    retryDescription(bucket.resetsAtUnix).map { "resets in \($0)" },
                ]
                let limitItem = NSMenuItem(
                    title: parts.compactMap { $0 }.joined(separator: " · "),
                    action: nil,
                    keyEquivalent: ""
                )
                limitItem.isEnabled = false
                limitItem.toolTip = bucket.description
                submenu.addItem(limitItem)
            }
        }
        let models = group.modelNames
        if !models.isEmpty {
            if !submenu.items.isEmpty { submenu.addItem(.separator()) }
            submenu.addItem(.sectionHeader(title: "Models"))
            for model in models {
                let modelItem = NSMenuItem(title: model, action: nil, keyEquivalent: "")
                modelItem.isEnabled = false
                submenu.addItem(modelItem)
            }
        } else if let description = group.description {
            if !submenu.items.isEmpty { submenu.addItem(.separator()) }
            let note = NSMenuItem(title: description, action: nil, keyEquivalent: "")
            note.isEnabled = false
            submenu.addItem(note)
        }
        if !submenu.items.isEmpty {
            item.submenu = submenu
        }
        menu.addItem(item)
    }

    private func agyGroupDetail(_ group: AgyUsageGroup) -> String {
        guard let bucket = group.summaryBucket else { return "Usage pending" }
        var detail = bucket.summaryText
        if let reset = retryDescription(bucket.resetsAtUnix) {
            detail += " · \(reset)"
        }
        return detail
    }

    private static func isClaudePool(_ pool: PoolSnapshot, in snapshot: UIStatusSnapshot) -> Bool {
        snapshot.accounts.contains { pool.members.contains($0.name) && $0.isClaude }
    }

    /// Names each pool by its provider. A provider with several pools adds the pool name.
    private static func poolLabels(_ snapshot: UIStatusSnapshot) -> [String: String] {
        let providers = Dictionary(uniqueKeysWithValues: snapshot.pools.map {
            ($0.name, isClaudePool($0, in: snapshot) ? "Claude" : "Codex")
        })
        return Dictionary(uniqueKeysWithValues: providers.map { pool, provider in
            let shared = providers.values.filter { $0 == provider }.count > 1
            return (pool, shared ? "\(provider) · \(pool)" : provider)
        })
    }

    private func addAccount(_ account: AccountSnapshot, pool: PoolSnapshot?) {
        let isPreferred = pool?.preferred == account.name
        let isPreserved = pool?.preserved == account.name
        let isLastUsed = pool?.wired == account.name
        let hasRunningLogin = store.isLoginRunning && store.login?.account == account.name
        let loginAction = account.needsSignIn || account.isLoginInProgress || hasRunningLogin
        let detail = hasRunningLogin ? "Login in progress…" : accountDetail(account)
        let item = NSMenuItem(
            title: [account.name, detail.isEmpty ? nil : detail].compactMap { $0 }.joined(separator: " · "),
            action: nil,
            keyEquivalent: ""
        )
        let submenu = NSMenu()
        submenu.autoenablesItems = false
        addUsageLimits(account, to: submenu)
        if let pool {
            if !submenu.items.isEmpty { submenu.addItem(.separator()) }
            submenu.addItem(.sectionHeader(title: "Routing in \(poolLabels[pool.name] ?? pool.name)"))
            let current: AccountRole = isPreferred ? .preferred : isPreserved ? .preserved : .normal
            for role in AccountRole.allCases {
                let choice = actionItem(
                    title: role.title,
                    action: #selector(accountRoleSelected(_:)),
                    enabled: store.updatingPool == nil && store.connectingAccount == nil
                )
                choice.state = role == current ? .on : .off
                choice.representedObject = AccountRoleAction(pool: pool.name, account: account.name, role: role)
                submenu.addItem(choice)
            }
        }
        if isLastUsed {
            submenu.addItem(.separator())
            let lastUsed = NSMenuItem(title: "Last used for an upstream request", action: nil, keyEquivalent: "")
            lastUsed.isEnabled = false
            submenu.addItem(lastUsed)
        }
        if loginAction {
            if !submenu.items.isEmpty { submenu.addItem(.separator()) }
            let login = actionItem(
                title: hasRunningLogin ? "Continue Sign In…" : "Sign In…",
                action: #selector(reloginSelected(_:)),
                enabled: store.updatingPool == nil && store.connectingAccount == nil
                    && (hasRunningLogin || (!store.isLoginRunning && !account.isLoginInProgress))
            )
            login.representedObject = account.name
            submenu.addItem(login)
        }
        if account.isInbound && !account.isClaude {
            if !submenu.items.isEmpty { submenu.addItem(.separator()) }
            let connect = actionItem(
                title: store.connectingAccount == account.name ? "Connecting Codex login…" : "Connect existing Codex login…",
                icon: "person.crop.circle.badge.checkmark",
                action: #selector(connectExistingLoginSelected(_:)),
                enabled: store.connectingAccount == nil && !store.isLoginRunning && store.updatingPool == nil
            )
            connect.representedObject = account.name
            submenu.addItem(connect)
        }
        if account.isManagedCodex && account.isSignedIn && !account.needsLoginAction {
            if !submenu.items.isEmpty { submenu.addItem(.separator()) }
            submenu.addItem(.sectionHeader(title: "Credits"))
            let balance = NSMenuItem(
                title: account.creditBalance?.summary ?? "Balance not reported yet",
                action: nil,
                keyEquivalent: ""
            )
            balance.isEnabled = false
            submenu.addItem(balance)
            let use = actionItem(
                title: "Use credits when out of usage",
                action: #selector(creditUseSelected(_:)),
                enabled: store.updatingCredits == nil && store.updatingPool == nil
                    && store.connectingAccount == nil && store.resettingAccount == nil
            )
            use.state = account.useCredits ? .on : .off
            use.representedObject = CreditUseAction(account: account)
            use.toolTip = "Keeps this account working after its included usage runs out by drawing on its credit balance. Accounts with included usage left are used first. Comradex never buys credits."
            submenu.addItem(use)
        }
        let pendingResets = store.pendingResetCredits[account.name] ?? [:]
        if account.resetCredits != nil || !pendingResets.isEmpty {
            if !submenu.items.isEmpty { submenu.addItem(.separator()) }
            let title = account.resetCredits.map { "\($0.availableCount()) resets available" }
                ?? "Reset confirmation pending"
            let resets = NSMenuItem(title: title, action: nil, keyEquivalent: "")
            let resetMenu = NSMenu()
            resetMenu.autoenablesItems = false
            if let error = account.resetCredits?.error {
                let unavailable = NSMenuItem(title: "Credit details unavailable — Refresh to retry", action: nil, keyEquivalent: "")
                unavailable.toolTip = error
                unavailable.isEnabled = false
                resetMenu.addItem(unavailable)
            }
            var listedCredits = (account.resetCredits?.credits ?? []).filter { $0.isAvailable() }
            for credit in pendingResets.values.sorted(by: { $0.id < $1.id })
                where !listedCredits.contains(where: { $0.id == credit.id }) {
                listedCredits.append(credit)
            }
            for credit in listedCredits {
                let isRetry = pendingResets[credit.id] != nil
                let title = "\(isRetry ? "Retry " : "")\(credit.displayTitle) · \(credit.expiryDescription)"
                let use = actionItem(title: title,
                    action: #selector(useResetSelected(_:)),
                    enabled: (isRetry || credit.canRedeem()) && account.isSignedIn && !account.isInbound
                        && !account.isLoginInProgress && !account.needsLoginAction
                        && store.resettingAccount == nil && store.updatingPool == nil
                        && store.connectingAccount == nil && !store.isLoginRunning && store.errorMessage == nil)
                use.representedObject = ResetCreditAction(account: account.name, credit: credit)
                use.toolTip = [credit.description, "Granted \(credit.grantedAt)", "Status: \(credit.status)"]
                    .compactMap { $0 }.joined(separator: "\n")
                resetMenu.addItem(use)
            }
            resets.submenu = resetMenu
            resets.isEnabled = !resetMenu.items.isEmpty
            submenu.addItem(resets)
        }
        if !submenu.items.isEmpty { item.submenu = submenu }
        menu.addItem(item)
    }

    /// Chooses which Claude limit the account rows and desktop widget show.
    private func claudeUsageItem() -> NSMenuItem {
        let item = NSMenuItem(title: "Claude Usage", action: nil, keyEquivalent: "")
        let submenu = NSMenu()
        submenu.autoenablesItems = false
        for window in ClaudeUsageWindow.allCases {
            let choice = actionItem(title: window.title, action: #selector(claudeUsageSelected(_:)))
            choice.state = window == store.claudeUsage ? .on : .off
            choice.representedObject = window.rawValue
            submenu.addItem(choice)
        }
        item.submenu = submenu
        return item
    }

    /// Serves the widget's usage to the iPhone app over Tailscale.
    /// The title names what a click does, so the item needs no checkmark beside its icon.
    private func usageSharingItem() -> NSMenuItem {
        let state = usageShareServer?.state ?? .stopped
        let title = state == .stopped ? "Share Usage with iPhone" : "Stop Sharing Usage with iPhone"
        let item = actionItem(title: title, icon: "iphone", action: #selector(usageSharingSelected(_:)))
        let detail: String?
        switch state {
        case .stopped: detail = nil
        case .starting: detail = "Starting…"
        case let .listening(port): detail = "Sharing on port \(port)"
        case let .failed(error):
            detail = "Port \(usageSharePort) unavailable"
            item.toolTip = error
        }
        if let detail {
            if #available(macOS 14.4, *) {
                item.subtitle = detail
            } else {
                item.title = "\(title) · \(detail)"
            }
        }
        return item
    }

    private var usageSharePort: UInt16 {
        let port = defaults.integer(forKey: UsageShareServer.portDefaultsKey)
        return (1...Int(UInt16.max)).contains(port) ? UInt16(port) : UsageShareServer.defaultPort
    }

    private func startUsageSharing() {
        let server = UsageShareServer(port: usageSharePort) { [weak store] in store?.usageSnapshot }
        server.onStateChange = { [weak self] _ in
            guard let self else { return }
            if isMenuOpen { hasDeferredMenuUpdate = true } else { rebuildMenu() }
        }
        usageShareServer = server
        server.start()
    }

    private func addInformationalItem(_ title: String, icon: String) {
        let item = NSMenuItem(title: title, action: nil, keyEquivalent: "")
        item.image = NSImage(systemSymbolName: icon, accessibilityDescription: nil)
        menu.addItem(item)
    }

    private func actionItem(
        title: String,
        icon: String? = nil,
        action: Selector,
        keyEquivalent: String = "",
        enabled: Bool = true
    ) -> NSMenuItem {
        let item = NSMenuItem(title: title, action: action, keyEquivalent: keyEquivalent)
        item.target = self
        item.isEnabled = enabled
        if let icon {
            item.image = NSImage(systemSymbolName: icon, accessibilityDescription: nil)
        }
        return item
    }

    private func refreshStatus(fetchUsage: Bool = false) {
        usageRefreshPending = usageRefreshPending || fetchUsage
        guard refreshTask == nil else { return }
        let requestUsage = usageRefreshPending
        usageRefreshPending = false
        refreshTask = Task { [weak self] in
            guard let self else { return }
            await store.refresh(fetchUsage: requestUsage)
            refreshTask = nil
            if isMenuOpen {
                hasDeferredMenuUpdate = true
            } else {
                rebuildMenu()
            }
            if usageRefreshPending { refreshStatus() }
        }
    }

    private func refreshAgyUsage(minInterval: TimeInterval) {
        if agyRefreshTask != nil {
            if minInterval == 0 {
                Task { [weak self] in
                    await self?.store.refreshAgyUsage(minInterval: 0)
                }
            }
            return
        }
        agyRefreshTask = Task { [weak self] in
            guard let self else { return }
            let before = store.agyUsage
            await store.refreshAgyUsage(minInterval: minInterval)
            agyRefreshTask = nil
            guard store.agyUsage != before || (minInterval == 0 && store.agyUsage.isVisible) else { return }
            if isMenuOpen {
                hasDeferredMenuUpdate = true
            } else {
                rebuildMenu()
            }
        }
    }

    @objc private func refreshSelected(_ sender: NSMenuItem) {
        refreshStatus(fetchUsage: true)
        refreshAgyUsage(minInterval: 0)
    }

    @objc private func claudeUsageSelected(_ sender: NSMenuItem) {
        guard let raw = sender.representedObject as? String, let window = ClaudeUsageWindow(rawValue: raw) else { return }
        store.setClaudeUsage(window)
        rebuildMenu()
    }

    @objc private func usageSharingSelected(_ sender: NSMenuItem) {
        if let server = usageShareServer {
            server.stop()
            usageShareServer = nil
            defaults.set(false, forKey: UsageShareServer.enabledDefaultsKey)
        } else {
            defaults.set(true, forKey: UsageShareServer.enabledDefaultsKey)
            startUsageSharing()
        }
        rebuildMenu()
    }

    @objc private func quitSelected(_ sender: NSMenuItem) {
        NSApplication.shared.terminate(nil)
    }

    @objc private func accountRoleSelected(_ sender: NSMenuItem) {
        guard let selection = sender.representedObject as? AccountRoleAction else { return }
        Task { [weak self] in
            guard let self else { return }
            await store.setAccountRole(pool: selection.pool, account: selection.account, role: selection.role)
            rebuildMenu()
        }
    }

    static func creditUseConfirmation(account: AccountSnapshot) -> NSAlert {
        let alert = NSAlert()
        alert.messageText = "Use credits for \(account.name)?"
        let balance = account.creditBalance.map { "\($0.summary).\n\n" } ?? ""
        alert.informativeText = "\(balance)When \(account.name) runs out of included usage, Comradex keeps sending it requests and they draw on its credit balance. Accounts with included usage left are still used first.\n\nComradex never buys credits. Automatic reload is a separate setting in your ChatGPT account."
        alert.addButton(withTitle: "Cancel")
        alert.addButton(withTitle: "Use Credits")
        return alert
    }

    @objc private func creditUseSelected(_ sender: NSMenuItem) {
        guard let selection = sender.representedObject as? CreditUseAction,
              store.updatingCredits == nil else { return }
        let enabled = !selection.account.useCredits
        if enabled {
            let alert = Self.creditUseConfirmation(account: selection.account)
            NSApplication.shared.activate(ignoringOtherApps: true)
            guard alert.runModal() == .alertSecondButtonReturn else { return }
        }
        Task { [weak self] in
            guard let self else { return }
            await store.setUseCredits(account: selection.account.name, enabled: enabled)
            rebuildMenu()
        }
    }

    static func resetConfirmation(account: String, credit: ResetCreditSnapshot, isRetry: Bool = false) -> NSAlert {
        let alert = NSAlert()
        alert.messageText = isRetry ? "Retry the reset for \(account)?" : "Use a reset for \(account)?"
        let explanation = isRetry
            ? "This retries the original request for this credit. If it already succeeded, no additional credit will be used. Otherwise, this may consume the selected credit."
            : "This consumes one reset credit for this account and resets its eligible usage limits."
        alert.informativeText = "\(credit.displayTitle)\n\(credit.expiryDescription)\n\n\(explanation)"
        alert.addButton(withTitle: "Cancel")
        alert.addButton(withTitle: isRetry ? "Retry Reset" : "Use Reset")
        return alert
    }

    @objc private func useResetSelected(_ sender: NSMenuItem) {
        guard let selection = sender.representedObject as? ResetCreditAction,
              store.resettingAccount == nil else { return }
        let isRetry = store.pendingResetCredits[selection.account]?[selection.credit.id] != nil
        guard isRetry || selection.credit.canRedeem() else { return }
        let alert = Self.resetConfirmation(account: selection.account, credit: selection.credit, isRetry: isRetry)
        NSApplication.shared.activate(ignoringOtherApps: true)
        guard alert.runModal() == .alertSecondButtonReturn else { return }
        Task { [weak self] in
            guard let self else { return }
            await store.useResetCredit(account: selection.account, creditID: selection.credit.id)
            rebuildMenu()
        }
    }

    @objc private func reloginSelected(_ sender: NSMenuItem) {
        guard let account = sender.representedObject as? String else { return }
        store.beginLogin(account: account)
        rebuildMenu()
        showLoginWindow()
    }

    @objc private func connectExistingLoginSelected(_ sender: NSMenuItem) {
        guard let account = sender.representedObject as? String else { return }
        let alert = NSAlert()
        alert.messageText = "Connect existing Codex login to \(account)?"
        alert.informativeText = "Reuse the local Codex login to show usage and route requests with that account. No tokens are copied and your preferred account stays the same. Comradex will reload, interrupting active requests."
        alert.addButton(withTitle: "Connect Login")
        alert.addButton(withTitle: "Cancel")
        NSApplication.shared.activate(ignoringOtherApps: true)
        guard alert.runModal() == .alertFirstButtonReturn else { return }
        Task { [weak self] in
            guard let self else { return }
            await store.connectExistingLogin(account: account)
            rebuildMenu()
        }
    }

    private func showLoginWindow() {
        if loginWindowController == nil {
            let window = NSWindow(
                contentRect: NSRect(x: 0, y: 0, width: 440, height: 300),
                styleMask: [.titled, .closable],
                backing: .buffered,
                defer: false
            )
            window.title = "Comradex Account Login"
            window.isReleasedWhenClosed = false
            window.contentViewController = NSHostingController(
                rootView: LoginWindowView { [weak window] in window?.close() }
                    .environmentObject(store)
            )
            loginWindowController = NSWindowController(window: window)
        }
        loginWindowController?.window?.center()
        loginWindowController?.showWindow(nil)
        NSApplication.shared.activate(ignoringOtherApps: true)
    }

    private var connectionLabel: String {
        if let error = store.errorMessage, store.snapshot == nil {
            return error.contains("unknown variant") ? "Update required" : "Unavailable"
        }
        if store.errorMessage != nil { return "Reconnecting" }
        if store.snapshot?.daemonRunning == true { return "Running" }
        return store.isRefreshing ? "Connecting" : "Unavailable"
    }

    private var connectionIcon: String {
        connectionLabel == "Running" ? "checkmark.circle.fill" : "exclamationmark.circle.fill"
    }

    private func accountState(_ account: AccountSnapshot) -> String {
        if !account.available {
            switch account.unavailableReason?.lowercased() {
            case "quota":
                let exhausted = account.sharedLimits.filter { $0.remainingPercent == 0 }
                // A short upstream rate limit blocks the account without spending its quota.
                if exhausted.isEmpty {
                    let left = account.summaryLimit(claudeUsage: store.claudeUsage).map(Self.limitSummary)
                        ?? account.usagePercent.flatMap { $0 < 100 ? "\(100 - $0)% left" : nil }
                    if let left {
                        return [left, "rate limited", retryDescription(account.retryAtUnix)]
                            .compactMap { $0 }
                            .joined(separator: " · ")
                    }
                }
                // Name the exhausted limit that returns last, even when the summary limit has quota.
                let now = Int64(Date().timeIntervalSince1970)
                let blocking = exhausted.max { ($0.resetsAtUnix ?? 0) < ($1.resetsAtUnix ?? 0) }
                let reset = blocking?.resetsAtUnix.flatMap { $0 > now ? $0 : nil } ?? account.retryAtUnix
                let left = blocking.map(Self.limitSummary) ?? "0% left"
                return retryDescription(reset).map { "\(left) · \($0)" } ?? left
            case "temporary_failure": return "Temporarily unavailable"
            case "login_in_progress": return "Login in progress"
            case "needs_login": return "Sign-in required"
            case "subscription_blocked": return "Subscription refused · check billing"
            default: return "Unavailable"
            }
        }
        switch account.authState?.lowercased() {
        case "login_in_progress": return "Login in progress"
        case "inbound": return "Requesting client’s login"
        case "signed_in": return "Signed in"
        case "signed_out": return "Sign-in required"
        default: return account.isSignedIn ? "Signed in" : "Sign-in required"
        }
    }

    private func accountDetail(_ account: AccountSnapshot) -> String {
        if account.isLoginInProgress { return "Login in progress" }
        if account.reauthRequired { return "Sign-in needed for renewal" }
        if !account.available
            || account.authState?.lowercased() == "login_in_progress"
            || account.authState?.lowercased() == "signed_out"
        {
            return [accountState(account), loginEndingDescription(account)]
                .compactMap { $0 }.joined(separator: " · ")
        }
        if account.isInbound { return "Requesting client’s login" }
        let usage = usageDescription(account) ?? "Usage pending"
        return [
            usage,
            account.usingCredits ? "using credits" : nil,
            loginEndingDescription(account),
        ].compactMap { $0 }.joined(separator: " · ")
    }

    private func loginEndingDescription(_ account: AccountSnapshot) -> String? {
        account.loginEndingAtUnix.map { ends in
            retryDescription(ends).map { "sign-in ends in \($0)" } ?? "sign-in ending"
        }
    }

    private func usageDescription(_ account: AccountSnapshot) -> String? {
        guard let limit = account.summaryLimit(claudeUsage: store.claudeUsage) else {
            return account.usagePercent.map { "\(max(0, 100 - $0))% left" }
        }
        var detail = Self.limitSummary(limit)
        if let reset = retryDescription(limit.resetsAtUnix) {
            detail += " · \(reset)"
        }
        return detail
    }

    /// A limit's remaining share, named so it is never mistaken for another limit: "5h 82% left".
    static func limitSummary(_ limit: UsageLimitSnapshot) -> String {
        limit.shortLabel.isEmpty ? "\(limit.remainingPercent)% left" : "\(limit.shortLabel) \(limit.remainingPercent)% left"
    }

    /// Lists every limit, account-wide first, so the 5-hour, weekly, and model-scoped limits
    /// each read as their own bucket.
    private func addUsageLimits(_ account: AccountSnapshot, to submenu: NSMenu) {
        let limits = account.limits
        guard !limits.isEmpty, account.isSignedIn, !account.isInbound, !account.needsLoginAction else { return }
        submenu.addItem(.sectionHeader(title: "Usage Limits"))
        for limit in limits {
            let parts = [
                limit.label,
                "\(limit.remainingPercent)% left",
                retryDescription(limit.resetsAtUnix).map { "resets in \($0)" },
            ]
            let item = NSMenuItem(title: parts.compactMap { $0 }.joined(separator: " · "), action: nil, keyEquivalent: "")
            item.isEnabled = false
            if !limit.affectsRouting {
                item.toolTip = "Applies only to \(limit.scope.name ?? limit.label). Other usage on this account is unaffected."
            }
            submenu.addItem(item)
        }
    }

    private func retryDescription(_ retryAtUnix: Int64?) -> String? {
        guard let retryAtUnix else { return nil }
        let now = Int64(Date().timeIntervalSince1970)
        let seconds = retryAtUnix - now
        guard seconds > 0 else { return nil }
        if seconds < 60 { return "\(seconds)s" }
        if seconds < 3_600 { return "\(seconds / 60)m \(seconds % 60)s" }
        if seconds < 86_400 { return "\(seconds / 3_600)h \((seconds % 3_600) / 60)m" }
        return "\(seconds / 86_400)d \((seconds % 86_400) / 3_600)h"
    }
}
