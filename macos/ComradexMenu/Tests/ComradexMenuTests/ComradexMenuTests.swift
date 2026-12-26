import ComradexWidgetCore
import Darwin
import XCTest
@testable import ComradexMenu

final class ComradexMenuTests: XCTestCase {
    func testClaudeBrowserLoginUsesOnlyItsOwnAuthorizationOrigin() throws {
        let good = LoginSnapshot(account: "grace", provider: "claude", state: .running, verificationURI: "https://claude.ai/oauth/authorize?state=synthetic")
        XCTAssertEqual(good.safeVerificationURL.host, "claude.ai")
        XCTAssertEqual(good.safeVerificationURL.path, "/oauth/authorize")
        XCTAssertEqual(good.statusLabel, "Complete sign-in in your browser")
        let current = LoginSnapshot(account: "grace", provider: "claude", state: .running, verificationURI: "https://claude.com/cai/oauth/authorize?state=synthetic")
        XCTAssertEqual(current.safeVerificationURL.absoluteString, "https://claude.com/cai/oauth/authorize?state=synthetic")
        for address in ["https://evil.example/oauth/authorize", "https://claude.ai.evil.example/oauth/authorize", "https://claude.ai@evil.example/oauth/authorize", "http://claude.ai/oauth/authorize", "https://claude.ai/other", "https://claude.com/oauth/authorize", "https://claude.ai/cai/oauth/authorize", "https://claude.com.evil.example/cai/oauth/authorize"] {
            let invalid = LoginSnapshot(account: "grace", provider: "claude", state: .running, verificationURI: address)
            XCTAssertEqual(invalid.safeVerificationURL.absoluteString, "https://claude.ai/login")
        }
    }
    @MainActor
    @available(macOS 14.4, *)
    func testClaudeAccountsNeverOfferCodexLoginActions() throws {
        let managed = try decodeAccount(#"{"name":"grace","kind":"claude_home","signed_in":false,"auth_state":"signed_out","pools":["claude"]}"#)
        let inbound = try decodeAccount(#"{"name":"ada","kind":"claude_inbound","signed_in":true,"auth_state":"inbound","pools":["claude"]}"#)
        XCTAssertTrue(managed.isClaude)
        XCTAssertTrue(inbound.isClaude)
        let store = ComradexStore(client: StubClient())
        store.apply(status: UIStatusSnapshot(accounts: [managed, inbound], pools: [
            PoolSnapshot(name: "claude", members: ["grace", "ada"], preferred: nil, active: nil)
        ]))
        let controller = MenuBarController(store: store)
        controller.rebuildMenu()
        let grace = try XCTUnwrap(controller.renderedMenu.items.first { $0.title.hasPrefix("grace ·") })
        let login = try XCTUnwrap(grace.submenu?.items.first { $0.title == "Sign In…" })
        XCTAssertTrue(login.isEnabled)
        XCTAssertEqual(login.action.map(NSStringFromSelector), "reloginSelected:")
        let ada = try XCTUnwrap(controller.renderedMenu.items.first { $0.title.hasPrefix("ada ·") })
        XCTAssertFalse(ada.submenu?.items.contains { $0.title.contains("Connect existing Codex") } ?? true)
    }

    func testStatusIconIsAValidTemplateImage() {
        XCTAssertTrue(StatusIcon.image.isValid)
        XCTAssertTrue(StatusIcon.image.isTemplate)
        XCTAssertEqual(StatusIcon.image.size, NSSize(width: 19, height: 13))
    }

    @MainActor
    @available(macOS 14.4, *)
    func testNativeMenuRendersAccountsAndActionableCommands() throws {
        let data = Data(#"""
        {
          "ok": true,
          "status": {
            "daemon_running": true,
            "accounts": [
              {"name":"app","kind":"inbound","signed_in":true,"auth_state":"inbound","pools":["default"]},
              {"name":"sq","kind":"codex_home","signed_in":true,"auth_state":"signed_in","pools":["default"],"usage_percent":81,"usage_updated_at_unix":1788800000,"usage_windows":{"primary":{"used_percent":19,"reset_at_unix":4102444800,"limit_window_seconds":18000},"secondary":{"used_percent":81,"reset_at_unix":4103049600,"limit_window_seconds":604800}}},
              {"name":"bad","kind":"codex_home","signed_in":true,"auth_state":"signed_in","pools":["default"],"available":false,"unavailable_reason":"needs_login","usage_windows":{"primary":{"used_percent":10,"reset_at_unix":4102444800,"limit_window_seconds":18000}}}
            ],
            "pools": [{"name":"default","members":["app","sq","bad"],"preferred":"app","active":"app","wired":"sq"}]
          }
        }
        """#.utf8)
        let snapshot = try ControlSocketClient.decode(
            UIStatusSnapshot.self,
            from: data,
            preferredKeys: ["status"]
        )
        let store = ComradexStore(client: StubClient())
        store.apply(status: snapshot)
        let controller = MenuBarController(store: store)

        controller.rebuildMenu()

        let items = controller.renderedMenu.items
        XCTAssertFalse(controller.renderedMenu.autoenablesItems)
        XCTAssertFalse(items.contains { $0.title.contains("default") || $0.title.contains("Active:") })
        let app = try XCTUnwrap(items.first(where: { $0.title == "app · Requesting client’s login" }))
        let connect = try XCTUnwrap(app.submenu?.items.first(where: { $0.title == "Connect existing Codex login…" }))
        XCTAssertEqual(connect.representedObject as? String, "app")
        XCTAssertTrue(connect.isEnabled)
        XCTAssertNotNil(connect.action)
        XCTAssertNil(connect.toolTip)
        XCTAssertEqual(app.submenu?.items.filter { $0.title == "Connect existing Codex login…" }.count, 1)
        XCTAssertEqual(app.state, .off)
        XCTAssertNil(app.image)
        XCTAssertNil(app.subtitle)
        XCTAssertNil(app.toolTip)
        let sq = try XCTUnwrap(items.first(where: { $0.title.hasPrefix("sq · 5h 81% left · ") }))
        XCTAssertFalse(sq.title.contains("resets in"))
        XCTAssertFalse(sq.title.contains("19%"))
        XCTAssertNotNil(sq.submenu)
        XCTAssertEqual(sq.state, .off)
        XCTAssertNil(sq.image)
        XCTAssertNil(sq.toolTip)
        XCTAssertNil(sq.subtitle)
        XCTAssertTrue(sq.submenu?.items.contains { $0.title == "Last used for an upstream request" } == true)
        let bad = try XCTUnwrap(items.first(where: { $0.title == "bad · Sign-in required" }))
        XCTAssertNil(bad.subtitle)
        XCTAssertNil(bad.image)
        XCTAssertEqual(bad.submenu?.items.last?.action.map(NSStringFromSelector), "reloginSelected:")
        XCTAssertEqual(bad.submenu?.items.last?.representedObject as? String, "bad")
        XCTAssertFalse(items.contains { $0.title.hasPrefix("Re-login ") })
        XCTAssertEqual(snapshot.accounts.first(where: { $0.name == "sq" })?.usageUpdatedAtUnix, 1788800000)
        XCTAssertEqual(snapshot.accounts.first(where: { $0.name == "sq" })?.usageWindows["secondary"]?.resetAtUnix, 4103049600)
        XCTAssertEqual(items.first(where: { $0.title == "Refresh" })?.keyEquivalent, "r")
        XCTAssertNotNil(items.first(where: { $0.title == "Refresh" })?.action)
        XCTAssertEqual(items.first(where: { $0.title == "Quit Comradex" })?.keyEquivalent, "q")
        XCTAssertNotNil(items.first(where: { $0.title == "Quit Comradex" })?.action)
    }

    @MainActor
    func testSignInThatIsAboutToEndCanBeRenewedFromTheMenu() throws {
        let ends = Int64(Date().timeIntervalSince1970) + 3 * 86_400 + 1_800
        let store = ComradexStore(client: StubClient())
        let controller = MenuBarController(store: store)
        let pool = PoolSnapshot(name: "claude", members: ["ada", "grace"], preferred: nil, active: nil)
        let base = #""kind":"claude_home","signed_in":true,"auth_state":"signed_in","usage_percent":40"#

        store.apply(status: UIStatusSnapshot(accounts: [
            try decodeAccount(#"{"name":"ada",\#(base)}"#),
            try decodeAccount(#"{"name":"grace",\#(base),"login_ending_at_unix":\#(ends)}"#),
        ], pools: [pool]))
        controller.rebuildMenu()

        let items = controller.renderedMenu.items
        let ada = try XCTUnwrap(items.first { $0.title == "ada · 60% left" })
        XCTAssertFalse(ada.submenu?.items.contains { $0.title == "Sign In…" } == true)
        let grace = try XCTUnwrap(items.first { $0.title == "grace · 60% left · sign-in ends in 3d 0h" })
        XCTAssertTrue(grace.submenu?.items.contains { $0.title == "Sign In…" && $0.isEnabled } == true)
        XCTAssertEqual(controller.attentionSummary, "Sign in again: grace")

        // A usage limit does not hide that the sign-in is about to end.
        store.apply(status: UIStatusSnapshot(accounts: [
            try decodeAccount(#"{"name":"grace",\#(base),"available":false,"unavailable_reason":"quota","login_ending_at_unix":\#(ends)}"#),
        ], pools: [pool]))
        controller.rebuildMenu()
        XCTAssertTrue(controller.renderedMenu.items.contains { $0.title == "grace · 60% left · rate limited · sign-in ends in 3d 0h" })

        // Signing in again does not fix an unpaid plan, so the menu does not suggest it.
        store.apply(status: UIStatusSnapshot(accounts: [
            try decodeAccount(#"{"name":"ada",\#(base),"available":false,"unavailable_reason":"subscription_blocked"}"#),
            try decodeAccount(#"{"name":"grace",\#(base),"login_ending_at_unix":\#(ends)}"#),
        ], pools: [pool]))
        controller.rebuildMenu()
        XCTAssertEqual(controller.attentionSummary, "Sign in again: grace\nCheck billing: ada")
        let refused = try XCTUnwrap(controller.renderedMenu.items.first { $0.title == "ada · Subscription refused · check billing" })
        XCTAssertFalse(refused.submenu?.items.contains { $0.title == "Sign In…" } == true)

        store.apply(status: UIStatusSnapshot(accounts: [try decodeAccount(#"{"name":"ada",\#(base)}"#)], pools: [pool]))
        XCTAssertNil(controller.attentionSummary)
    }

    @MainActor
    @available(macOS 14.4, *)
    func testAccountRowsStayCompactAcrossUsageAndAvailabilityStates() throws {
        let cases: [(String, String)] = [
            (#""usage_windows":{"primary":{"used_percent":0,"reset_at_unix":0,"limit_window_seconds":0},"secondary":{"used_percent":31,"limit_window_seconds":604800}}"#, "7d 69% left"),
            (#""usage_windows":{"primary":{"used_percent":32,"limit_window_seconds":604800},"secondary":{"used_percent":0,"limit_window_seconds":0}}"#, "7d 68% left"),
            (#""usage_windows":{"primary":{"used_percent":32},"secondary":{"used_percent":10,"limit_window_seconds":604800}}"#, "68% left"),
            (#""usage_percent":31"#, "69% left"),
            (#""usage_windows":{}"#, "Usage pending"),
            (#""available":false,"unavailable_reason":"quota""#, "0% left"),
            (#""available":false,"unavailable_reason":"quota","usage_percent":43"#, "57% left · rate limited"),
            (#""available":false,"unavailable_reason":"quota","usage_windows":{"primary":{"used_percent":43,"limit_window_seconds":18000},"secondary":{"used_percent":70,"limit_window_seconds":604800}}"#, "5h 57% left · rate limited"),
            (#""available":false,"unavailable_reason":"quota","usage_percent":100"#, "0% left"),
            (#""available":false,"unavailable_reason":"temporary_failure""#, "Temporarily unavailable"),
            (#""auth_state":"login_in_progress""#, "Login in progress"),
            (#""auth_state":"signed_out","signed_in":false"#, "Sign-in required"),
            (#""reauth_required":true"#, "Sign-in needed for renewal"),
            (#""available":false,"unavailable_reason":"unknown""#, "Unavailable"),
        ]
        for (fields, detail) in cases {
            let account = try decodeAccount("{\"name\":\"work\",\"kind\":\"codex_home\",\(fields)}")
            let store = ComradexStore(client: StubClient())
            store.apply(status: UIStatusSnapshot(accounts: [account], pools: [
                PoolSnapshot(name: "default", members: ["work"], preferred: "work", active: "work")
            ]))
            let controller = MenuBarController(store: store)
            controller.rebuildMenu()
            let item = try XCTUnwrap(controller.renderedMenu.items.first { $0.title == "work · \(detail)" })
            XCTAssertNil(item.subtitle)
            XCTAssertEqual(item.state, .off)
            XCTAssertNil(item.toolTip)
        }
    }

    @MainActor
    func testMainQuotaShowsItsOwnCompactResetCountdown() throws {
        let reset = Int64(Date().timeIntervalSince1970) + 6 * 86_400 + 4 * 3_600 + 120
        let account = try decodeAccount("""
        {"name":"sq","usage_windows":{
          "primary":{"used_percent":32,"limit_window_seconds":604800,"reset_at_unix":\(reset)},
          "secondary":{"used_percent":0,"limit_window_seconds":0,"reset_at_unix":0}
        }}
        """)
        let store = ComradexStore(client: StubClient())
        store.apply(status: UIStatusSnapshot(accounts: [account]))
        let controller = MenuBarController(store: store)
        controller.rebuildMenu()
        XCTAssertTrue(controller.renderedMenu.items.contains {
            $0.title == "sq · 7d 68% left · 6d 4h"
        })
    }

    @MainActor
    func testClaudeUsageChoiceSwitchesRowsAndPersists() throws {
        let suite = "ComradexMenuTests.\(UUID().uuidString)"
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suite))
        defer { defaults.removePersistentDomain(forName: suite) }
        let now = Int64(Date().timeIntervalSince1970)
        let claude = try decodeAccount("""
        {"name":"claude","kind":"claude_home","signed_in":true,"auth_state":"signed_in","pools":["claude"],"usage_windows":{
          "5h":{"used_percent":11,"reset_at_unix":\(now + 7_500),"limit_window_seconds":18000},
          "7d":{"used_percent":40,"reset_at_unix":\(now + 5 * 86_400 + 7_500),"limit_window_seconds":604800}
        }}
        """)
        let store = ComradexStore(client: StubClient(), defaults: defaults)
        store.apply(status: UIStatusSnapshot(accounts: [claude]))
        let controller = MenuBarController(store: store)
        controller.rebuildMenu()

        XCTAssertTrue(controller.renderedMenu.items.contains { $0.title.hasPrefix("claude · 5h 89% left · 2h") })
        let usage = try XCTUnwrap(controller.renderedMenu.items.first { $0.title == "Claude Usage" })
        let choices = try XCTUnwrap(usage.submenu).items
        XCTAssertEqual(choices.map(\.title), ["5-Hour Limit", "Weekly Limit"])
        XCTAssertEqual(choices.map(\.state), [.on, .off])
        XCTAssertTrue(choices.allSatisfy { $0.toolTip == nil })

        let weekly = choices[1]
        try XCTUnwrap(weekly.target as? NSObject).perform(try XCTUnwrap(weekly.action), with: weekly)

        XCTAssertTrue(controller.renderedMenu.items.contains { $0.title.hasPrefix("claude · 7d 60% left · 5d 2h") })
        let updated = try XCTUnwrap(controller.renderedMenu.items.first { $0.title == "Claude Usage" }?.submenu)
        XCTAssertEqual(updated.items.map(\.state), [.off, .on])
        XCTAssertEqual(ComradexStore(client: StubClient(), defaults: defaults).claudeUsage, .weekly)

        // The choice only appears when there is a Claude account to apply it to.
        let codex = try decodeAccount(#"{"name":"sq","kind":"codex_home","signed_in":true,"auth_state":"signed_in"}"#)
        store.apply(status: UIStatusSnapshot(accounts: [codex]))
        controller.rebuildMenu()
        XCTAssertFalse(controller.renderedMenu.items.contains { $0.title == "Claude Usage" })
    }

    @MainActor
    func testClaudeAccountsWithoutAFiveHourLimitHideTheUsageChoice() throws {
        let now = Int64(Date().timeIntervalSince1970)
        let ultra = try decodeAccount("""
        {"name":"ultra","kind":"claude_home","signed_in":true,"auth_state":"signed_in","pools":["claude"],"usage_windows":{
          "5h":{"used_percent":0,"limit_window_seconds":0},
          "7d":{"used_percent":33,"reset_at_unix":\(now + 2 * 86_400 + 7_500),"limit_window_seconds":604800}
        }}
        """)
        let max = try decodeAccount("""
        {"name":"max","kind":"claude_home","signed_in":true,"auth_state":"signed_in","pools":["claude"],"usage_windows":{
          "5h":{"used_percent":11,"reset_at_unix":\(now + 7_500),"limit_window_seconds":18000},
          "7d":{"used_percent":40,"reset_at_unix":\(now + 5 * 86_400 + 7_500),"limit_window_seconds":604800}
        }}
        """)
        let store = ComradexStore(client: StubClient())
        XCTAssertEqual(store.claudeUsage, .fiveHour)
        store.apply(status: UIStatusSnapshot(accounts: [ultra]))
        let controller = MenuBarController(store: store)
        controller.rebuildMenu()

        XCTAssertFalse(controller.renderedMenu.items.contains { $0.title == "Claude Usage" })
        XCTAssertTrue(controller.renderedMenu.items.contains { $0.title.hasPrefix("ultra · 7d 67% left · 2d 2h") })
        let widget = UsageAccount(account: ultra, claudeUsage: store.claudeUsage)
        XCTAssertEqual(widget.windows.map(\.duration), [604_800])
        XCTAssertEqual(widget.summaryWindowIndex, 0)

        // One account with a 5-hour limit still makes the choice meaningful.
        store.apply(status: UIStatusSnapshot(accounts: [ultra, max]))
        controller.rebuildMenu()
        XCTAssertTrue(controller.renderedMenu.items.contains { $0.title == "Claude Usage" })
    }

    @MainActor
    func testEveryClaudeLimitIsItsOwnLabeledBucket() throws {
        let now = Int64(Date().timeIntervalSince1970)
        let claude = try decodeAccount("""
        {"name":"claude","kind":"claude_home","signed_in":true,"auth_state":"signed_in","pools":["claude"],"usage_windows":{
          "5h":{"used_percent":18,"reset_at_unix":\(now + 7_500),"limit_window_seconds":18000},
          "7d":{"used_percent":40,"reset_at_unix":\(now + 5 * 86_400 + 7_500),"limit_window_seconds":604800}
        },"usage_limits":[
          {"id":"5h","label":"5-hour","short_label":"5h","scope":{"kind":"account"},"window_seconds":18000,
           "used_percent":18,"resets_at_unix":\(now + 7_500),"affects_routing":true},
          {"id":"7d","label":"Weekly","short_label":"7d","scope":{"kind":"account"},"window_seconds":604800,
           "used_percent":40,"resets_at_unix":\(now + 5 * 86_400 + 7_500),"affects_routing":true},
          {"id":"7d:model:fable","label":"Fable weekly","short_label":"Fable","scope":{"kind":"model","name":"Fable"},
           "window_seconds":604800,"used_percent":100,"affects_routing":false}
        ]}
        """)
        let store = ComradexStore(client: StubClient())
        store.apply(status: UIStatusSnapshot(accounts: [claude], pools: [
            PoolSnapshot(name: "claude", members: ["claude"], preferred: nil, active: nil)
        ]))
        let controller = MenuBarController(store: store)
        controller.rebuildMenu()

        // An exhausted Fable limit neither shows as the account's usage nor blocks the row.
        let row = try XCTUnwrap(controller.renderedMenu.items.first { $0.title.hasPrefix("claude · 5h 82% left · 2h") })
        let submenu = try XCTUnwrap(row.submenu).items
        XCTAssertEqual(submenu.first?.title, "Usage Limits")
        let limits = Array(submenu.dropFirst().prefix { !$0.isSeparatorItem })
        XCTAssertEqual(limits.count, 3)
        XCTAssertTrue(limits[0].title.hasPrefix("5-hour · 82% left · resets in 2h"))
        XCTAssertTrue(limits[1].title.hasPrefix("Weekly · 60% left · resets in 5d"))
        XCTAssertEqual(limits[2].title, "Fable weekly · 0% left")
        XCTAssertNotNil(limits[2].toolTip)
        XCTAssertTrue(limits.allSatisfy { !$0.isEnabled })
        XCTAssertTrue(submenu.contains { $0.title == "Routing in Claude" })

        let widget = UsageAccount(account: claude)
        XCTAssertEqual(widget.windows.map(\.shortTitle), ["5h", "7d"])
        XCTAssertEqual(widget.scopedWindows.map(\.title), ["Fable weekly"])
        XCTAssertEqual(widget.remainingPercent, 82)
    }

    @MainActor
    func testUsageSharingNamesItsActionInsteadOfShowingACheckmark() throws {
        let suite = "ComradexMenuTests.\(UUID().uuidString)"
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suite))
        defer { defaults.removePersistentDomain(forName: suite) }
        defaults.set(Int.random(in: 49_152...65_000), forKey: UsageShareServer.portDefaultsKey)
        let controller = MenuBarController(store: ComradexStore(client: StubClient()), defaults: defaults)
        controller.rebuildMenu()

        let share = try XCTUnwrap(controller.renderedMenu.items.first { $0.title.hasPrefix("Share Usage with iPhone") })
        XCTAssertEqual(share.state, .off)
        try XCTUnwrap(share.target as? NSObject).perform(try XCTUnwrap(share.action), with: share)
        XCTAssertTrue(defaults.bool(forKey: UsageShareServer.enabledDefaultsKey))

        let stop = try XCTUnwrap(controller.renderedMenu.items.first { $0.title.hasPrefix("Stop Sharing Usage with iPhone") })
        XCTAssertEqual(stop.state, .off)
        try XCTUnwrap(stop.target as? NSObject).perform(try XCTUnwrap(stop.action), with: stop)
        XCTAssertFalse(defaults.bool(forKey: UsageShareServer.enabledDefaultsKey))
        XCTAssertTrue(controller.renderedMenu.items.contains { $0.title.hasPrefix("Share Usage with iPhone") })
    }

    @MainActor
    func testExhaustedQuotaKeepsPercentageAndResetCountdown() throws {
        let reset = Int64(Date().timeIntervalSince1970) + 5 * 86_400 + 12 * 3_600 + 120
        // The row names the exhausted limit, even when the summary limit still has quota.
        let cases = [
            ("\"usage_windows\":{\"primary\":{\"used_percent\":100,\"reset_at_unix\":\(reset),\"limit_window_seconds\":604800}}", "7d 0% left"),
            ("\"usage_windows\":{\"primary\":{\"used_percent\":30,\"limit_window_seconds\":18000},\"secondary\":{\"used_percent\":100,\"reset_at_unix\":\(reset),\"limit_window_seconds\":604800}}", "7d 0% left"),
            ("\"retry_at_unix\":\(reset)", "0% left"),
            ("\"usage_windows\":{\"primary\":{\"used_percent\":100,\"reset_at_unix\":1}},\"retry_at_unix\":\(reset)", "0% left"),
        ]
        for (fields, left) in cases {
            let account = try decodeAccount("{\"name\":\"pm\",\"available\":false,\"unavailable_reason\":\"quota\",\(fields)}")
            let store = ComradexStore(client: StubClient())
            store.apply(status: UIStatusSnapshot(accounts: [account]))
            let controller = MenuBarController(store: store)
            controller.rebuildMenu()
            let item = try XCTUnwrap(controller.renderedMenu.items.first { $0.title == "pm · \(left) · 5d 12h" })
            XCTAssertNil(item.toolTip)
        }
    }

    @MainActor
    func testNativeMenuExplainsPoolWithNoAccounts() {
        let store = ComradexStore(client: StubClient())
        store.apply(status: UIStatusSnapshot(
            daemonRunning: true,
            pools: [PoolSnapshot(name: "default", members: [], preferred: nil, active: nil)]
        ))
        let controller = MenuBarController(store: store)

        controller.rebuildMenu()

        XCTAssertTrue(controller.renderedMenu.items.contains { $0.title == "No accounts configured" })
    }

    func testStatusDecodesFromEnvelopeAndIgnoresExtraTrafficFields() throws {
        let data = Data(#"""
        {
          "ok": true,
          "status": {
            "daemon_running": true,
            "codex_routed": false,
            "accounts": [{"name":"work","kind":"codex","signed_in":true,"pools":["default"]}],
            "pools": [{"name":"default","members":["work"],"preferred":null,"active":"work"}],
            "requests": 42
          }
        }
        """#.utf8)
        let value = try ControlSocketClient.decode(
            UIStatusSnapshot.self,
            from: data,
            preferredKeys: ["status", "ui_status", "payload", "result"]
        )
        XCTAssertEqual(value.daemonRunning, true)
        XCTAssertEqual(value.accounts.first?.name, "work")
        XCTAssertEqual(value.pools.first?.active, "work")
    }

    func testLoginActionOnlyAppearsForSignedOutManagedAccounts() throws {
        let signedIn = try decodeAccount(#"{"name":"healthy","kind":"codex_home","signed_in":true,"auth_state":"signed_in"}"#)
        let signedOut = try decodeAccount(#"{"name":"broken","kind":"codex_home","signed_in":false,"auth_state":"signed_out"}"#)
        let inbound = try decodeAccount(#"{"name":"app","kind":"inbound","signed_in":true,"auth_state":"inbound"}"#)
        let inProgress = try decodeAccount(#"{"name":"pending","kind":"codex_home","signed_in":false,"auth_state":"login_in_progress"}"#)
        let unknown = try decodeAccount(#"{"name":"legacy","kind":"codex_home","signed_in":false}"#)

        XCTAssertFalse(signedIn.needsLoginAction)
        XCTAssertTrue(signedOut.needsLoginAction)
        XCTAssertFalse(inbound.needsLoginAction)
        XCTAssertFalse(inProgress.needsLoginAction)
        XCTAssertFalse(unknown.needsLoginAction)
    }

    @MainActor
    func testAccountRowHandlesRenewalAndSignedOutWithoutChangingPreference() throws {
        let cases = [
            #""reauth_required":true,"signed_in":true,"auth_state":"signed_in""#,
            #""auth_state":"signed_out","signed_in":false"#,
            #""auth_state":"signed_in","available":false,"unavailable_reason":"needs_login""#,
        ]
        for fields in cases {
            let account = try decodeAccount("{\"name\":\"sq\",\"kind\":\"codex_home\",\(fields)}")
            let pm = try decodeAccount(#"{"name":"pm","kind":"codex_home","auth_state":"signed_in"}"#)
            let store = ComradexStore(client: StubClient())
            store.apply(status: UIStatusSnapshot(accounts: [account, pm], pools: [
                PoolSnapshot(name: "default", members: ["sq", "pm"], preferred: "pm", active: "pm")
            ]))
            let controller = MenuBarController(store: store)
            controller.rebuildMenu()
            let rows = controller.renderedMenu.items
            let sq = try XCTUnwrap(rows.first { $0.title.hasPrefix("sq · ") })
            XCTAssertEqual(sq.submenu?.items.last?.action.map(NSStringFromSelector), "reloginSelected:")
            XCTAssertEqual(sq.submenu?.items.last?.representedObject as? String, "sq")
            XCTAssertTrue(sq.isEnabled)
            XCTAssertEqual(sq.state, .off)
            XCTAssertNil(sq.submenu?.items.last?.toolTip)
            XCTAssertFalse(rows.contains { $0.title.hasPrefix("Re-login ") })
            let preferred = try XCTUnwrap(rows.first { $0.title.hasPrefix("pm · ") })
            let preferredChoice = try XCTUnwrap(preferred.submenu?.items.first { $0.title == "Preferred — use first" })
            XCTAssertEqual(preferredChoice.action.map(NSStringFromSelector), "accountRoleSelected:")
            XCTAssertEqual(preferredChoice.state, .on)
            XCTAssertEqual(preferred.state, .off)
        }
    }

    @MainActor
    func testRunningLoginRowReopensSameSessionAndDisablesOtherLoginRows() throws {
        let accounts = try ["sq", "pm"].map { name in
            try decodeAccount("{\"name\":\"\(name)\",\"kind\":\"codex_home\",\"auth_state\":\"signed_out\"}")
        }
        let store = ComradexStore(client: StubClient())
        store.apply(status: UIStatusSnapshot(accounts: accounts))
        store.apply(login: LoginSnapshot(account: "sq", sessionID: "session", state: .running))
        let controller = MenuBarController(store: store)
        controller.rebuildMenu()
        let sq = try XCTUnwrap(controller.renderedMenu.items.first { $0.title == "sq · Login in progress…" })
        XCTAssertTrue(sq.isEnabled)
        XCTAssertEqual(sq.submenu?.items.last?.action.map(NSStringFromSelector), "reloginSelected:")
        let pm = try XCTUnwrap(controller.renderedMenu.items.first { $0.title.hasPrefix("pm · ") })
        XCTAssertEqual(pm.submenu?.items.last?.isEnabled, false)
    }

    @MainActor
    func testLoginInAnotherClientCannotChangePreferenceOrStartDuplicateLogin() throws {
        let account = try decodeAccount(#"{"name":"sq","kind":"codex_home","reauth_required":true,"auth_state":"login_in_progress"}"#)
        let store = ComradexStore(client: StubClient())
        store.apply(status: UIStatusSnapshot(accounts: [account], pools: [
            PoolSnapshot(name: "default", members: ["sq"], preferred: nil, active: nil)
        ]))
        let controller = MenuBarController(store: store)
        controller.rebuildMenu()
        let sq = try XCTUnwrap(controller.renderedMenu.items.first { $0.title == "sq · Login in progress" })
        XCTAssertEqual(sq.submenu?.items.last?.isEnabled, false)
        XCTAssertEqual(sq.state, .off)
        XCTAssertFalse(controller.renderedMenu.items.contains { $0.title.hasPrefix("Re-login ") })
    }

    func testDeviceLoginLabelOnlyRequestsAuthorizationOnceCodeExists() {
        XCTAssertEqual(LoginSnapshot(account: "sq", state: .running).statusLabel, "Requesting a device code")
        XCTAssertEqual(LoginSnapshot(account: "sq", state: .running, userCode: "").statusLabel, "Requesting a device code")
        XCTAssertEqual(LoginSnapshot(account: "sq", state: .running, userCode: "ABCD-EFGH").statusLabel, "Waiting for device authorization")
    }

    @MainActor
    func testLoginUpdatesKeepCodeOnlyWithinSameAccountAndSession() {
        let store = ComradexStore(client: StubClient())
        store.apply(login: LoginSnapshot(account: "sq", sessionID: "one", state: .running, userCode: "ABCD-EFGH"))
        store.apply(login: LoginSnapshot(account: "", sessionID: "one", state: .running))
        XCTAssertEqual(store.login?.userCode, "ABCD-EFGH")
        store.apply(login: LoginSnapshot(account: "sq", sessionID: "two", state: .running))
        XCTAssertNil(store.login?.userCode)
        store.apply(login: LoginSnapshot(account: "sq", sessionID: "two", state: .failed, userCode: "WXYZ-ABCD"))
        store.beginLogin(account: "pm")
        XCTAssertEqual(store.login?.account, "pm")
        XCTAssertNil(store.login?.sessionID)
        XCTAssertNil(store.login?.userCode)
    }

    func testLoginDecodesOnlyAllowlistedDeviceFlowFields() throws {
        let data = Data(#"{"ok":true,"account":"work","session_id":"random","state":"running","verification_uri":"https://auth.openai.com/codex/device","user_code":"ABCD-EFGH","output":"must not be decoded"}"#.utf8)
        let value = try ControlSocketClient.decode(
            LoginSnapshot.self,
            from: data,
            preferredKeys: ["login", "login_status", "payload", "result"]
        )
        XCTAssertEqual(value.state, .running)
        XCTAssertEqual(value.sessionID, "random")
        XCTAssertEqual(value.userCode, "ABCD-EFGH")
        XCTAssertEqual(value.safeVerificationURL.host, "auth.openai.com")
    }

    func testSetPreferredEncodesAccountAndAutomaticAsExplicitNull() throws {
        let preferred = try XCTUnwrap(try JSONSerialization.jsonObject(
            with: UIControlCommand.setPreferred(pool: "default", account: "work").encoded()
        ) as? [String: Any])
        XCTAssertEqual(preferred["command"] as? String, "ui_set_preferred")
        XCTAssertEqual(preferred["pool"] as? String, "default")
        XCTAssertEqual(preferred["account"] as? String, "work")

        let automatic = try XCTUnwrap(try JSONSerialization.jsonObject(
            with: UIControlCommand.setPreferred(pool: "default", account: nil).encoded()
        ) as? [String: Any])
        XCTAssertTrue(automatic["account"] is NSNull)
    }

    func testConnectCommandIncludesOnlyAccount() throws {
        let object = try XCTUnwrap(try JSONSerialization.jsonObject(
            with: UIControlCommand.connectExistingLogin(account: "app").encoded()
        ) as? [String: String])
        XCTAssertEqual(object, ["command": "ui_connect_existing_login", "account": "app"])
    }

    @MainActor
    func testConnectFailureRemainsVisibleWithoutClearingStatus() async {
        let store = ComradexStore(client: FailingClient())
        let original = UIStatusSnapshot(daemonRunning: true)
        store.apply(status: original)
        await store.connectExistingLogin(account: "app")
        XCTAssertNotNil(store.actionErrorMessage)
        XCTAssertNil(store.connectingAccount)
        XCTAssertEqual(store.snapshot, original)
        XCTAssertNil(store.errorMessage)
    }

    @MainActor
    func testConnectWaitsForManagedAccountAfterReload() async throws {
        let client = ConnectingClient()
        let store = ComradexStore(client: client)
        await store.connectExistingLogin(account: "app")
        XCTAssertNil(store.actionErrorMessage)
        XCTAssertNil(store.connectingAccount)
        XCTAssertEqual(store.snapshot?.accounts.first?.kind, "codex_home")
        let calls = await client.calls
        XCTAssertEqual(calls, 3)
    }

    func testSocketOverrideAndDefaultPath() {
        XCTAssertEqual(ControlSocketClient(environment: ["COMRADEX_CONTROL_SOCKET": "/tmp/comradex-test.sock"]).socketPath, "/tmp/comradex-test.sock")
        XCTAssertTrue(ControlSocketClient(environment: [:]).socketPath.hasSuffix("/.config/comradex/state/control.sock"))
    }

    @MainActor
    func testStoreAppliesStatusAndLoginState() {
        let store = ComradexStore(client: StubClient())
        let status = UIStatusSnapshot(daemonRunning: true)
        store.apply(status: status)
        XCTAssertEqual(store.snapshot, status)

        store.apply(login: LoginSnapshot(account: "work", sessionID: "session", state: .running, userCode: "CODE"))
        XCTAssertEqual(store.login?.sessionID, "session")
        XCTAssertEqual(store.login?.userCode, "CODE")
    }

    @MainActor
    func testRefreshMenuActionRequestsUsageFetch() async throws {
        let requested = expectation(description: "usage fetch requested")
        let store = ComradexStore(client: StubClient(onRefreshUsage: { requested.fulfill() }))
        let controller = MenuBarController(store: store)
        controller.rebuildMenu()
        let refresh = try XCTUnwrap(controller.renderedMenu.items.first { $0.title == "Refresh" })
        let target = try XCTUnwrap(refresh.target as? NSObject)
        target.perform(try XCTUnwrap(refresh.action), with: refresh)
        await fulfillment(of: [requested], timeout: 2)
    }

    @MainActor
    func testRefreshFailurePreservesLastGoodStatus() async {
        let store = ComradexStore(client: FailingClient())
        let status = UIStatusSnapshot(daemonRunning: true)
        store.apply(status: status)

        await store.refresh()

        XCTAssertEqual(store.snapshot, status)
        XCTAssertNotNil(store.errorMessage)
    }

    @MainActor
    func testPollingRecoversWithoutMenuInteractionAndStops() async throws {
        let recovered = expectation(description: "automatic retry succeeded")
        recovered.assertForOverFulfill = false
        let client = RecoveringClient(failures: 2, onSuccess: { recovered.fulfill() })
        let store = ComradexStore(client: client)
        let controller = MenuBarController(store: store)
        let cached = UIStatusSnapshot(daemonRunning: false)
        store.apply(status: cached)
        await store.refresh()
        XCTAssertNotNil(store.errorMessage)
        XCTAssertEqual(store.snapshot, cached)
        controller.rebuildMenu()
        XCTAssertTrue(controller.renderedMenu.items.first?.toolTip?.contains("unavailable") == true)
        if #available(macOS 14.4, *) {
            XCTAssertEqual(controller.renderedMenu.items.first?.subtitle, "Reconnecting")
        }
        XCTAssertFalse(controller.renderedMenu.items.contains { $0.title == "Status may be out of date" })

        controller.startPolling(intervalNanoseconds: 10_000_000)
        controller.startPolling(intervalNanoseconds: 10_000_000)
        await fulfillment(of: [recovered], timeout: 2)
        // Allow the response to reach the main actor before inspecting rendered state.
        for _ in 0..<100 where store.errorMessage != nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertNil(store.errorMessage)
        XCTAssertEqual(store.snapshot?.daemonRunning, true)
        XCTAssertNotNil(store.lastSuccessfulRefresh)
        if #available(macOS 14.4, *) {
            XCTAssertEqual(controller.renderedMenu.items.first?.subtitle, "Running")
        }
        controller.stopPolling()
        let calls = await client.calls
        try await Task.sleep(nanoseconds: 40_000_000)
        let afterStop = await client.calls
        XCTAssertEqual(afterStop, calls)
    }

    @MainActor
    func testOpeningMenuRefreshesAndDefersStructuralUpdateUntilClose() async throws {
        let refreshed = expectation(description: "opening menu fetched status")
        refreshed.assertForOverFulfill = false
        let client = RecoveringClient(failures: 0, onSuccess: { refreshed.fulfill() })
        let store = ComradexStore(client: client)
        let controller = MenuBarController(store: store)
        controller.menuWillOpen(controller.renderedMenu)
        await fulfillment(of: [refreshed], timeout: 2)
        for _ in 0..<100 where store.snapshot == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertEqual(store.snapshot?.daemonRunning, true)
        XCTAssertTrue(controller.renderedMenu.items.contains { $0.title == "Connecting…" })
        controller.menuDidClose(controller.renderedMenu)
        if #available(macOS 14.4, *) {
            XCTAssertEqual(controller.renderedMenu.items.first?.subtitle, "Running")
        }
        controller.stopPolling()
    }

    @MainActor
    func testAccountActionFailureDoesNotMarkConnectionStaleOrDisappearOnPoll() async {
        let store = ComradexStore(client: RecoveringClient(failures: 0))
        await store.refresh()
        await store.setPreferred(pool: "default", account: "missing")
        XCTAssertNil(store.errorMessage)
        XCTAssertNotNil(store.actionErrorMessage)
        await store.refresh()
        XCTAssertNil(store.errorMessage)
        XCTAssertNotNil(store.actionErrorMessage)
        let controller = MenuBarController(store: store)
        controller.rebuildMenu()
        XCTAssertTrue(controller.renderedMenu.items.contains { $0.title == "Account change failed" })
        await store.setPreferred(pool: "default", account: "work")
        XCTAssertNil(store.actionErrorMessage)
    }

    @MainActor
    func testConcurrentRefreshesShareOneInFlightRequest() async {
        let entered = expectation(description: "status request entered")
        let client = SuspendedClient(onStatus: { entered.fulfill() })
        let store = ComradexStore(client: client)
        let first = Task { await store.refresh() }
        await fulfillment(of: [entered], timeout: 2)
        await store.refresh()
        let count = await client.calls
        XCTAssertEqual(count, 1)
        await client.complete()
        await first.value
        XCTAssertFalse(store.isRefreshing)
        XCTAssertEqual(store.snapshot?.daemonRunning, true)
    }

    @MainActor
    func testPollStartedBeforeSelectionCannotRestoreOldPreferenceOrError() async throws {
        for staleFailure in [false, true] {
            let entered = expectation(description: "old poll entered")
            let client = PreferenceRaceClient(staleFailure: staleFailure, onStatus: { entered.fulfill() })
            let store = ComradexStore(client: client)
            let poll = Task { await store.refresh() }
            await fulfillment(of: [entered], timeout: 2)
            await store.setAccountRole(pool: "default", account: "pm", role: .preferred)
            XCTAssertEqual(store.snapshot?.pools.first?.preferred, "pm")
            await client.completeOldPoll()
            await poll.value
            XCTAssertEqual(store.snapshot?.pools.first?.preferred, "pm")
            XCTAssertNil(store.errorMessage)
            XCTAssertNil(store.actionErrorMessage)
            XCTAssertFalse(store.isRefreshing)
        }
    }

    @MainActor
    func testSuccessfulSelectionWithFailedStatusReadReportsConnectionFailure() async {
        let store = ComradexStore(client: SelectionWithoutStatusClient())
        await store.setPreferred(pool: "default", account: "pm")
        XCTAssertNil(store.actionErrorMessage)
        XCTAssertNotNil(store.errorMessage)
        XCTAssertNil(store.updatingPool)
    }

    @MainActor
    func testRunningLoginCannotBeReplacedByAnotherAccount() {
        let store = ComradexStore(client: StubClient())
        store.apply(login: LoginSnapshot(account: "work", sessionID: "session", state: .running))

        store.beginLogin(account: "personal")

        XCTAssertEqual(store.login?.account, "work")
        XCTAssertEqual(store.login?.sessionID, "session")
        XCTAssertEqual(store.login?.state, .running)
    }

    func testUntrustedVerificationURIFallsBackToCanonicalOpenAIURL() {
        let login = LoginSnapshot(account: "work", state: .running, verificationURI: "https://example.com/phish")
        XCTAssertEqual(login.safeVerificationURL.absoluteString, "https://auth.openai.com/codex/device")
    }

    func testUnixSocketRoundTripUsesNewlineDelimitedJSON() throws {
        let path = "/tmp/comradex-menu-\(UUID().uuidString.prefix(8)).sock"
        let listener = Darwin.socket(AF_UNIX, SOCK_STREAM, 0)
        XCTAssertGreaterThanOrEqual(listener, 0)
        defer {
            Darwin.close(listener)
            Darwin.unlink(path)
        }

        var address = sockaddr_un()
        let pathBytes = Array(path.utf8CString)
        let addressLength = socklen_t(MemoryLayout<sa_family_t>.size + pathBytes.count)
        address.sun_len = UInt8(addressLength)
        address.sun_family = sa_family_t(AF_UNIX)
        withUnsafeMutableBytes(of: &address.sun_path) { destination in
            pathBytes.withUnsafeBytes { destination.copyBytes(from: $0) }
        }
        let bindResult = withUnsafePointer(to: &address) { pointer in
            pointer.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.bind(listener, $0, addressLength)
            }
        }
        XCTAssertEqual(bindResult, 0)
        XCTAssertEqual(Darwin.listen(listener, 1), 0)

        let served = expectation(description: "fake daemon served one request")
        DispatchQueue.global().async {
            let connection = Darwin.accept(listener, nil, nil)
            guard connection >= 0 else { return }
            defer { Darwin.close(connection) }
            var buffer = [UInt8](repeating: 0, count: 1024)
            let count = Darwin.read(connection, &buffer, buffer.count)
            if count > 0, buffer.prefix(count).last == 0x0A {
                let response = Data((#"{"ok":true,"status":{"daemon_running":true,"accounts":[],"pools":[]}}"# + "\n").utf8)
                response.withUnsafeBytes { raw in
                    if let base = raw.baseAddress { _ = Darwin.write(connection, base, raw.count) }
                }
            }
            served.fulfill()
        }

        let response = try ControlSocketClient.send(try UIControlCommand.status.encoded(), to: path)
        let decoded = try ControlSocketClient.decode(
            UIStatusSnapshot.self,
            from: response,
            preferredKeys: ["status"]
        )
        XCTAssertEqual(decoded.daemonRunning, true)
        wait(for: [served], timeout: 2)
    }

    func testUnixSocketPeerCloseReturnsAnErrorWithoutSIGPIPE() throws {
        let path = "/tmp/comradex-menu-close-\(UUID().uuidString.prefix(8)).sock"
        let listener = Darwin.socket(AF_UNIX, SOCK_STREAM, 0)
        XCTAssertGreaterThanOrEqual(listener, 0)
        defer {
            Darwin.close(listener)
            Darwin.unlink(path)
        }

        var address = sockaddr_un()
        let pathBytes = Array(path.utf8CString)
        let addressLength = socklen_t(MemoryLayout<sa_family_t>.size + pathBytes.count)
        address.sun_len = UInt8(addressLength)
        address.sun_family = sa_family_t(AF_UNIX)
        withUnsafeMutableBytes(of: &address.sun_path) { destination in
            pathBytes.withUnsafeBytes { destination.copyBytes(from: $0) }
        }
        let bindResult = withUnsafePointer(to: &address) { pointer in
            pointer.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.bind(listener, $0, addressLength)
            }
        }
        XCTAssertEqual(bindResult, 0)
        XCTAssertEqual(Darwin.listen(listener, 1), 0)

        let closed = expectation(description: "fake daemon closed its peer")
        DispatchQueue.global().async {
            let connection = Darwin.accept(listener, nil, nil)
            guard connection >= 0 else { return }
            var reset = linger(l_onoff: 1, l_linger: 0)
            _ = Darwin.setsockopt(connection, SOL_SOCKET, SO_LINGER, &reset, socklen_t(MemoryLayout<linger>.size))
            Darwin.close(connection)
            closed.fulfill()
        }

        XCTAssertThrowsError(try ControlSocketClient.send(Data(repeating: 0x41, count: 64 * 1024), to: path))
        wait(for: [closed], timeout: 2)
    }

    @MainActor
    @available(macOS 14.4, *)
    func testPoolSectionsNameTheirProviderWithCodexFirst() throws {
        let accounts = try [
            decodeAccount(#"{"name":"grace","kind":"claude_home","signed_in":true,"auth_state":"signed_in","pools":["claude"]}"#),
            decodeAccount(#"{"name":"ada","kind":"codex_home","signed_in":true,"auth_state":"signed_in","pools":["default"]}"#),
        ]
        let store = ComradexStore(client: StubClient())
        store.apply(status: UIStatusSnapshot(accounts: accounts, pools: [
            PoolSnapshot(name: "claude", members: ["grace"], preferred: nil, active: nil),
            PoolSnapshot(name: "default", members: ["ada"], preferred: nil, active: nil),
        ]))
        let controller = MenuBarController(store: store)
        controller.rebuildMenu()
        XCTAssertEqual(controller.renderedMenu.items.filter(\.isSectionHeader).map(\.title), ["Codex", "Claude"])
        let grace = try XCTUnwrap(controller.renderedMenu.items.first { $0.title.hasPrefix("grace") })
        XCTAssertEqual(grace.submenu?.items.first?.title, "Routing in Claude")

        let hopper = try decodeAccount(#"{"name":"hopper","kind":"codex_home","signed_in":true,"auth_state":"signed_in","pools":["work"]}"#)
        store.apply(status: UIStatusSnapshot(accounts: accounts + [hopper], pools: [
            PoolSnapshot(name: "claude", members: ["grace"], preferred: nil, active: nil),
            PoolSnapshot(name: "default", members: ["ada"], preferred: nil, active: nil),
            PoolSnapshot(name: "work", members: ["hopper"], preferred: nil, active: nil),
        ]))
        controller.rebuildMenu()
        XCTAssertEqual(
            controller.renderedMenu.items.filter(\.isSectionHeader).map(\.title),
            ["Codex · default", "Codex · work", "Claude"]
        )
    }

    @MainActor
    func testRolesAndLastUsedStayInSubmenusWithoutHoverTooltips() throws {
        let data = Data(#"""
        {"accounts":[
          {"name":"app","kind":"codex_home","signed_in":true,"auth_state":"signed_in","usage_windows":{"primary":{"used_percent":83,"reset_at_unix":4102444800,"limit_window_seconds":18000}}},
          {"name":"sq","kind":"codex_home","signed_in":true,"auth_state":"signed_in","usage_percent":29}
        ],"pools":[{"name":"default","members":["app","sq"],"preferred":"sq","preserved":"app","active":"sq","wired":"app"}]}
        """#.utf8)
        let snapshot = try JSONDecoder().decode(UIStatusSnapshot.self, from: data)
        let store = ComradexStore(client: StubClient())
        store.apply(status: snapshot)
        let controller = MenuBarController(store: store)
        controller.rebuildMenu()
        let app = try XCTUnwrap(controller.renderedMenu.items.first { $0.title.hasPrefix("app · 5h 17% left · ") })
        XCTAssertFalse(app.title.contains("Preserved"))
        XCTAssertNil(app.toolTip)
        XCTAssertEqual(app.state, .off)
        XCTAssertNil(app.image)
        let choices = try XCTUnwrap(app.submenu).items.filter { $0.action == roleAction }
        XCTAssertEqual(choices.map(\.title), AccountRole.allCases.map(\.title))
        XCTAssertEqual(choices.map(\.state), [.off, .off, .on])
        XCTAssertTrue(choices.allSatisfy { $0.toolTip == nil })
        let lastUsed = try XCTUnwrap(app.submenu?.items.first { $0.title == "Last used for an upstream request" })
        XCTAssertFalse(lastUsed.isEnabled)
        XCTAssertNil(lastUsed.action)
        XCTAssertNil(lastUsed.toolTip)
        let sq = try XCTUnwrap(controller.renderedMenu.items.first { $0.title == "sq · 71% left" })
        XCTAssertEqual(sq.state, .off)
        XCTAssertNil(sq.image)
        XCTAssertEqual(sq.submenu?.items[2].state, .on)
        XCTAssertFalse(sq.submenu?.items.contains { $0.title == "Last used for an upstream request" } ?? true)
        XCTAssertFalse(controller.renderedMenu.items.contains {
            $0.title.contains("Preferred") || $0.title.contains("Preserved")
        })
        XCTAssertTrue(controller.renderedMenu.items.allSatisfy { $0.state == .off })
    }

    @MainActor
    func testPreferredAndLastUsedRemainDistinctWithoutDuplicateCheckmarks() throws {
        let account = try decodeAccount(#"{"name":"app","kind":"codex_home","signed_in":true,"auth_state":"signed_in","usage_percent":83}"#)
        let store = ComradexStore(client: StubClient())
        store.apply(status: UIStatusSnapshot(accounts: [account], pools: [
            PoolSnapshot(
                name: "default",
                members: ["app"],
                preferred: "app",
                active: "app",
                wired: "app"
            )
        ]))
        let controller = MenuBarController(store: store)
        controller.rebuildMenu()

        let app = try XCTUnwrap(controller.renderedMenu.items.first { $0.title == "app · 17% left" })
        XCTAssertEqual(app.state, .off)
        XCTAssertEqual(app.submenu?.items.filter { $0.action == roleAction }.map(\.state), [.off, .on, .off])
        XCTAssertNil(app.toolTip)
        XCTAssertEqual(app.submenu?.items.filter { $0.title == "Last used for an upstream request" }.count, 1)
    }

    func testAccountRoleCommandEncoding() throws {
        for role in AccountRole.allCases {
            let data = try UIControlCommand.setAccountRole(pool: "work", account: "app", role: role).encoded()
            let object = try XCTUnwrap(JSONSerialization.jsonObject(with: data) as? [String: String])
            XCTAssertEqual(object, ["command": "ui_set_account_role", "pool": "work", "account": "app", "role": role.rawValue])
        }
    }

    @MainActor
    func testExclusiveRoutingChoicesApplyImmediately() async throws {
        let account = try decodeAccount(#"{"name":"app","kind":"codex_home","signed_in":true,"auth_state":"signed_in"}"#)
        for current in AccountRole.allCases {
            for (index, selected) in AccountRole.allCases.enumerated() {
                let called = expectation(description: "role command sent without confirmation")
                let snapshot = UIStatusSnapshot(accounts: [account], pools: [
                    PoolSnapshot(name: "default", members: ["app"], preferred: current == .preferred ? "app" : nil,
                                 active: nil, preserved: current == .preserved ? "app" : nil)
                ])
                let updated = UIStatusSnapshot(accounts: [account], pools: [
                    PoolSnapshot(name: "default", members: ["app"], preferred: selected == .preferred ? "app" : nil,
                                 active: nil, preserved: selected == .preserved ? "app" : nil)
                ])
                let client = RoleRecordingClient(snapshot: updated) { pool, account, role in
                    XCTAssertEqual(pool, "default")
                    XCTAssertEqual(account, "app")
                    XCTAssertEqual(role, selected)
                    called.fulfill()
                }
                let store = ComradexStore(client: client)
                store.apply(status: snapshot)
                let controller = MenuBarController(store: store)
                controller.rebuildMenu()
                let row = try XCTUnwrap(controller.renderedMenu.items.first { $0.title.hasPrefix("app") })
                let choices = try XCTUnwrap(row.submenu).items.filter { $0.action == roleAction }
                XCTAssertEqual(choices.map(\.title), ["Automatic — quota-aware selection", "Preferred — use first", "Preserved — use last"])
                XCTAssertEqual(choices.map(\.state), AccountRole.allCases.map { $0 == current ? .on : .off })
                let choice = choices[index]
                let target = try XCTUnwrap(choice.target as? NSObject)
                target.perform(try XCTUnwrap(choice.action), with: choice)
                await fulfillment(of: [called], timeout: 2)
                XCTAssertEqual(store.snapshot?.pools, updated.pools)
            }
        }
    }

    @MainActor
    func testFailedRoleChangeKeepsSnapshot() async {
        let store = ComradexStore(client: FailingClient())
        let before = UIStatusSnapshot(pools: [PoolSnapshot(name: "default", members: ["app"], preferred: "app", active: nil)])
        store.apply(status: before)
        await store.setAccountRole(pool: "default", account: "app", role: .preserved)
        XCTAssertEqual(store.snapshot?.pools, before.pools)
        XCTAssertNotNil(store.actionErrorMessage)
        XCTAssertNil(store.updatingPool)
    }

    /// Routing choices share a submenu with other account actions.
    private let roleAction = NSSelectorFromString("accountRoleSelected:")

    private func decodeAccount(_ json: String) throws -> AccountSnapshot {
        try JSONDecoder().decode(AccountSnapshot.self, from: Data(json.utf8))
    }
}

private struct StubClient: ControlServing {
    var onRefreshUsage: @Sendable () -> Void = {}
    func refreshUsage() async throws { onRefreshUsage() }
    func status() async throws -> UIStatusSnapshot { UIStatusSnapshot() }
    func setPreferred(pool: String, account: String?) async throws -> UIStatusSnapshot? { nil }
    func connectExistingLogin(account: String) async throws { throw ControlSocketError.daemon("unavailable") }
    func startLogin(account: String) async throws -> LoginSnapshot { LoginSnapshot(account: account, state: .running) }
    func loginStatus(sessionID: String) async throws -> LoginSnapshot { LoginSnapshot(account: "work", sessionID: sessionID, state: .succeeded) }
}

private struct FailingClient: ControlServing {
    func status() async throws -> UIStatusSnapshot { throw ControlSocketError.daemon("unavailable") }
    func setPreferred(pool: String, account: String?) async throws -> UIStatusSnapshot? { throw ControlSocketError.daemon("unavailable") }
    func connectExistingLogin(account: String) async throws { throw ControlSocketError.daemon("unavailable") }
    func startLogin(account: String) async throws -> LoginSnapshot { throw ControlSocketError.daemon("unavailable") }
    func loginStatus(sessionID: String) async throws -> LoginSnapshot { throw ControlSocketError.daemon("unavailable") }
}

private actor RecoveringClient: ControlServing {
    private(set) var calls = 0
    let failures: Int
    let onSuccess: @Sendable () -> Void
    init(failures: Int = 1, onSuccess: @escaping @Sendable () -> Void = {}) {
        self.failures = failures
        self.onSuccess = onSuccess
    }
    func status() async throws -> UIStatusSnapshot {
        calls += 1
        if calls <= failures { throw ControlSocketError.daemon("unavailable") }
        onSuccess()
        return UIStatusSnapshot(daemonRunning: true)
    }
    func setPreferred(pool: String, account: String?) async throws -> UIStatusSnapshot? {
        if account == "missing" { throw ControlSocketError.daemon("Unknown account") }
        return nil
    }
    func connectExistingLogin(account: String) async throws { throw ControlSocketError.daemon("unavailable") }
    func startLogin(account: String) async throws -> LoginSnapshot { throw ControlSocketError.emptyResponse }
    func loginStatus(sessionID: String) async throws -> LoginSnapshot { throw ControlSocketError.emptyResponse }
}

private actor SuspendedClient: ControlServing {
    private(set) var calls = 0
    let onStatus: @Sendable () -> Void
    private var continuation: CheckedContinuation<UIStatusSnapshot, Never>?
    init(onStatus: @escaping @Sendable () -> Void) { self.onStatus = onStatus }
    func status() async throws -> UIStatusSnapshot {
        calls += 1
        return await withCheckedContinuation {
            continuation = $0
            onStatus()
        }
    }
    func complete() { continuation?.resume(returning: UIStatusSnapshot(daemonRunning: true)); continuation = nil }
    func setPreferred(pool: String, account: String?) async throws -> UIStatusSnapshot? { nil }
    func connectExistingLogin(account: String) async throws { throw ControlSocketError.daemon("unavailable") }
    func startLogin(account: String) async throws -> LoginSnapshot { throw ControlSocketError.emptyResponse }
    func loginStatus(sessionID: String) async throws -> LoginSnapshot { throw ControlSocketError.emptyResponse }
}

private actor ConnectingClient: ControlServing {
    private(set) var calls = 0
    func connectExistingLogin(account: String) async throws {}
    func status() async throws -> UIStatusSnapshot {
        calls += 1
        if calls == 1 { throw ControlSocketError.emptyResponse }
        let kind = calls == 2 ? "inbound" : "codex_home"
        let account = try JSONDecoder().decode(AccountSnapshot.self, from: Data("{\"name\":\"app\",\"kind\":\"\(kind)\"}".utf8))
        return UIStatusSnapshot(daemonRunning: true, accounts: [account])
    }
    func setPreferred(pool: String, account: String?) async throws -> UIStatusSnapshot? { nil }
    func startLogin(account: String) async throws -> LoginSnapshot { throw ControlSocketError.emptyResponse }
    func loginStatus(sessionID: String) async throws -> LoginSnapshot { throw ControlSocketError.emptyResponse }
}

private actor PreferenceRaceClient: ControlServing {
    let staleFailure: Bool
    let onStatus: @Sendable () -> Void
    private var calls = 0
    private var preference = "sq"
    private var continuation: CheckedContinuation<UIStatusSnapshot, Error>?

    init(staleFailure: Bool, onStatus: @escaping @Sendable () -> Void) {
        self.staleFailure = staleFailure
        self.onStatus = onStatus
    }
    func status() async throws -> UIStatusSnapshot {
        calls += 1
        if calls == 1 {
            return try await withCheckedThrowingContinuation {
                continuation = $0
                onStatus()
            }
        }
        return snapshot(preferred: preference)
    }
    func completeOldPoll() {
        if staleFailure { continuation?.resume(throwing: ControlSocketError.daemon("old failure")) }
        else { continuation?.resume(returning: snapshot(preferred: "sq")) }
        continuation = nil
    }
    private func snapshot(preferred: String) -> UIStatusSnapshot {
        UIStatusSnapshot(daemonRunning: true, pools: [
            PoolSnapshot(name: "default", members: ["sq", "pm"], preferred: preferred, active: nil)
        ])
    }
    func setAccountRole(pool: String, account: String, role: AccountRole) async throws -> UIStatusSnapshot {
        preference = account
        return snapshot(preferred: preference)
    }
    func setPreferred(pool: String, account: String?) async throws -> UIStatusSnapshot? {
        preference = account ?? ""
        return nil
    }
    func connectExistingLogin(account: String) async throws { throw ControlSocketError.emptyResponse }
    func startLogin(account: String) async throws -> LoginSnapshot { throw ControlSocketError.emptyResponse }
    func loginStatus(sessionID: String) async throws -> LoginSnapshot { throw ControlSocketError.emptyResponse }
}

private struct SelectionWithoutStatusClient: ControlServing {
    func status() async throws -> UIStatusSnapshot { throw ControlSocketError.daemon("status unavailable") }
    func setPreferred(pool: String, account: String?) async throws -> UIStatusSnapshot? { nil }
    func connectExistingLogin(account: String) async throws { throw ControlSocketError.emptyResponse }
    func startLogin(account: String) async throws -> LoginSnapshot { throw ControlSocketError.emptyResponse }
    func loginStatus(sessionID: String) async throws -> LoginSnapshot { throw ControlSocketError.emptyResponse }
}

extension ControlServing {
    func useResetCredit(account: String, creditID: String, requestID: String) async throws -> ResetResultSnapshot {
        throw ControlSocketError.daemon("reset unavailable in this fixture")
    }
    func refreshUsage() async throws {}
    func setAccountRole(pool: String, account: String, role: AccountRole) async throws -> UIStatusSnapshot {
        throw ControlSocketError.daemon("role change unavailable")
    }
    func setUseCredits(account: String, enabled: Bool) async throws -> UIStatusSnapshot {
        throw ControlSocketError.daemon("credit setting unavailable")
    }
}

private struct RoleRecordingClient: ControlServing {
    let snapshot: UIStatusSnapshot
    let onRole: @Sendable (String, String, AccountRole) -> Void
    func status() async throws -> UIStatusSnapshot { snapshot }
    func setAccountRole(pool: String, account: String, role: AccountRole) async throws -> UIStatusSnapshot {
        onRole(pool, account, role)
        return snapshot
    }
    func setPreferred(pool: String, account: String?) async throws -> UIStatusSnapshot? { nil }
    func connectExistingLogin(account: String) async throws { throw ControlSocketError.emptyResponse }
    func startLogin(account: String) async throws -> LoginSnapshot { throw ControlSocketError.emptyResponse }
    func loginStatus(sessionID: String) async throws -> LoginSnapshot { throw ControlSocketError.emptyResponse }
}
