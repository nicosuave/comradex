import AppKit
import XCTest
@testable import ComradexMenu

/// `personal` is out of included usage with a credit balance; `team` is a Claude account.
private func creditFixture(useCredits: Bool, usingCredits: Bool = false) throws -> UIStatusSnapshot {
    try JSONDecoder().decode(UIStatusSnapshot.self, from: Data("""
    {"daemon_running":true,"accounts":[
      {"name":"personal","kind":"codex_home","signed_in":true,"auth_state":"signed_in","available":\(usingCredits),
       "unavailable_reason":\(usingCredits ? "null" : "\"quota\""),"usage_percent":100,
       "credit_balance":{"has_credits":true,"unlimited":false,"balance":"12500"},
       "use_credits":\(useCredits),"using_credits":\(usingCredits)},
      {"name":"team","kind":"claude_home","signed_in":true,"auth_state":"signed_in","usage_percent":10},
      {"name":"caller","kind":"inbound","auth_state":"inbound"}
    ],"pools":[{"name":"default","members":["personal","caller"]},{"name":"claude","members":["team"]}]}
    """.utf8))
}

final class CreditUseTests: XCTestCase {
    private let toggleTitle = "Use credits when out of usage"

    @MainActor
    private func accountMenu(_ name: String, in snapshot: UIStatusSnapshot) throws -> (row: NSMenuItem, menu: NSMenu?) {
        let store = ComradexStore(client: CreditRecordingClient(updated: snapshot))
        store.apply(status: snapshot)
        let controller = MenuBarController(store: store)
        controller.rebuildMenu()
        let row = try XCTUnwrap(controller.renderedMenu.items.first { $0.title.hasPrefix(name) })
        return (row, row.submenu)
    }

    @MainActor
    func testManagedCodexAccountShowsItsBalanceAndAnOffByDefaultToggle() throws {
        let snapshot = try creditFixture(useCredits: false)
        let personal = try XCTUnwrap(accountMenu("personal", in: snapshot).menu)
        XCTAssertTrue(personal.items.contains { $0.isSectionHeader && $0.title == "Credits" })
        let balance = try XCTUnwrap(personal.items.first { $0.title == "12,500 credits remaining" })
        XCTAssertFalse(balance.isEnabled)
        let toggle = try XCTUnwrap(personal.items.first { $0.title == toggleTitle })
        XCTAssertEqual(toggle.state, .off)
        XCTAssertTrue(toggle.isEnabled)
        XCTAssertEqual(toggle.action, NSSelectorFromString("creditUseSelected:"))
        XCTAssertTrue(toggle.toolTip?.contains("never buys credits") == true)

        // Claude and borrowed logins report no credit balance, so they offer no toggle.
        for name in ["team", "caller"] {
            let items = try accountMenu(name, in: snapshot).menu?.items ?? []
            XCTAssertFalse(items.contains { $0.title == toggleTitle || $0.title == "Credits" }, name)
        }
    }

    @MainActor
    func testAccountDrawingOnCreditsSaysSoInItsRow() throws {
        let using = try accountMenu("personal", in: creditFixture(useCredits: true, usingCredits: true))
        XCTAssertEqual(using.row.title, "personal · 0% left · using credits")
        XCTAssertEqual(using.menu?.items.first { $0.title == toggleTitle }?.state, .on)

        let blocked = try accountMenu("personal", in: creditFixture(useCredits: false))
        XCTAssertFalse(blocked.row.title.contains("credits"))
    }

    func testBalanceSummaryCoversEveryReportedState() throws {
        let summary = { (json: String) in
            try JSONDecoder().decode(CreditBalanceSnapshot.self, from: Data(json.utf8)).summary
        }
        XCTAssertEqual(try summary(#"{"has_credits":true,"balance":"12500"}"#), "12,500 credits remaining")
        XCTAssertEqual(try summary(#"{"has_credits":true,"balance":"1234.5"}"#), "1,234.5 credits remaining")
        XCTAssertEqual(try summary(#"{"has_credits":true,"balance":"lots"}"#), "lots credits remaining")
        XCTAssertEqual(try summary(#"{"has_credits":true}"#), "Credits remaining")
        XCTAssertEqual(try summary(#"{"unlimited":true,"balance":"0"}"#), "Unlimited credits")
        XCTAssertEqual(try summary(#"{"has_credits":false,"balance":"0"}"#), "No credits remaining")
    }

    func testCommandNamesTheAccountAndTheNewState() throws {
        for enabled in [true, false] {
            let data = try UIControlCommand.setUseCredits(account: "personal", enabled: enabled).encoded()
            let json = try XCTUnwrap(JSONSerialization.jsonObject(with: data) as? [String: Any])
            XCTAssertEqual(json["command"] as? String, "ui_set_use_credits")
            XCTAssertEqual(json["account"] as? String, "personal")
            XCTAssertEqual(json["enabled"] as? Bool, enabled)
            XCTAssertEqual(json.count, 3)
        }
    }

    @MainActor
    func testConfirmationStatesTheBalanceAndThatNothingIsBought() throws {
        let account = try XCTUnwrap(creditFixture(useCredits: false).accounts.first)
        let alert = MenuBarController.creditUseConfirmation(account: account)
        XCTAssertEqual(alert.messageText, "Use credits for personal?")
        XCTAssertEqual(alert.buttons.map(\.title), ["Cancel", "Use Credits"])
        XCTAssertTrue(alert.informativeText.contains("12,500 credits remaining"))
        XCTAssertTrue(alert.informativeText.contains("never buys credits"))
    }

    @MainActor
    func testStoreAppliesTheDaemonsAnswerAndKeepsTheSnapshotOnFailure() async throws {
        let before = try creditFixture(useCredits: false)
        let after = try creditFixture(useCredits: true, usingCredits: true)
        let client = CreditRecordingClient(updated: after)
        let store = ComradexStore(client: client)
        store.apply(status: before)
        await store.setUseCredits(account: "personal", enabled: true)
        let calls = await client.calls
        XCTAssertEqual(calls.map(\.account), ["personal"])
        XCTAssertEqual(calls.map(\.enabled), [true])
        XCTAssertEqual(store.snapshot?.accounts.first?.useCredits, true)
        XCTAssertEqual(store.snapshot?.accounts.first?.usingCredits, true)
        XCTAssertNil(store.actionErrorMessage)
        XCTAssertNil(store.updatingCredits)

        let failing = ComradexStore(client: CreditRecordingClient(updated: nil))
        failing.apply(status: before)
        await failing.setUseCredits(account: "personal", enabled: true)
        XCTAssertEqual(failing.snapshot?.accounts.first?.useCredits, false)
        XCTAssertNotNil(failing.actionErrorMessage)
        XCTAssertNil(failing.updatingCredits)
    }
}

private actor CreditRecordingClient: ControlServing {
    struct Call: Sendable { let account: String; let enabled: Bool }
    let updated: UIStatusSnapshot?
    var calls: [Call] = []
    init(updated: UIStatusSnapshot?) { self.updated = updated }
    func status() async throws -> UIStatusSnapshot {
        guard let updated else { throw ControlSocketError.emptyResponse }
        return updated
    }
    func setUseCredits(account: String, enabled: Bool) async throws -> UIStatusSnapshot {
        calls.append(Call(account: account, enabled: enabled))
        guard let updated else { throw ControlSocketError.daemon("credit setting was not saved") }
        return updated
    }
    func setPreferred(pool: String, account: String?) async throws -> UIStatusSnapshot? { nil }
    func startLogin(account: String) async throws -> LoginSnapshot { throw ControlSocketError.emptyResponse }
    func connectExistingLogin(account: String) async throws { throw ControlSocketError.emptyResponse }
    func loginStatus(sessionID: String) async throws -> LoginSnapshot { throw ControlSocketError.emptyResponse }
}
