import XCTest
@testable import ComradexMenu

final class AgyUsageTests: XCTestCase {
    func testResolvesExecutableFromOverridePathAndHomeFallback() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent("agy-resolve-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: root) }

        let binDir = root.appendingPathComponent("bin")
        let localBinDir = root.appendingPathComponent(".local/bin")
        let dirNamedAgy = root.appendingPathComponent("badbin/agy")
        try FileManager.default.createDirectory(at: binDir, withIntermediateDirectories: true)
        try FileManager.default.createDirectory(at: localBinDir, withIntermediateDirectories: true)
        try FileManager.default.createDirectory(at: dirNamedAgy, withIntermediateDirectories: true)

        let pathAgy = try makeExecutable(at: binDir.appendingPathComponent("agy"), script: "#!/bin/sh\nexit 0\n")
        let localAgy = try makeExecutable(at: localBinDir.appendingPathComponent("agy"), script: "#!/bin/sh\nexit 0\n")
        let nonExec = root.appendingPathComponent("nonexec")
        try Data("#!/bin/sh\n".utf8).write(to: nonExec)

        // Explicit AGY_EXECUTABLE override wins and rejects invalid targets.
        XCTAssertEqual(
            AgyUsageClient.resolveExecutable(environment: ["AGY_EXECUTABLE": pathAgy.path], homeDirectory: root.path),
            pathAgy.path
        )
        XCTAssertEqual(
            AgyUsageClient.resolveExecutable(environment: ["AGY_EXECUTABLE": "~/.local/bin/agy"], homeDirectory: root.path),
            localAgy.path
        )
        XCTAssertNil(
            AgyUsageClient.resolveExecutable(environment: ["AGY_EXECUTABLE": nonExec.path], homeDirectory: root.path)
        )
        XCTAssertNil(
            AgyUsageClient.resolveExecutable(environment: ["AGY_EXECUTABLE": dirNamedAgy.path], homeDirectory: root.path)
        )
        XCTAssertNil(
            AgyUsageClient.resolveExecutable(
                environment: ["AGY_EXECUTABLE": root.appendingPathComponent("missing").path],
                homeDirectory: root.path
            )
        )

        // PATH skips directories named "agy" and finds the executable binary.
        let pathValue = "\(root.appendingPathComponent("badbin").path):\(binDir.path)"
        XCTAssertEqual(
            AgyUsageClient.resolveExecutable(environment: ["PATH": pathValue], homeDirectory: root.path),
            pathAgy.path
        )
    }

    func testParsesAgyUsageJSONAndSortsBucketsShortestFirst() throws {
        let json = Data(#"""
        {
          "conversation_id": "",
          "status": "SUCCESS",
          "response": "Gemini Models\tWeekly Limit Remaining\t94%\t2026-12-26T22:31:26Z\n",
          "command": {
            "name": "usage",
            "data": {
              "description": "Within each group, models share a weekly limit and a 5-hour limit.",
              "groups": [
                {
                  "name": "Gemini Models",
                  "description": "Models within this group: Gemini Neon, Gemini Carbon, Orchestrator (Neon)",
                  "buckets": [
                    {
                      "id": "gemini-weekly",
                      "name": "Weekly Limit Remaining",
                      "description": "You have used some of your weekly limit.",
                      "window": "weekly",
                      "remaining_fraction": 0.9418351,
                      "reset_time": "2026-12-26T22:31:26.500Z"
                    },
                    {
                      "id": "gemini-5h",
                      "name": "Five Hour Limit Remaining",
                      "description": "You have used some of your 5-hour limit.",
                      "window": "5h",
                      "remaining_fraction": 0.9275141,
                      "reset_time": "2026-12-20T08:31:26Z"
                    }
                  ]
                },
                {
                  "name": "Claude and GPT models",
                  "description": "Models within this group: Claude Opus 5.5, Claude Sonnet 5.5",
                  "buckets": [
                    {
                      "id": "3p-weekly",
                      "name": "Weekly Limit Remaining",
                      "window": "weekly",
                      "remaining_fraction": 1
                    },
                    {
                      "id": "3p-5h",
                      "name": "Five Hour Limit Remaining",
                      "window": "5h",
                      "remaining_fraction": 1
                    }
                  ]
                }
              ]
            }
          }
        }
        """#.utf8)

        let now = Date(timeIntervalSince1970: 1_800_000_000)
        let snapshot = try AgyUsageClient.parse(stdout: json, stderr: Data(), exitCode: 0, now: now)

        XCTAssertEqual(snapshot.fetchedAt, now)
        XCTAssertEqual(snapshot.groups.count, 2)

        let gemini = snapshot.groups[0]
        XCTAssertEqual(gemini.name, "Gemini Models")
        XCTAssertEqual(gemini.modelNames, ["Gemini Neon", "Gemini Carbon", "Orchestrator (Neon)"])
        XCTAssertEqual(gemini.buckets.map(\.shortLabel), ["5h", "7d"])
        XCTAssertEqual(gemini.buckets.map(\.label), ["5-hour", "Weekly"])
        XCTAssertEqual(gemini.buckets.map(\.remainingPercent), [93, 94])
        XCTAssertNotNil(gemini.buckets[0].resetsAtUnix)
        XCTAssertNotNil(gemini.buckets[1].resetsAtUnix)
        XCTAssertEqual(gemini.summaryBucket?.shortLabel, "5h")
        XCTAssertEqual(gemini.summaryBucket?.remainingPercent, 93)

        let thirdParty = snapshot.groups[1]
        XCTAssertEqual(thirdParty.name, "Claude and GPT models")
        XCTAssertEqual(thirdParty.modelNames, ["Claude Opus 5.5", "Claude Sonnet 5.5"])
        XCTAssertEqual(thirdParty.buckets.map(\.shortLabel), ["5h", "7d"])
        XCTAssertEqual(thirdParty.buckets.map(\.remainingPercent), [100, 100])
        XCTAssertNil(thirdParty.buckets[0].resetsAtUnix)
        XCTAssertEqual(thirdParty.summaryBucket?.shortLabel, "5h")
    }

    func testSummaryBucketPrioritizesExhaustedThenTightestThenShortest() {
        let fiveHour = AgyUsageBucket(
            id: "5h", label: "5-hour", shortLabel: "5h", description: nil,
            windowSeconds: 18_000, remainingPercent: 100, resetsAtUnix: 1_000
        )
        let weeklyTight = AgyUsageBucket(
            id: "7d", label: "Weekly", shortLabel: "7d", description: nil,
            windowSeconds: 604_800, remainingPercent: 35, resetsAtUnix: 9_000
        )
        let groupTightWeekly = AgyUsageGroup(name: "G", description: nil, buckets: [fiveHour, weeklyTight])
        XCTAssertEqual(groupTightWeekly.summaryBucket?.shortLabel, "7d")

        let fiveHourEmpty = AgyUsageBucket(
            id: "5h", label: "5-hour", shortLabel: "5h", description: nil,
            windowSeconds: 18_000, remainingPercent: 0, resetsAtUnix: 2_000
        )
        let weeklyEmpty = AgyUsageBucket(
            id: "7d", label: "Weekly", shortLabel: "7d", description: nil,
            windowSeconds: 604_800, remainingPercent: 0, resetsAtUnix: 9_000
        )
        let groupBothEmpty = AgyUsageGroup(name: "G", description: nil, buckets: [fiveHourEmpty, weeklyEmpty])
        XCTAssertEqual(groupBothEmpty.summaryBucket?.shortLabel, "7d")
    }

    func testParsesSignInErrorsAndNonSuccessStatuses() {
        let signInStderr = Data("Error: Please sign in to view account usage. Launch the CLI without arguments to sign in.\n".utf8)
        XCTAssertThrowsError(try AgyUsageClient.parse(stdout: Data(), stderr: signInStderr, exitCode: 1)) { error in
            XCTAssertEqual(
                error as? AgyUsageError,
                .signInRequired("Please sign in to view account usage. Launch the CLI without arguments to sign in.")
            )
        }

        let genericStderr = Data("Error: network unreachable\n".utf8)
        XCTAssertThrowsError(try AgyUsageClient.parse(stdout: Data(), stderr: genericStderr, exitCode: 1)) { error in
            XCTAssertEqual(error as? AgyUsageError, .commandFailed("network unreachable"))
        }

        let failedEnvelope = Data(#"{"status":"ERROR","error":"quota service unavailable"}"#.utf8)
        XCTAssertThrowsError(try AgyUsageClient.parse(stdout: failedEnvelope, stderr: Data(), exitCode: 0)) { error in
            XCTAssertEqual(error as? AgyUsageError, .commandFailed("quota service unavailable"))
        }

        XCTAssertThrowsError(try AgyUsageClient.parse(stdout: Data("not-json".utf8), stderr: Data(), exitCode: 0)) { error in
            XCTAssertEqual(error as? AgyUsageError, .malformedOutput("Could not decode agy usage JSON."))
        }
    }

    func testClientExecutesAgyUsageJsonSubprocessAndHandlesTimeout() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent("agy-exec-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: root) }

        let okScript = try makeExecutable(at: root.appendingPathComponent("agy-ok"), script: #"""
        #!/bin/sh
        if [ "$1" != "usage" ] || [ "$2" != "--json" ] || [ "$#" -ne 2 ]; then
          echo "unexpected args: $*" >&2
          exit 2
        fi
        cat <<'JSON'
        {"status":"SUCCESS","command":{"name":"usage","data":{"groups":[{"name":"Gemini Models","buckets":[{"id":"g-5h","window":"5h","remaining_fraction":0.82}]}]}}}
        JSON
        """#)

        let client = AgyUsageClient(environment: ["AGY_EXECUTABLE": okScript.path], homeDirectory: root.path)
        let executable = try XCTUnwrap(client.resolveExecutable())
        let snapshot = try await client.fetchUsage(executablePath: executable)
        XCTAssertEqual(snapshot.groups.count, 1)
        XCTAssertEqual(snapshot.groups[0].name, "Gemini Models")
        XCTAssertEqual(snapshot.groups[0].summaryBucket?.remainingPercent, 82)

        let signInScript = try makeExecutable(at: root.appendingPathComponent("agy-signed-out"), script: #"""
        #!/bin/sh
        echo "Error: Please sign in to view account usage." >&2
        exit 1
        """#)
        do {
            _ = try await client.fetchUsage(executablePath: signInScript.path)
            XCTFail("Expected signInRequired error")
        } catch let error as AgyUsageError {
            XCTAssertEqual(error, .signInRequired("Please sign in to view account usage."))
        }

        let slowScript = try makeExecutable(at: root.appendingPathComponent("agy-slow"), script: #"""
        #!/bin/sh
        sleep 5
        """#)
        let shortTimeoutClient = AgyUsageClient(
            environment: [:],
            homeDirectory: root.path,
            timeoutSeconds: 0.15
        )
        do {
            _ = try await shortTimeoutClient.fetchUsage(executablePath: slowScript.path)
            XCTFail("Expected timedOut error")
        } catch let error as AgyUsageError {
            XCTAssertEqual(error, .timedOut)
        }
    }

    @MainActor
    func testStoreTracksAgyLifecycleThrottlingAndErrorRetention() async {
        var now = Date(timeIntervalSince1970: 1_800_000_000)
        let snapshot1 = AgyUsageSnapshot(
            groups: [AgyUsageGroup(name: "Gemini Models", description: nil, buckets: [
                AgyUsageBucket(id: "g-5h", label: "5-hour", shortLabel: "5h", description: nil,
                               windowSeconds: 18_000, remainingPercent: 90, resetsAtUnix: nil),
            ])],
            description: nil,
            responseText: nil,
            fetchedAt: now
        )
        let agy = StubAgyClient(executable: "/fake/agy", result: .success(snapshot1))
        let store = ComradexStore(client: DummyControlClient(), agyClient: agy, now: { now })

        XCTAssertEqual(store.agyUsage, .notInstalled)

        await store.refreshAgyUsage(minInterval: 0)
        XCTAssertEqual(store.agyUsage, .loaded(snapshot1, staleError: nil))
        let firstCount = await agy.fetchCount
        XCTAssertEqual(firstCount, 1)

        // Within minInterval, refresh is skipped.
        now += 30
        await store.refreshAgyUsage(minInterval: 60)
        let secondCount = await agy.fetchCount
        XCTAssertEqual(secondCount, 1)

        // Transient failure preserves the last good snapshot.
        now += 60
        await agy.setResult(.failure(AgyUsageError.commandFailed("temporary error")))
        await store.refreshAgyUsage(minInterval: 60)
        XCTAssertEqual(store.agyUsage, .loaded(snapshot1, staleError: "temporary error"))

        // Sign-in error replaces stale usage.
        await agy.setResult(.failure(AgyUsageError.signInRequired("Please sign in.")))
        await store.refreshAgyUsage(minInterval: 0)
        XCTAssertEqual(store.agyUsage, .signInRequired("Please sign in."))

        // Uninstalling agy hides the section cleanly.
        agy.executablePath = nil
        await store.refreshAgyUsage(minInterval: 0)
        XCTAssertEqual(store.agyUsage, .notInstalled)
    }

    @MainActor
    func testMenuBarRendersAntigravitySectionAndRefreshTriggersAgy() async throws {
        let reset = Int64(Date().timeIntervalSince1970) + 2 * 3_600 + 39 * 60 + 30
        let weeklyReset = Int64(Date().timeIntervalSince1970) + 6 * 86_400 + 16 * 3_600 + 30
        let agySnapshot = AgyUsageSnapshot(
            groups: [
                AgyUsageGroup(
                    name: "Gemini Models",
                    description: "Models within this group: Gemini Neon, Gemini Carbon",
                    buckets: [
                        AgyUsageBucket(
                            id: "gemini-5h", label: "5-hour", shortLabel: "5h",
                            description: "Refreshes soon.", windowSeconds: 18_000,
                            remainingPercent: 93, resetsAtUnix: reset
                        ),
                        AgyUsageBucket(
                            id: "gemini-weekly", label: "Weekly", shortLabel: "7d",
                            description: nil, windowSeconds: 604_800,
                            remainingPercent: 94, resetsAtUnix: weeklyReset
                        ),
                    ]
                ),
                AgyUsageGroup(
                    name: "Claude and GPT models",
                    description: "Models within this group: Claude Opus 5.5, Claude Sonnet 5.5",
                    buckets: [
                        AgyUsageBucket(
                            id: "3p-5h", label: "5-hour", shortLabel: "5h",
                            description: nil, windowSeconds: 18_000,
                            remainingPercent: 100, resetsAtUnix: nil
                        ),
                        AgyUsageBucket(
                            id: "3p-weekly", label: "Weekly", shortLabel: "7d",
                            description: nil, windowSeconds: 604_800,
                            remainingPercent: 100, resetsAtUnix: nil
                        ),
                    ]
                ),
            ],
            description: nil,
            responseText: nil,
            fetchedAt: Date()
        )

        let agyRefreshed = expectation(description: "agy usage refreshed")
        let agy = StubAgyClient(executable: "/fake/agy", result: .success(agySnapshot)) {
            agyRefreshed.fulfill()
        }
        let account = try JSONDecoder().decode(
            AccountSnapshot.self,
            from: Data(#"{"name":"sq","kind":"codex_home","signed_in":true,"auth_state":"signed_in","pools":["default"],"usage_percent":20}"#.utf8)
        )
        let daemonStatus = UIStatusSnapshot(
            daemonRunning: true,
            accounts: [account],
            pools: [PoolSnapshot(name: "default", members: ["sq"], preferred: nil, active: "sq")]
        )
        let store = ComradexStore(client: DummyControlClient(statusSnapshot: daemonStatus), agyClient: agy)
        store.apply(status: daemonStatus)
        let controller = MenuBarController(store: store)
        controller.rebuildMenu()

        // Hidden before agy is detected.
        XCTAssertTrue(controller.renderedMenu.items.filter(\.isSectionHeader).isEmpty)

        // Manual Refresh triggers agy usage fetch and renders both Codex and Antigravity headers.
        let refresh = try XCTUnwrap(controller.renderedMenu.items.first { $0.title == "Refresh" })
        try XCTUnwrap(refresh.target as? NSObject).perform(try XCTUnwrap(refresh.action), with: refresh)
        await fulfillment(of: [agyRefreshed], timeout: 2)
        for _ in 0..<100 where store.agyUsage == .notInstalled || store.agyUsage == .loading {
            try await Task.sleep(nanoseconds: 5_000_000)
        }
        controller.rebuildMenu()

        XCTAssertEqual(controller.renderedMenu.items.filter(\.isSectionHeader).map(\.title), ["Codex", "Antigravity"])

        let geminiRow = try XCTUnwrap(controller.renderedMenu.items.first { $0.title.hasPrefix("Gemini Models · 5h 93% left · 2h 39m") })
        let geminiSubmenu = try XCTUnwrap(geminiRow.submenu).items
        XCTAssertEqual(geminiSubmenu.first?.title, "Usage Limits")
        XCTAssertTrue(geminiSubmenu.contains { $0.title.hasPrefix("5-hour · 93% left · resets in 2h 39m") })
        XCTAssertTrue(geminiSubmenu.contains { $0.title.hasPrefix("Weekly · 94% left · resets in 6d 16h") })
        XCTAssertTrue(geminiSubmenu.contains { $0.isSectionHeader && $0.title == "Models" })
        XCTAssertTrue(geminiSubmenu.contains { $0.title == "Gemini Neon" && !$0.isEnabled })
        XCTAssertTrue(geminiSubmenu.contains { $0.title == "Gemini Carbon" && !$0.isEnabled })

        let thirdPartyRow = try XCTUnwrap(controller.renderedMenu.items.first { $0.title == "Claude and GPT models · 5h 100% left" })
        XCTAssertTrue(thirdPartyRow.submenu?.items.contains { $0.title == "Claude Opus 5.5" } == true)

        // Sign-in required and failed states render cleanly even if daemon is unavailable.
        let offlineStore = ComradexStore(client: DummyControlClient())
        offlineStore.apply(agyUsage: .signInRequired("Please sign in."))
        let offlineController = MenuBarController(store: offlineStore)
        offlineController.rebuildMenu()
        let signInItem = try XCTUnwrap(offlineController.renderedMenu.items.first { $0.title == "Antigravity · Sign-in required" })
        XCTAssertEqual(signInItem.toolTip, "Please sign in.")

        offlineStore.apply(agyUsage: .failed("network error"))
        offlineController.rebuildMenu()
        let failedItem = try XCTUnwrap(offlineController.renderedMenu.items.first { $0.title == "Usage unavailable" })
        XCTAssertEqual(failedItem.toolTip, "network error")
    }

    private func makeExecutable(at url: URL, script: String) throws -> URL {
        try Data(script.utf8).write(to: url)
        try FileManager.default.setAttributes([.posixPermissions: 0o755], ofItemAtPath: url.path)
        return url
    }
}

private struct DummyControlClient: ControlServing {
    var statusSnapshot = UIStatusSnapshot(daemonRunning: true)
    func status() async throws -> UIStatusSnapshot { statusSnapshot }
    func setPreferred(pool: String, account: String?) async throws -> UIStatusSnapshot? { nil }
    func connectExistingLogin(account: String) async throws {}
    func startLogin(account: String) async throws -> LoginSnapshot { LoginSnapshot(account: account, state: .running) }
    func loginStatus(sessionID: String) async throws -> LoginSnapshot { LoginSnapshot(account: "a", sessionID: sessionID, state: .succeeded) }
}

private actor AgyFetchState {
    var result: Result<AgyUsageSnapshot, Error>
    var fetchCount = 0

    init(result: Result<AgyUsageSnapshot, Error>) {
        self.result = result
    }

    func setResult(_ value: Result<AgyUsageSnapshot, Error>) {
        result = value
    }

    func recordFetch() -> Result<AgyUsageSnapshot, Error> {
        fetchCount += 1
        return result
    }
}

private final class StubAgyClient: AgyUsageServing, @unchecked Sendable {
    private let lock = NSLock()
    private var _executablePath: String?
    private let state: AgyFetchState
    private let onFetch: @Sendable () -> Void

    var executablePath: String? {
        get {
            lock.lock()
            defer { lock.unlock() }
            return _executablePath
        }
        set {
            lock.lock()
            _executablePath = newValue
            lock.unlock()
        }
    }

    var fetchCount: Int {
        get async { await state.fetchCount }
    }

    init(
        executable: String?,
        result: Result<AgyUsageSnapshot, Error>,
        onFetch: @escaping @Sendable () -> Void = {}
    ) {
        self._executablePath = executable
        self.state = AgyFetchState(result: result)
        self.onFetch = onFetch
    }

    func setResult(_ result: Result<AgyUsageSnapshot, Error>) async {
        await state.setResult(result)
    }

    func resolveExecutable() -> String? { executablePath }

    func fetchUsage(executablePath: String) async throws -> AgyUsageSnapshot {
        let result = await state.recordFetch()
        onFetch()
        return try result.get()
    }
}
