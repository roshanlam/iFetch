import XCTest
@testable import iFetch

@MainActor
final class AppModelTests: XCTestCase {
    var base: URL!
    var model: AppModel!
    let fm = FileManager.default

    override func setUp() async throws {
        base = fm.temporaryDirectory.appendingPathComponent("ifetch-model-" + UUID().uuidString, isDirectory: true)
        try fm.createDirectory(at: base, withIntermediateDirectories: true)
        let defaults = try XCTUnwrap(UserDefaults(suiteName: base.lastPathComponent))
        model = AppModel(store: Store(directory: base.appendingPathComponent("store")), defaults: defaults)
    }

    override func tearDown() async throws { try? fm.removeItem(at: base) }

    func folder(_ name: String, files: [String: String] = [:]) throws -> Data {
        let url = base.appendingPathComponent(name, isDirectory: true)
        try fm.createDirectory(at: url, withIntermediateDirectories: true)
        for (path, text) in files {
            let file = url.appendingPathComponent(path)
            try fm.createDirectory(at: file.deletingLastPathComponent(), withIntermediateDirectories: true)
            try Data(text.utf8).write(to: file)
        }
        return try Bookmarks.make(for: url)
    }

    func waitUntilIdle(_ timeout: TimeInterval = 20) async throws {
        let deadline = Date().addingTimeInterval(timeout)
        while model.isRunning || !model.queued.isEmpty {
            if Date() > deadline { XCTFail("backup did not finish"); return }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
    }

    func testRunRecordsResultAndSurvivesRelaunch() async throws {
        let source = try folder("Documents", files: ["a.txt": "hello", "sub/b.txt": "world"])
        let destination = try folder("Drive")
        let plan = model.addPlan(name: "Documents", source: source, destination: destination, destinationName: "Drive",
                                 mode: .mirror, keepReplaced: true, selection: [])

        model.start(plan.id)
        try await waitUntilIdle()

        let run = try XCTUnwrap(model.plan(plan.id)?.lastRun)
        XCTAssertEqual(run.outcome, .completed, run.message ?? "")
        XCTAssertEqual(run.copiedFiles, 2)
        XCTAssertEqual(model.history.first?.id, run.id)
        XCTAssertTrue(fm.fileExists(atPath: base.appendingPathComponent("Drive/Documents/sub/b.txt").path))

        let relaunched = AppModel(store: Store(directory: base.appendingPathComponent("store")), defaults: .standard)
        XCTAssertEqual(relaunched.plans.map(\.id), [plan.id])
        XCTAssertEqual(relaunched.plans.first?.lastRun?.id, run.id)
        XCTAssertEqual(relaunched.history.count, 1)
    }

    func testBackUpAllRunsEveryPlanOneAfterAnother() async throws {
        let destination = try folder("Drive")
        var ids: [UUID] = []
        for name in ["One", "Two", "Three"] {
            let source = try folder(name, files: ["file.txt": name])
            ids.append(model.addPlan(name: name, source: source, destination: destination, destinationName: "Drive",
                                     mode: .mirror, keepReplaced: true, selection: []).id)
        }

        model.startAll()
        XCTAssertEqual(model.activePlanID, ids[0])
        XCTAssertEqual(model.queued, [ids[1], ids[2]])
        try await waitUntilIdle()

        XCTAssertEqual(model.plans.map { $0.lastRun?.outcome }, [.completed, .completed, .completed])
        XCTAssertEqual(model.history.count, 3)
    }

    func testTwoBackupsOfSameNamedFolderDoNotShareAFolder() throws {
        let destination = try folder("Drive")
        let first = model.addPlan(name: "Documents", source: try folder("A/Documents"), destination: destination, destinationName: "Drive",
                                  mode: .mirror, keepReplaced: true, selection: [])
        let second = model.addPlan(name: "Documents", source: try folder("B/Documents"), destination: destination, destinationName: "Drive",
                                   mode: .mirror, keepReplaced: true, selection: [])
        XCTAssertEqual(first.folderName, "Documents")
        XCTAssertEqual(second.folderName, "Documents 2")
    }

    func testMissingSourceFolderIsReportedNotCrashed() async throws {
        let source = try folder("Gone", files: ["a.txt": "x"])
        let plan = model.addPlan(name: "Gone", source: source, destination: try folder("Drive"), destinationName: "Drive",
                                 mode: .mirror, keepReplaced: true, selection: [])
        try fm.removeItem(at: base.appendingPathComponent("Gone"))

        model.start(plan.id)
        try await waitUntilIdle()

        XCTAssertEqual(model.plan(plan.id)?.lastRun?.outcome, .failed)
        XCTAssertNotNil(model.plan(plan.id)?.lastRun?.message)
    }

    func testSnapshotsVerifyRestoreAndDeleteThroughTheModel() async throws {
        let source = try folder("Work", files: ["a.txt": "one"])
        let plan = model.addPlan(name: "Work", source: source, destination: try folder("Drive"), destinationName: "Drive",
                                 mode: .versioned, keepReplaced: true, selection: [])
        model.start(plan.id)
        try await waitUntilIdle()
        let current = try XCTUnwrap(model.plan(plan.id))

        let snapshots = await model.snapshots(for: current)
        XCTAssertEqual(snapshots.count, 1)
        let report = try await model.verify(current, snapshot: snapshots[0])
        XCTAssertTrue(report.isClean)

        let target = base.appendingPathComponent("Restore")
        try fm.createDirectory(at: target, withIntermediateDirectories: true)
        let restored = try await model.restore(snapshots[0], of: current, into: target)
        XCTAssertTrue(restored.report.isClean)
        XCTAssertEqual(try String(contentsOf: target.appendingPathComponent(restored.folder).appendingPathComponent("a.txt")), "one")

        let freed = try await model.delete(snapshots[0], of: current)
        XCTAssertEqual(freed, 3)
        let remaining = await model.snapshots(for: current)
        XCTAssertTrue(remaining.isEmpty)
        XCTAssertNil(model.activity)
    }

    func testSelectionIsReducedToItsTopmostItems() {
        XCTAssertEqual(PlanEditor.minimal(["a", "a/b", "a/b/c", "ab", "d/e"]), ["a", "ab", "d/e"])
    }
}

final class RemoteTests: XCTestCase {
    func testParsesTheLinkTheServerPrints() throws {
        let endpoint = try XCTUnwrap(RemoteEndpoint.parse("  http://nas.local:8765/?t=rHdG_oDvW0g-U-feMkHAAd0abc \n"))
        XCTAssertEqual(endpoint.base.absoluteString, "http://nas.local:8765")
        XCTAssertEqual(endpoint.token, "rHdG_oDvW0g-U-feMkHAAd0abc")
        XCTAssertEqual(endpoint.displayHost, "nas.local:8765")
    }

    func testRejectsLinksThatAreNotServerLinks() {
        for bad in ["", "nas.local:8765", "http://nas.local:8765/", "ftp://nas.local/?t=aaaaaaaaaaaaaaaaaaaa",
                    "http://user:pw@nas.local/?t=aaaaaaaaaaaaaaaaaaaa", "http://nas.local/?t=short"] {
            XCTAssertNil(RemoteEndpoint.parse(bad), bad)
        }
    }

    func testRequestsCarryTheTokenAsTheServersCookie() throws {
        let client = RemoteClient(endpoint: try XCTUnwrap(RemoteEndpoint.parse("http://127.0.0.1:8765/?t=0123456789abcdefXYZ")))
        let browse = try client.request("GET", "/api/browse", query: [URLQueryItem(name: "path", value: "Documents/My Files")])
        XCTAssertEqual(browse.url?.absoluteString, "http://127.0.0.1:8765/api/browse?path=Documents/My%20Files")
        XCTAssertEqual(browse.value(forHTTPHeaderField: "Cookie"), "ifetch_webui=0123456789abcdefXYZ")
        let post = try client.request("POST", "/api/download", body: ["icloud_path": "Documents", "local_path": "/tmp/x"])
        XCTAssertEqual(post.value(forHTTPHeaderField: "Content-Type"), "application/json")
        XCTAssertEqual(try JSONSerialization.jsonObject(with: XCTUnwrap(post.httpBody)) as? [String: String],
                       ["icloud_path": "Documents", "local_path": "/tmp/x"])
    }

    func testDecodesStateFromTheDocumentedContract() throws {
        let json = """
        {"version":"1.1.0","auth":{"state":"signed_in","email":"you@example.com","message":"","expires_in_days":12},
         "job":{"id":"j3","kind":"download","state":"running","label":"Documents -> ~/icloud-backup","started_at":1785270000.0,
                "finished_at":null,"message":"","progress":{"files_done":312,"files_total":400,"bytes_done":1503238553,
                "bytes_total":2362232012,"skipped":47,"failed":0,"current":"Documents/Photos/IMG_0042.heic"},"result":null},
         "last":null,"paths":{"default_local":"/Users/you/icloud-backup","icloud_drive":null}}
        """
        let state: RemoteState = try RemoteClient.decode(Data(json.utf8), status: 200)
        XCTAssertEqual(state.auth.state, "signed_in")
        XCTAssertEqual(state.auth.expiresInDays, 12)
        XCTAssertEqual(state.job?.progress?.filesDone, 312)
        XCTAssertEqual(try XCTUnwrap(state.job?.fraction), 1503238553.0 / 2362232012.0, accuracy: 0.0001)
        XCTAssertEqual(state.paths?.defaultLocal, "/Users/you/icloud-backup")
    }

    func testUnknownTotalsGiveNoFraction() throws {
        let json = """
        {"auth":{"state":"signed_in","email":null,"message":""},"last":null,
         "job":{"id":"j1","kind":"download","state":"running","progress":{"files_done":3,"files_total":null,"bytes_done":10,"bytes_total":null}}}
        """
        let state: RemoteState = try RemoteClient.decode(Data(json.utf8), status: 200)
        XCTAssertNil(state.job?.fraction)
    }

    func testServerErrorsAreShownInTheServersWords() {
        let body = Data(#"{"ok": false, "error": "A job is already running."}"#.utf8)
        XCTAssertThrowsError(try RemoteClient.decode(body, status: 409) as RemoteState) {
            XCTAssertEqual($0 as? RemoteError, .server("A job is already running."))
        }
        XCTAssertThrowsError(try RemoteClient.decode(Data("Not Found\n".utf8), status: 404) as RemoteState) {
            XCTAssertEqual($0 as? RemoteError, .notRecognised)
        }
        XCTAssertThrowsError(try RemoteClient.decode(body, status: 200) as RemoteState) {
            XCTAssertEqual($0 as? RemoteError, .server("A job is already running."))
        }
    }
}
