import XCTest
@testable import iFetch

/// Things that protect what people already have: saved backups surviving an
/// update, keep-limits deleting only what they should, getting files back out.
final class SafetyTests: XCTestCase {
    var base: URL!
    var source: URL!
    var destination: URL!
    let fm = FileManager.default
    let planID = UUID()

    override func setUpWithError() throws {
        base = fm.temporaryDirectory.appendingPathComponent("ifetch-safety-" + UUID().uuidString, isDirectory: true)
        source = base.appendingPathComponent("Documents", isDirectory: true)
        destination = base.appendingPathComponent("Drive", isDirectory: true)
        try fm.createDirectory(at: source, withIntermediateDirectories: true)
        try fm.createDirectory(at: destination, withIntermediateDirectories: true)
    }

    override func tearDownWithError() throws { try? fm.removeItem(at: base) }

    @discardableResult
    func write(_ text: String, _ path: String, age: TimeInterval = 0) throws -> URL {
        let url = source.appendingPathComponent(path)
        try fm.createDirectory(at: url.deletingLastPathComponent(), withIntermediateDirectories: true)
        try Data(text.utf8).write(to: url)
        try fm.setAttributes([.modificationDate: Date().addingTimeInterval(age)], ofItemAtPath: url.path)
        return url
    }

    func read(_ url: URL) -> String? { (try? Data(contentsOf: url)).map { String(decoding: $0, as: UTF8.self) } }

    func run(_ mode: BackupMode, excludes: [String] = [], keepSnapshots: Int = 0, keepPreviousDays: Int = 0) async -> RunResult {
        let request = RunRequest(planID: planID, name: "Documents", folderName: "Documents", source: source, destination: destination,
                                 mode: mode, keepReplaced: true, selection: [], excludes: excludes,
                                 keepSnapshots: keepSnapshots, keepPreviousDays: keepPreviousDays)
        return await BackupEngine.run(request, cancel: CancelToken(), box: ProgressBox())
    }

    var mirror: URL { destination.appendingPathComponent("Documents") }
    var repository: URL { destination.appendingPathComponent("iFetchRepository") }
    var mirrorLayout: BackupLayout { BackupLayout(mode: .mirror, destination: destination, folderName: "Documents") }

    // MARK: Saved backups survive updates

    func testPlansSavedByAnOlderVersionStillLoad() throws {
        // Exactly what 0.2.0 wrote: none of the newer fields.
        let old = """
        [{"id":"6F1B7E0A-0000-4000-8000-000000000001","name":"Documents","folderName":"Documents","sourceBookmark":"AAEC",
          "destinationName":"Drive","mode":"versioned","keepReplaced":false,"selection":["a"],"createdAt":"2026-07-01T10:00:00Z"}]
        """
        let store = Store(directory: base.appendingPathComponent("store"))
        try fm.createDirectory(at: store.directory, withIntermediateDirectories: true)
        try Data(old.utf8).write(to: store.directory.appendingPathComponent("plans.json"))

        let loaded = store.loadPlansChecked()

        XCTAssertNil(loaded.keptCopy)
        let plan = try XCTUnwrap(loaded.items.first)
        XCTAssertEqual(plan.mode, .versioned)
        XCTAssertEqual(plan.selection, ["a"])
        XCTAssertEqual(plan.kind, .folder)
        XCTAssertEqual(plan.excludes, [])
        XCTAssertEqual(plan.keepSnapshots, 0)
    }

    func testPlansFromANewerVersionKeepWhatThisOneUnderstands() throws {
        let newer = """
        [{"id":"6F1B7E0A-0000-4000-8000-000000000002","name":"Photos","folderName":"Photos","sourceBookmark":"",
          "destinationName":"Drive","mode":"something-new","kind":"something-new","futureField":{"x":1},
          "lastRun":{"planID":"6F1B7E0A-0000-4000-8000-000000000002","outcome":"brand-new-outcome"}}]
        """
        let store = Store(directory: base.appendingPathComponent("store"))
        try fm.createDirectory(at: store.directory, withIntermediateDirectories: true)
        try Data(newer.utf8).write(to: store.directory.appendingPathComponent("plans.json"))

        let plan = try XCTUnwrap(store.loadPlansChecked().items.first)

        XCTAssertEqual(plan.name, "Photos")
        XCTAssertEqual(plan.mode, .mirror)
        XCTAssertEqual(plan.lastRun?.outcome, .failed)
    }

    func testOneUnreadablePlanCostsOnlyItselfAndTheFileIsKept() throws {
        let mixed = """
        [{"id":"6F1B7E0A-0000-4000-8000-000000000003","name":"Good","destinationName":"Drive"},
         {"name":"No id, cannot be used"}, 42]
        """
        let store = Store(directory: base.appendingPathComponent("store"))
        try fm.createDirectory(at: store.directory, withIntermediateDirectories: true)
        let file = store.directory.appendingPathComponent("plans.json")
        try Data(mixed.utf8).write(to: file)

        let loaded = store.loadPlansChecked()

        XCTAssertEqual(loaded.items.map(\.name), ["Good"])
        let copy = try XCTUnwrap(loaded.keptCopy)
        XCTAssertEqual(read(store.directory.appendingPathComponent(copy)), mixed, "the original must be kept before anything overwrites it")
    }

    func testACompletelyUnreadableFileIsKeptAndReportedNotSilentlyEmptied() async throws {
        let store = Store(directory: base.appendingPathComponent("store"))
        try fm.createDirectory(at: store.directory, withIntermediateDirectories: true)
        try Data("{ not json".utf8).write(to: store.directory.appendingPathComponent("plans.json"))

        let model = await AppModel(store: store, defaults: try XCTUnwrap(UserDefaults(suiteName: base.lastPathComponent)))

        let plans = await model.plans
        let alert = await model.alert
        XCTAssertTrue(plans.isEmpty)
        XCTAssertNotNil(alert)
        let kept = try fm.contentsOfDirectory(atPath: store.directory.path).filter { $0.contains("unreadable") }
        XCTAssertEqual(kept.count, 1)
    }

    func testSavedPlanRoundTripsEveryField() throws {
        var plan = BackupPlan(name: "A", folderName: "A", kind: .photos, sourceBookmark: Data(), destinationBookmark: Data([1]),
                              destinationName: "Drive", mode: .versioned, keepReplaced: false, selection: ["x"], excludes: ["*.tmp"],
                              keepSnapshots: 5, keepPreviousDays: 30, createdAt: Date(timeIntervalSince1970: 1_790_000_000))
        plan.lastRun = RunSummary(planID: plan.id, planName: "A", startedAt: Date(timeIntervalSince1970: 1_800_000_000),
                                  finishedAt: Date(timeIntervalSince1970: 1_800_000_100), outcome: .completed, totalFiles: 1, totalBytes: 2,
                                  copiedFiles: 1, copiedBytes: 2, unchangedFiles: 0, issueCount: 0, issues: [], freedBytes: 9)
        let store = Store(directory: base.appendingPathComponent("store"))
        try store.savePlans([plan])
        XCTAssertEqual(store.loadPlans(), [plan])
    }

    // MARK: Interrupted runs

    @MainActor
    func testARunThatNeverFinishedIsReportedOnNextLaunch() throws {
        let store = Store(directory: base.appendingPathComponent("store"))
        let defaults = try XCTUnwrap(UserDefaults(suiteName: base.lastPathComponent))
        let first = AppModel(store: store, defaults: defaults)
        let plan = first.addPlan(name: "Documents", source: try Bookmarks.make(for: source), destination: try Bookmarks.make(for: destination),
                                 destinationName: "Drive", mode: .mirror, keepReplaced: true, selection: [])
        // What a run leaves behind when the process dies mid-way.
        store.setMarker(Store.RunMarker(planID: plan.id, startedAt: Date().addingTimeInterval(-60)))

        let relaunched = AppModel(store: store, defaults: defaults)

        let run = try XCTUnwrap(relaunched.plan(plan.id)?.lastRun)
        XCTAssertEqual(run.outcome, .paused)
        XCTAssertTrue(Format.summaryLine(run).contains("Interrupted"))
        XCTAssertNil(store.loadMarker(), "reported once, not on every launch")
        XCTAssertNil(AppModel(store: store, defaults: defaults).alert)
    }

    func testAFinishedRunLeavesNoMarker() async throws {
        try write("a", "a.txt")
        let store = Store(directory: base.appendingPathComponent("store"))
        let model = await AppModel(store: store, defaults: try XCTUnwrap(UserDefaults(suiteName: base.lastPathComponent)))
        let plan = await model.addPlan(name: "Documents", source: try Bookmarks.make(for: source), destination: try Bookmarks.make(for: destination),
                                       destinationName: "Drive", mode: .mirror, keepReplaced: true, selection: [])
        await model.start(plan.id)
        XCTAssertNotNil(store.loadMarker(), "present while running")
        while await model.isRunning { try await Task.sleep(nanoseconds: 20_000_000) }
        XCTAssertNil(store.loadMarker())
    }

    // MARK: Exclusions

    func testExcludedNamesAndPathsAreLeftOut() async throws {
        try write("keep", "report.txt")
        try write("drop", "scratch.TMP")
        try write("drop", "app/node_modules/pkg/index.js")
        try write("keep", "app/src/main.js")
        try write("drop", "Old/Drafts/one.txt")
        try write("keep", "Old/Final/one.txt")
        try write("keep", "Drafts/kept because the pattern names Old/Drafts.txt")

        let result = await run(.mirror, excludes: ["*.tmp", " node_modules/ ", "Old/Drafts", ""])

        XCTAssertEqual(result.outcome, .completed, result.message ?? "")
        XCTAssertEqual(result.progress.filesTotal, 4)
        XCTAssertEqual(result.issues, [], "leaving something out on request is not a problem to report")
        XCTAssertTrue(fm.fileExists(atPath: mirror.appendingPathComponent("app/src/main.js").path))
        XCTAssertFalse(fm.fileExists(atPath: mirror.appendingPathComponent("scratch.TMP").path))
        XCTAssertFalse(fm.fileExists(atPath: mirror.appendingPathComponent("app/node_modules").path))
        XCTAssertFalse(fm.fileExists(atPath: mirror.appendingPathComponent("Old/Drafts").path))
        XCTAssertTrue(fm.fileExists(atPath: mirror.appendingPathComponent("Old/Final/one.txt").path))
    }

    // MARK: Keep-limits

    func testSnapshotLimitKeepsTheNewestAndFreesOnlyUnsharedData() async throws {
        try write("always here", "stable.txt")
        var ids: [UUID] = []
        for round in 1...4 {
            try write("version \(round)", "changing.txt", age: Double(round) * 100)
            let result = await run(.versioned, keepSnapshots: 2)
            XCTAssertEqual(result.outcome, .completed, result.message ?? "")
            ids.append(try XCTUnwrap(result.snapshotID))
            // Snapshot times have one-second resolution; keep their order unambiguous.
            try await Task.sleep(nanoseconds: 1_100_000_000)
        }

        let left = Repository.snapshots(in: repository)
        XCTAssertEqual(left.map(\.id), [ids[3], ids[2]])
        let objects = try fm.contentsOfDirectory(atPath: repository.appendingPathComponent("objects").path)
        XCTAssertEqual(objects.count, 3, "stable.txt plus the two versions still referenced")
        for snapshot in left {
            XCTAssertTrue(try Repository.verify(snapshot, in: repository, cancel: CancelToken()).isClean)
        }
    }

    func testSnapshotLimitOfZeroKeepsEverything() async throws {
        for round in 1...3 {
            try write("version \(round)", "changing.txt", age: Double(round) * 100)
            _ = await run(.versioned)
        }
        XCTAssertEqual(Repository.snapshots(in: repository).count, 3)
    }

    func testOldReplacedVersionsAreRemovedAfterTheirLimitAndNewOnesKept() async throws {
        try write("one", "a.txt")
        _ = await run(.mirror)
        let previous = mirror.appendingPathComponent(PathSafety.previousVersionsFolder)
        let ancient = previous.appendingPathComponent("2020-01-01 00.00.00/a.txt")
        try fm.createDirectory(at: ancient.deletingLastPathComponent(), withIntermediateDirectories: true)
        try Data("ancient".utf8).write(to: ancient)
        let unrelated = previous.appendingPathComponent("not a date/keep.txt")
        try fm.createDirectory(at: unrelated.deletingLastPathComponent(), withIntermediateDirectories: true)
        try Data("mine".utf8).write(to: unrelated)

        try write("two", "a.txt", age: 100)
        let result = await run(.mirror, keepPreviousDays: 30)

        XCTAssertEqual(result.freedBytes, 7)
        XCTAssertFalse(fm.fileExists(atPath: ancient.path))
        XCTAssertTrue(fm.fileExists(atPath: unrelated.path), "only folders iFetch dated itself are ever removed")
        let versions = MirrorRestorer.versions(layout: mirrorLayout).filter { $0.date != nil }
        XCTAssertEqual(versions.count, 1, "the version replaced a moment ago stays")
        XCTAssertEqual(read(mirror.appendingPathComponent("a.txt")), "two")
    }

    func testAFailedRunNeverAppliesKeepLimits() async throws {
        try write("one", "a.txt")
        _ = await run(.mirror)
        let ancient = mirror.appendingPathComponent(PathSafety.previousVersionsFolder).appendingPathComponent("2020-01-01 00.00.00/a.txt")
        try fm.createDirectory(at: ancient.deletingLastPathComponent(), withIntermediateDirectories: true)
        try Data("ancient".utf8).write(to: ancient)
        try fm.removeItem(at: source)

        let result = await run(.mirror, keepPreviousDays: 30)

        XCTAssertEqual(result.outcome, .failed)
        XCTAssertTrue(fm.fileExists(atPath: ancient.path))
    }

    func testATouchedButIdenticalFileIsNotKeptAsAPreviousVersion() async throws {
        try write("same", "a.txt")
        _ = await run(.mirror)
        try write("same", "a.txt", age: 500)

        let result = await run(.mirror)

        XCTAssertEqual(result.progress.copiedFiles, 1)
        XCTAssertEqual(MirrorRestorer.versions(layout: mirrorLayout), [])
    }

    // MARK: Getting a plain copy back

    func testPlainCopyRestoresIntoANewFolderWithoutBookkeeping() async throws {
        try write("hello", "a.txt")
        try write("deep", "x/y/z.txt")
        try fm.createDirectory(at: source.appendingPathComponent("Empty"), withIntermediateDirectories: true)
        _ = await run(.mirror)
        try write("hello again", "a.txt", age: 100)
        _ = await run(.mirror)
        let out = base.appendingPathComponent("Out", isDirectory: true)
        try fm.createDirectory(at: out, withIntermediateDirectories: true)

        let restored = try MirrorRestorer.restore(layout: mirrorLayout, version: nil, into: out, cancel: CancelToken())

        XCTAssertTrue(restored.report.isClean)
        XCTAssertEqual(restored.report.checked, 2)
        XCTAssertEqual(read(restored.folder.appendingPathComponent("a.txt")), "hello again")
        XCTAssertEqual(read(restored.folder.appendingPathComponent("x/y/z.txt")), "deep")
        XCTAssertTrue(fm.fileExists(atPath: restored.folder.appendingPathComponent("Empty").path))
        XCTAssertFalse(fm.fileExists(atPath: restored.folder.appendingPathComponent(".ifetch").path))
        XCTAssertFalse(fm.fileExists(atPath: restored.folder.appendingPathComponent(PathSafety.previousVersionsFolder).path))
    }

    func testAReplacedVersionCanBeRestoredByItsDate() async throws {
        try write("first words", "a.txt")
        _ = await run(.mirror)
        try write("second words", "a.txt", age: 100)
        _ = await run(.mirror)
        let version = try XCTUnwrap(MirrorRestorer.versions(layout: mirrorLayout).first)
        XCTAssertNotNil(version.date)

        let restored = try MirrorRestorer.restore(layout: mirrorLayout, version: version.id, into: base, cancel: CancelToken())

        XCTAssertEqual(read(restored.folder.appendingPathComponent("a.txt")), "first words")
        XCTAssertTrue(restored.folder.lastPathComponent.contains("as of"))
    }

    func testRestoreReportsACopyThatWasDamagedOnTheDrive() async throws {
        try write("precious", "a.txt")
        _ = await run(.mirror)
        try Data("corrupt!".utf8).write(to: mirror.appendingPathComponent("a.txt"))

        let restored = try MirrorRestorer.restore(layout: mirrorLayout, version: nil, into: base, cancel: CancelToken())

        XCTAssertEqual(restored.report.issues.map(\.path), ["a.txt"])
    }

    func testRestoreRefusesAVersionNameThatPointsElsewhere() async throws {
        try write("a", "a.txt")
        _ = await run(.mirror)
        XCTAssertThrowsError(try MirrorRestorer.restore(layout: mirrorLayout, version: "../..", into: base, cancel: CancelToken()))
    }

    // MARK: Storage figures

    func testStorageReportForAPlainCopy() async throws {
        try write("12345", "a.txt")
        _ = await run(.mirror)
        try write("1234567", "a.txt", age: 100)
        _ = await run(.mirror)

        let report = Storage.report(layout: mirrorLayout, source: "Documents")

        XCTAssertEqual(report.files, 1)
        XCTAssertEqual(report.backupBytes, 7)
        XCTAssertEqual(report.previousVersions, 1)
        XCTAssertEqual(report.previousBytes, 5)
    }

    func testStorageReportShowsWhatDeduplicationSaved() async throws {
        try write("identical contents", "one.txt")
        try write("identical contents", "two.txt")
        _ = await run(.versioned)

        let layout = BackupLayout(mode: .versioned, destination: destination, folderName: "Documents")
        let report = Storage.report(layout: layout, source: "Documents")

        XCTAssertEqual(report.snapshots, 1)
        XCTAssertEqual(report.logicalBytes, 36)
        XCTAssertEqual(report.backupBytes, 18)
        XCTAssertEqual(report.savedByDeduplication, 18)
    }

    // MARK: Conditions, photos naming, log

    func testConditionsHoldBackOnlyWhatTheyShould() {
        XCTAssertNil(Conditions.unmet(wifiOnly: false, chargingOnly: false, expensive: true, battery: .unplugged))
        XCTAssertNotNil(Conditions.unmet(wifiOnly: true, chargingOnly: false, expensive: true, battery: .charging))
        XCTAssertNil(Conditions.unmet(wifiOnly: true, chargingOnly: false, expensive: false, battery: .unplugged))
        XCTAssertNotNil(Conditions.unmet(wifiOnly: false, chargingOnly: true, expensive: false, battery: .unplugged))
        XCTAssertNil(Conditions.unmet(wifiOnly: false, chargingOnly: true, expensive: false, battery: .full))
        XCTAssertNil(Conditions.unmet(wifiOnly: false, chargingOnly: true, expensive: false, battery: .unknown))
    }

    func testPhotosAreFiledByMonthWithStableNames() {
        var calendar = Calendar(identifier: .gregorian)
        calendar.timeZone = TimeZone(identifier: "UTC")!
        XCTAssertEqual(PhotoLibrary.folder(for: Date(timeIntervalSince1970: 1_796_083_200), calendar: calendar), "2026/2026-12")
        XCTAssertEqual(PhotoLibrary.folder(for: nil), "Undated")
        XCTAssertEqual(PhotoLibrary.fileName(original: "IMG_0001.HEIC", resource: "IMG_0001.HEIC", suffix: ""), "IMG_0001.HEIC")
        XCTAssertEqual(PhotoLibrary.fileName(original: "IMG_0001.HEIC", resource: "FullSizeRender.jpg", suffix: " (edited)"), "IMG_0001 (edited).jpg")

        let named = PhotoLibrary.resolveClashes([("2026/2026-12/IMG_1.JPG", "AAAAAAAA-1/L0/001"), ("2026/2026-12/img_1.jpg", "BBBBBBBB-2/L0/001"),
                                                 ("2026/2026-12/IMG_2.JPG", "CCCCCCCC-3/L0/001")])
        XCTAssertEqual(named, ["2026/2026-12/IMG_1 (AAAAAAAA).JPG", "2026/2026-12/img_1 (BBBBBBBB).jpg", "2026/2026-12/IMG_2.JPG"])
        let reversed = PhotoLibrary.resolveClashes([("2026/2026-12/img_1.jpg", "BBBBBBBB-2/L0/001"), ("2026/2026-12/IMG_1.JPG", "AAAAAAAA-1/L0/001")])
        XCTAssertEqual(Set(reversed), Set(named.prefix(2)), "names must not depend on listing order")
    }

    func testLogKeepsItsNewestLinesWithinALimit() throws {
        let saved = Log.url
        defer { Log.url = saved }
        Log.url = base.appendingPathComponent("log/diagnostics.log")
        for index in 0..<6000 { Log.write("line \(index) " + String(repeating: "x", count: 80)) }
        Log.flush()

        let text = try String(contentsOf: Log.url, encoding: .utf8)

        XCTAssertLessThan(text.utf8.count, Log.limit + 200)
        XCTAssertTrue(text.contains("line 5999 "))
        XCTAssertFalse(text.contains(" line 0 "))
        XCTAssertTrue(text.split(separator: "\n").allSatisfy { $0.contains(" line ") }, "no line cut in half")
    }
}
