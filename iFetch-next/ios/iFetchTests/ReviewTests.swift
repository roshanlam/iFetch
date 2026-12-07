import XCTest
@testable import iFetch

/// One test per problem found in the December 2026 review of the backup core.
final class ReviewTests: XCTestCase {
    var base: URL!
    var source: URL!
    var destination: URL!
    let fm = FileManager.default
    let planID = UUID()

    override func setUpWithError() throws {
        base = fm.temporaryDirectory.appendingPathComponent("ifetch-review-" + UUID().uuidString, isDirectory: true)
        source = base.appendingPathComponent("Documents", isDirectory: true)
        destination = base.appendingPathComponent("Drive", isDirectory: true)
        try fm.createDirectory(at: source, withIntermediateDirectories: true)
        try fm.createDirectory(at: destination, withIntermediateDirectories: true)
    }

    override func tearDownWithError() throws {
        try? fm.setAttributes([.posixPermissions: 0o755], ofItemAtPath: source.appendingPathComponent("Locked").path)
        try? fm.removeItem(at: base)
    }

    @discardableResult
    func write(_ text: String, _ path: String, age: TimeInterval = 0) throws -> URL {
        let url = source.appendingPathComponent(path)
        try fm.createDirectory(at: url.deletingLastPathComponent(), withIntermediateDirectories: true)
        try Data(text.utf8).write(to: url)
        try fm.setAttributes([.modificationDate: Date().addingTimeInterval(age)], ofItemAtPath: url.path)
        return url
    }

    func run(_ mode: BackupMode = .versioned, plan: UUID? = nil, keepSnapshots: Int = 0) async -> RunResult {
        let request = RunRequest(planID: plan ?? planID, name: "Documents", folderName: "Documents", source: source, destination: destination,
                                 mode: mode, keepReplaced: true, selection: [], keepSnapshots: keepSnapshots)
        return await BackupEngine.run(request, cancel: CancelToken(), box: ProgressBox())
    }

    var repository: URL { destination.appendingPathComponent("iFetchRepository") }
    var snapshotsFolder: URL { repository.appendingPathComponent("snapshots") }
    func objectCount() throws -> Int { try fm.contentsOfDirectory(atPath: repository.appendingPathComponent("objects").path).count }
    func nextSecond() async throws { try await Task.sleep(nanoseconds: 1_100_000_000) }

    // 1. Deleting must not trust a list that silently left a snapshot out.

    func testNothingIsDeletedWhileAnySnapshotCannotBeRead() async throws {
        try write("one", "a.txt")
        _ = await run()
        try await nextSecond()
        try write("two", "a.txt", age: 100)
        _ = await run()
        let all = Repository.snapshots(in: repository)
        XCTAssertEqual(all.count, 2)
        // The older snapshot's manifest becomes unreadable (damaged, half-synced, a newer format).
        let older = try XCTUnwrap(all.last)
        try Data("{ damaged".utf8).write(to: snapshotsFolder.appendingPathComponent(older.id.uuidString.lowercased() + ".json"))
        let before = try objectCount()

        XCTAssertThrowsError(try Repository.delete(all[0], in: repository)) { error in
            XCTAssertEqual(error as? BackupError, .unreadableSnapshots(1))
        }
        XCTAssertEqual(try objectCount(), before)
        XCTAssertEqual(Repository.snapshots(in: repository).count, 1, "the readable snapshot is still there")

        // And the automatic limit is held back by the same rule.
        try write("three", "a.txt", age: 200)
        let result = await run(keepSnapshots: 1)
        XCTAssertEqual(result.freedBytes, 0)
        XCTAssertEqual(try objectCount(), before + 1)
    }

    func testAStrayFileInTheSnapshotsFolderAlsoBlocksDeletion() async throws {
        try write("one", "a.txt")
        _ = await run()
        let snapshot = try XCTUnwrap(Repository.snapshots(in: repository).first)
        try Data().write(to: snapshotsFolder.appendingPathComponent(".\(UUID().uuidString.lowercased()).json.icloud"))
        XCTAssertThrowsError(try Repository.delete(snapshot, in: repository))
        try Data().write(to: snapshotsFolder.appendingPathComponent(".DS_Store"))
        XCTAssertEqual(Repository.unreadableManifests(in: repository), 1, "Finder clutter is not a snapshot")
    }

    // 2. A backup that could not read everything must not discard older ones.

    func testAnIncompleteRunNeverTriggersTheKeepLimit() async throws {
        try XCTSkipIf(getuid() == 0, "permissions do not bind root")
        try write("precious", "Locked/only copy.txt")
        try write("one", "a.txt")
        let first = await run(keepSnapshots: 1)
        XCTAssertEqual(first.outcome, .completed)
        try await nextSecond()

        try fm.setAttributes([.posixPermissions: 0], ofItemAtPath: source.appendingPathComponent("Locked").path)
        try write("two", "a.txt", age: 100)
        let second = await run(keepSnapshots: 1)

        XCTAssertEqual(second.outcome, .completedWithIssues)
        XCTAssertEqual(second.freedBytes, 0)
        let snapshots = Repository.snapshots(in: repository)
        XCTAssertEqual(snapshots.count, 2, "the complete snapshot must survive an incomplete run")
        let complete = try XCTUnwrap(snapshots.first { $0.partial != true })
        XCTAssertTrue(complete.files.contains { $0.path == "Locked/only copy.txt" })
        XCTAssertTrue(try Repository.verify(complete, in: repository, cancel: CancelToken()).isClean)

        // Once the folder is readable again, the limit keeps the newest complete snapshot.
        try fm.setAttributes([.posixPermissions: 0o755], ofItemAtPath: source.appendingPathComponent("Locked").path)
        try await nextSecond()
        try write("three", "a.txt", age: 200)
        let third = await run(keepSnapshots: 1)
        XCTAssertEqual(third.outcome, .completed)
        let left = Repository.snapshots(in: repository)
        XCTAssertEqual(left.count, 1)
        XCTAssertTrue(left[0].files.contains { $0.path == "Locked/only copy.txt" })
        XCTAssertTrue(try Repository.verify(left[0], in: repository, cancel: CancelToken()).isClean)
    }

    // 3. A backup must not start while a snapshot is being deleted.

    @MainActor
    func testABackupWillNotStartDuringADeleteVerifyOrRestore() async throws {
        try write(String(repeating: "x", count: 200_000), "a.txt")
        let model = AppModel(store: Store(directory: base.appendingPathComponent("store")), defaults: try XCTUnwrap(UserDefaults(suiteName: base.lastPathComponent)))
        let plan = model.addPlan(name: "Documents", source: try Bookmarks.make(for: source), destination: try Bookmarks.make(for: destination),
                                 destinationName: "Drive", mode: .versioned, keepReplaced: true, selection: [])
        model.start(plan.id)
        while model.isRunning { try await Task.sleep(nanoseconds: 20_000_000) }
        let found = await model.snapshots(for: plan)
        let snapshot = try XCTUnwrap(found.first)

        async let verifying = model.verify(plan, snapshot: snapshot)
        while model.activity == nil { await Task.yield() }
        model.start(plan.id, force: true)

        XCTAssertFalse(model.isRunning)
        XCTAssertTrue(model.queued.isEmpty)
        XCTAssertNotNil(model.alert)
        _ = try await verifying
    }

    // 4. Another device with a same-named folder shares the repository.

    func testTheKeepLimitNeverTouchesAnotherDevicesSnapshots() async throws {
        let otherPhone = UUID()
        try write("theirs 1", "a.txt")
        _ = await run(plan: otherPhone)
        try await nextSecond()
        try write("theirs 2", "a.txt", age: 100)
        _ = await run(plan: otherPhone)
        try await nextSecond()
        // A snapshot from a tool that records no origin (the Python CLI).
        let foreign = PortableManifest(version: 1, id: UUID(), createdAt: "2020-01-01T00:00:00Z", source: "Documents", files: [], directories: [])
        try Repository.write(foreign, in: repository, cipher: nil)

        for round in 1...3 {
            try write("mine \(round)", "a.txt", age: Double(200 + round * 100))
            _ = await run(keepSnapshots: 1)
            try await nextSecond()
        }

        let all = Repository.snapshots(in: repository)
        XCTAssertEqual(all.filter { $0.origin == otherPhone.uuidString.lowercased() }.count, 2)
        XCTAssertEqual(all.filter { $0.origin == planID.uuidString.lowercased() }.count, 1)
        XCTAssertTrue(all.contains { $0.id == foreign.id })
        for snapshot in all { XCTAssertTrue(try Repository.verify(snapshot, in: repository, cancel: CancelToken()).isClean) }
    }

    func testTwoPlansWithTheSameFolderNameKeepSeparateCaches() async throws {
        try write("one", "a.txt")
        _ = await run()
        _ = await run(plan: UUID())
        let caches = try fm.contentsOfDirectory(atPath: repository.appendingPathComponent("state").path)
        XCTAssertEqual(caches.count, 2)
    }

    // 5. Another device may be mid-backup in the same repository.

    func testARunLeavesAnotherDevicesTemporaryFilesAlone() async throws {
        try write("one", "a.txt")
        let theirs = repository.appendingPathComponent("tmp/\(UUID().uuidString)/in-flight.partial")
        try fm.createDirectory(at: theirs.deletingLastPathComponent(), withIntermediateDirectories: true)
        try Data("half a file".utf8).write(to: theirs)
        let abandoned = repository.appendingPathComponent("tmp/\(UUID().uuidString)")
        try fm.createDirectory(at: abandoned, withIntermediateDirectories: true)
        try fm.setAttributes([.modificationDate: Date().addingTimeInterval(-3 * 86_400)], ofItemAtPath: abandoned.path)

        let result = await run()

        XCTAssertEqual(result.outcome, .completed)
        XCTAssertTrue(fm.fileExists(atPath: theirs.path), "a file another run is writing must survive")
        XCTAssertFalse(fm.fileExists(atPath: abandoned.path), "leftovers days old are swept")
        XCTAssertEqual(try fm.contentsOfDirectory(atPath: repository.appendingPathComponent("tmp").path).count, 1, "this run's own folder is gone")
    }

    // 6. Two names that the destination cannot tell apart.

    func testNamesTheDestinationCannotTellApartAreFound() {
        let paths = ["Docs/Report:1.txt", "Docs/Report_1.txt", "Docs/What?.pdf", "Docs/What_.pdf", "Docs/fine.txt", "Other/Report_1.txt"]

        let onExFAT = RunContext.nameClashes(paths, stored: PathSafety.sanitizedRelative, foldsCase: true)
        XCTAssertEqual(onExFAT, ["Docs/Report_1.txt": "Docs/Report:1.txt", "Docs/What_.pdf": "Docs/What?.pdf"])

        let cased = ["Notes/Report.txt", "Notes/report.txt", "notes/other.txt"]
        XCTAssertEqual(RunContext.nameClashes(cased, stored: { $0 }, foldsCase: true), ["Notes/report.txt": "Notes/Report.txt"])
        XCTAssertEqual(RunContext.nameClashes(cased, stored: { $0 }, foldsCase: false), [:], "a volume that tells them apart keeps both")
    }

    func testAnOrdinaryBackupHasNoClashesAndLosesNothing() async throws {
        try write("a", "Notes/Report.txt")
        try write("b", "Notes/Report 2.txt")
        let result = await run(.mirror)
        XCTAssertEqual(result.outcome, .completed)
        XCTAssertEqual(result.progress.copiedFiles, 2)
    }

    func testCaseProbeAgreesWithTheVolume() throws {
        let probe = destination.appendingPathComponent("Probe.txt")
        try Data().write(to: probe)
        XCTAssertEqual(FileIO.isCaseInsensitive(in: destination), fm.fileExists(atPath: destination.appendingPathComponent("probe.txt").path))
        XCTAssertEqual(try fm.contentsOfDirectory(atPath: destination.path), ["Probe.txt"], "the probe cleans up after itself")
    }

    // 10. A damaged or hostile key file.

    func testAKeyFileWithAnAbsurdWorkFactorIsRefusedNotObeyed() throws {
        let root = destination.appendingPathComponent(Cipher.folderName)
        _ = try Cipher.open(repository: root, passphrase: "correct horse", create: true, iterations: 1000)
        let url = root.appendingPathComponent("key.json")
        let good = try FileIO.readJSON(Cipher.KeyFile.self, from: url)
        for bad in [-1, 0, 10_000_001, 4_294_967_296, Int.max] {
            var file = good
            file.iterations = bad
            try FileIO.writeJSON(file, to: url)
            XCTAssertThrowsError(try Cipher.open(repository: root, passphrase: "a different passphrase \(bad)", create: false), "\(bad)") { error in
                XCTAssertEqual(error as? BackupError, .integrity("key.json"))
            }
        }
    }

    // A name with a backslash is legal on iOS and must round-trip.

    func testAFileNameWithABackslashIsBackedUpAndRestored() async throws {
        try write("x", "notes\\draft.txt")
        let result = await run()
        XCTAssertEqual(result.outcome, .completed, result.message ?? "")
        let snapshot = try XCTUnwrap(Repository.snapshots(in: repository).first)
        XCTAssertEqual(snapshot.files.map(\.path), ["notes\\draft.txt"])
        let restored = try Repository.restore(snapshot, from: repository, into: base, cancel: CancelToken())
        XCTAssertTrue(restored.report.isClean)
    }
}
