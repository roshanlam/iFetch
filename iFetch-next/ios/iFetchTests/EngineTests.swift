import XCTest
@testable import iFetch

final class EngineTests: XCTestCase {
    var base: URL!
    var source: URL!
    var destination: URL!
    let fm = FileManager.default
    /// One plan for the whole test, as in the app: snapshots remember who wrote them.
    let planID = UUID()

    override func setUpWithError() throws {
        base = fm.temporaryDirectory.appendingPathComponent("ifetch-tests-" + UUID().uuidString, isDirectory: true)
        source = base.appendingPathComponent("Documents", isDirectory: true)
        destination = base.appendingPathComponent("Drive", isDirectory: true)
        try fm.createDirectory(at: source, withIntermediateDirectories: true)
        try fm.createDirectory(at: destination, withIntermediateDirectories: true)
    }

    override func tearDownWithError() throws { try? fm.removeItem(at: base) }

    // MARK: Helpers

    @discardableResult
    func write(_ text: String, _ path: String, in root: URL? = nil) throws -> URL {
        let url = (root ?? source).appendingPathComponent(path)
        try fm.createDirectory(at: url.deletingLastPathComponent(), withIntermediateDirectories: true)
        try Data(text.utf8).write(to: url)
        return url
    }

    func read(_ url: URL) -> String? { (try? Data(contentsOf: url)).map { String(decoding: $0, as: UTF8.self) } }

    func request(_ mode: BackupMode, keepReplaced: Bool = true, selection: [String] = []) -> RunRequest {
        RunRequest(planID: planID, name: "Documents", folderName: "Documents", source: source, destination: destination,
                   mode: mode, keepReplaced: keepReplaced, selection: selection)
    }

    func run(_ mode: BackupMode, keepReplaced: Bool = true, selection: [String] = [], cancel: CancelToken = CancelToken()) async -> RunResult {
        await BackupEngine.run(request(mode, keepReplaced: keepReplaced, selection: selection), cancel: cancel, box: ProgressBox())
    }

    var mirror: URL { destination.appendingPathComponent("Documents") }
    var repository: URL { destination.appendingPathComponent("iFetchRepository") }

    /// Rewrites a file with new contents and a clearly different timestamp.
    func modify(_ path: String, _ text: String) throws {
        let url = try write(text, path)
        try fm.setAttributes([.modificationDate: Date().addingTimeInterval(120)], ofItemAtPath: url.path)
    }

    // MARK: Plain copy

    func testMirrorCopiesTreeAsOrdinaryFiles() async throws {
        try write("hello", "a.txt")
        try write("nested", "Projects/2026/plan.md")
        try fm.createDirectory(at: source.appendingPathComponent("Empty"), withIntermediateDirectories: true)

        let result = await run(.mirror)

        XCTAssertEqual(result.outcome, .completed, result.message ?? "")
        XCTAssertEqual(read(mirror.appendingPathComponent("a.txt")), "hello")
        XCTAssertEqual(read(mirror.appendingPathComponent("Projects/2026/plan.md")), "nested")
        var isDirectory: ObjCBool = false
        XCTAssertTrue(fm.fileExists(atPath: mirror.appendingPathComponent("Empty").path, isDirectory: &isDirectory) && isDirectory.boolValue)
        XCTAssertEqual(result.progress.copiedFiles, 2)
        XCTAssertEqual(result.progress.bytesDone, result.progress.bytesTotal)
        XCTAssertFalse(fm.fileExists(atPath: mirror.appendingPathComponent(".ifetch/tmp").path), "temporary files must not be left behind")
    }

    func testSecondRunCopiesNothing() async throws {
        try write("hello", "a.txt")
        try write("world", "b/c.txt")
        _ = await run(.mirror)

        let again = await run(.mirror)

        XCTAssertEqual(again.outcome, .completed)
        XCTAssertEqual(again.progress.copiedFiles, 0)
        XCTAssertEqual(again.progress.unchanged, 2)
    }

    func testChangedFileIsReplacedAndOldVersionKept() async throws {
        try write("first", "notes.txt")
        _ = await run(.mirror)
        try modify("notes.txt", "second draft")

        let result = await run(.mirror)

        XCTAssertEqual(result.progress.copiedFiles, 1)
        XCTAssertEqual(read(mirror.appendingPathComponent("notes.txt")), "second draft")
        let kept = mirror.appendingPathComponent(PathSafety.previousVersionsFolder)
        let stamps = try fm.contentsOfDirectory(atPath: kept.path)
        XCTAssertEqual(stamps.count, 1)
        XCTAssertEqual(read(kept.appendingPathComponent(stamps[0]).appendingPathComponent("notes.txt")), "first")
    }

    func testChangedFileIsOverwrittenWhenVersionsAreOff() async throws {
        try write("first", "notes.txt")
        _ = await run(.mirror, keepReplaced: false)
        try modify("notes.txt", "second")

        _ = await run(.mirror, keepReplaced: false)

        XCTAssertEqual(read(mirror.appendingPathComponent("notes.txt")), "second")
        XCTAssertFalse(fm.fileExists(atPath: mirror.appendingPathComponent(PathSafety.previousVersionsFolder).path))
    }

    func testNothingIsDeletedFromBackupWhenSourceFileDisappears() async throws {
        let doomed = try write("keep me", "old.txt")
        try write("x", "other.txt")
        _ = await run(.mirror)
        try fm.removeItem(at: doomed)

        let result = await run(.mirror)

        XCTAssertEqual(result.outcome, .completed)
        XCTAssertEqual(read(mirror.appendingPathComponent("old.txt")), "keep me")
    }

    func testFileDeletedFromBackupIsCopiedAgain() async throws {
        try write("hello", "a.txt")
        _ = await run(.mirror)
        try fm.removeItem(at: mirror.appendingPathComponent("a.txt"))

        let result = await run(.mirror)

        XCTAssertEqual(result.progress.copiedFiles, 1)
        XCTAssertEqual(read(mirror.appendingPathComponent("a.txt")), "hello")
    }

    func testSelectionLimitsWhatIsCopied() async throws {
        try write("1", "Keep/a.txt")
        try write("2", "Keep/deep/b.txt")
        try write("3", "Skip/c.txt")
        try write("4", "single.txt")
        try write("5", "KeepNot/d.txt")

        let result = await run(.mirror, selection: ["Keep", "single.txt"])

        XCTAssertEqual(result.progress.copiedFiles, 3)
        XCTAssertNotNil(read(mirror.appendingPathComponent("Keep/deep/b.txt")))
        XCTAssertNotNil(read(mirror.appendingPathComponent("single.txt")))
        XCTAssertFalse(fm.fileExists(atPath: mirror.appendingPathComponent("Skip").path))
        XCTAssertFalse(fm.fileExists(atPath: mirror.appendingPathComponent("KeepNot").path), "a selection must not match by name prefix")
    }

    func testLinksAndSystemClutterAreSkippedWithoutFailingTheRun() async throws {
        try write("real", "real.txt")
        try write("junk", ".DS_Store")
        try write("trashed", ".Trash/deleted.txt")
        try fm.createSymbolicLink(at: source.appendingPathComponent("link.txt"), withDestinationURL: source.appendingPathComponent("real.txt"))

        let result = await run(.mirror)

        XCTAssertEqual(result.outcome, .completedWithIssues)
        XCTAssertEqual(result.issues.map(\.path), ["link.txt"])
        XCTAssertEqual(result.progress.copiedFiles, 1)
        XCTAssertFalse(fm.fileExists(atPath: mirror.appendingPathComponent(".Trash").path))
        XCTAssertFalse(fm.fileExists(atPath: mirror.appendingPathComponent(".DS_Store").path))
    }

    func testDestinationInsideSourceIsRefused() async throws {
        try write("x", "a.txt")
        let inner = source.appendingPathComponent("Backups")
        try fm.createDirectory(at: inner, withIntermediateDirectories: true)
        let bad = RunRequest(planID: UUID(), name: "Documents", folderName: "Documents", source: source, destination: inner,
                             mode: .mirror, keepReplaced: true, selection: [])

        let result = await BackupEngine.run(bad, cancel: CancelToken(), box: ProgressBox())

        XCTAssertEqual(result.outcome, .failed)
        XCTAssertEqual(result.message, BackupError.overlapping.errorDescription)
    }

    func testMissingDestinationFailsClearly() async throws {
        try write("x", "a.txt")
        try fm.removeItem(at: destination)

        let result = await run(.mirror)

        XCTAssertEqual(result.outcome, .failed)
        XCTAssertEqual(result.message, BackupError.destinationUnavailable.errorDescription)
    }

    func testPausedRunResumesWithoutRecopying() async throws {
        for i in 0..<40 { try write(String(repeating: "x", count: 2000) + "\(i)", String(format: "f%02d.txt", i)) }
        let cancel = CancelToken()
        let box = ProgressBox()
        let watcher = Task {
            while box.snapshot.copiedFiles < 5 { try? await Task.sleep(nanoseconds: 200_000) }
            cancel.cancel()
        }
        let first = await BackupEngine.run(request(.mirror), cancel: cancel, box: box, workers: 1)
        await watcher.value

        XCTAssertEqual(first.outcome, .paused)
        XCTAssertLessThan(first.progress.copiedFiles, 40)
        let alreadyCopied = first.progress.copiedFiles

        let second = await run(.mirror)

        XCTAssertEqual(second.outcome, .completed)
        XCTAssertEqual(second.progress.unchanged, alreadyCopied)
        XCTAssertEqual(second.progress.copiedFiles, 40 - alreadyCopied)
        XCTAssertEqual(try fm.contentsOfDirectory(atPath: mirror.path).filter { $0.hasSuffix(".txt") }.count, 40)
    }

    func testUnreadableFileIsReportedAndTheRestStillBacksUp() async throws {
        try write("fine", "ok.txt")
        let locked = try write("secret", "locked.txt")
        try fm.setAttributes([.posixPermissions: 0o000], ofItemAtPath: locked.path)
        defer { try? fm.setAttributes([.posixPermissions: 0o644], ofItemAtPath: locked.path) }

        let result = await run(.mirror)

        XCTAssertEqual(result.outcome, .completedWithIssues)
        XCTAssertEqual(result.issues.map(\.path), ["locked.txt"])
        XCTAssertEqual(read(mirror.appendingPathComponent("ok.txt")), "fine")
        XCTAssertEqual(result.progress.filesDone, 2)
    }

    func testMirrorVerifyDetectsDamageAndLoss() async throws {
        try write("precious", "photo.raw")
        try write("other", "other.txt")
        try write("third", "third.txt")
        _ = await run(.mirror)
        let layout = BackupLayout(mode: .mirror, destination: destination, folderName: "Documents")
        XCTAssertTrue(try MirrorVerifier.verify(layout: layout, cancel: CancelToken()).isClean)

        // Same size, different bytes: exactly what a failing drive produces.
        try Data("precioux".utf8).write(to: mirror.appendingPathComponent("photo.raw"))
        try fm.removeItem(at: mirror.appendingPathComponent("third.txt"))
        let report = try MirrorVerifier.verify(layout: layout, cancel: CancelToken())

        XCTAssertEqual(report.checked, 3)
        XCTAssertEqual(Set(report.issues.map(\.path)), ["photo.raw", "third.txt"])
    }

    // MARK: Snapshots

    func testSnapshotStoresIdenticalContentOnce() async throws {
        try write("same bytes", "a.txt")
        try write("same bytes", "copy/b.txt")
        try write("different", "c.txt")

        let result = await run(.versioned)

        XCTAssertEqual(result.outcome, .completed, result.message ?? "")
        XCTAssertEqual(try fm.contentsOfDirectory(atPath: repository.appendingPathComponent("objects").path).count, 2)
        let snapshots = Repository.snapshots(in: repository)
        XCTAssertEqual(snapshots.count, 1)
        XCTAssertEqual(snapshots[0].id, result.snapshotID)
        XCTAssertEqual(snapshots[0].files.map(\.path), ["a.txt", "c.txt", "copy/b.txt"])
        XCTAssertEqual(snapshots[0].directories, ["copy"])
        XCTAssertNil(snapshots[0].partial)
        XCTAssertFalse(fm.fileExists(atPath: repository.appendingPathComponent("tmp").path))
    }

    func testUnchangedSourceDoesNotCreateAnotherSnapshot() async throws {
        try write("one", "a.txt")
        let first = await run(.versioned)

        let second = await run(.versioned)

        XCTAssertEqual(second.snapshotID, first.snapshotID)
        XCTAssertEqual(Repository.snapshots(in: repository).count, 1)
    }

    func testEachChangeIsRestorableFromItsOwnSnapshot() async throws {
        try write("version one", "report.txt")
        try write("stable", "keep.txt")
        let first = await run(.versioned)
        try modify("report.txt", "version two")
        let second = await run(.versioned)
        XCTAssertNotEqual(first.snapshotID, second.snapshotID)
        XCTAssertEqual(second.progress.copiedFiles, 1)

        let snapshots = Repository.snapshots(in: repository)
        let old = try XCTUnwrap(snapshots.first { $0.id == first.snapshotID })
        let target = base.appendingPathComponent("Restored")
        try fm.createDirectory(at: target, withIntermediateDirectories: true)
        let restored = try Repository.restore(old, from: repository, into: target, cancel: CancelToken())

        XCTAssertTrue(restored.report.isClean)
        XCTAssertEqual(read(restored.folder.appendingPathComponent("report.txt")), "version one")
        XCTAssertEqual(read(restored.folder.appendingPathComponent("keep.txt")), "stable")
        XCTAssertEqual(read(source.appendingPathComponent("report.txt")), "version two", "restore must not touch the source")
    }

    func testVerifyFindsDamagedObject() async throws {
        try write("important", "a.txt")
        try write("fine", "b.txt")
        _ = await run(.versioned)
        let snapshot = try XCTUnwrap(Repository.snapshots(in: repository).first)
        XCTAssertTrue(try Repository.verify(snapshot, in: repository, cancel: CancelToken()).isClean)

        let entry = try XCTUnwrap(snapshot.files.first { $0.path == "a.txt" })
        try Data("importanX".utf8).write(to: repository.appendingPathComponent("objects").appendingPathComponent(entry.sha256))
        let report = try Repository.verify(snapshot, in: repository, cancel: CancelToken())

        XCTAssertEqual(report.issues.map(\.path), ["a.txt"])
    }

    func testDamagedObjectIsNotRestoredAsIfItWereGood() async throws {
        try write("important", "a.txt")
        _ = await run(.versioned)
        let snapshot = try XCTUnwrap(Repository.snapshots(in: repository).first)
        try Data("importanX".utf8).write(to: repository.appendingPathComponent("objects").appendingPathComponent(snapshot.files[0].sha256))
        let target = base.appendingPathComponent("Restored")
        try fm.createDirectory(at: target, withIntermediateDirectories: true)

        let restored = try Repository.restore(snapshot, from: repository, into: target, cancel: CancelToken())

        XCTAssertEqual(restored.report.issues.map(\.path), ["a.txt"])
        XCTAssertFalse(fm.fileExists(atPath: restored.folder.appendingPathComponent("a.txt").path))
    }

    func testDeletingSnapshotKeepsDataOtherSnapshotsNeed() async throws {
        try write("shared", "shared.txt")
        try write("only in first", "temp.txt")
        let first = await run(.versioned)
        try fm.removeItem(at: source.appendingPathComponent("temp.txt"))
        try write("new", "new.txt")
        _ = await run(.versioned)
        var snapshots = Repository.snapshots(in: repository)
        XCTAssertEqual(snapshots.count, 2)
        let old = try XCTUnwrap(snapshots.first { $0.id == first.snapshotID })
        XCTAssertEqual(Repository.reclaimable(old, among: snapshots), Int64("only in first".utf8.count))

        let freed = try Repository.delete(old, in: repository)

        XCTAssertEqual(freed, Int64("only in first".utf8.count))
        snapshots = Repository.snapshots(in: repository)
        XCTAssertEqual(snapshots.count, 1)
        XCTAssertTrue(try Repository.verify(snapshots[0], in: repository, cancel: CancelToken()).isClean)
    }

    func testSnapshotIsMarkedPartialWhenAFileCouldNotBeRead() async throws {
        try write("fine", "ok.txt")
        let locked = try write("secret", "locked.txt")
        try fm.setAttributes([.posixPermissions: 0o000], ofItemAtPath: locked.path)
        defer { try? fm.setAttributes([.posixPermissions: 0o644], ofItemAtPath: locked.path) }

        let result = await run(.versioned)

        XCTAssertEqual(result.outcome, .completedWithIssues)
        let snapshot = try XCTUnwrap(Repository.snapshots(in: repository).first)
        XCTAssertEqual(snapshot.partial, true)
        XCTAssertEqual(snapshot.files.map(\.path), ["ok.txt"])
    }

    func testManifestWithEscapingPathCannotWriteOutsideRestoreFolder() throws {
        try fm.createDirectory(at: repository.appendingPathComponent("objects"), withIntermediateDirectories: true)
        let hash = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08" // sha256("test")
        try Data("test".utf8).write(to: repository.appendingPathComponent("objects").appendingPathComponent(hash))
        let hostile = PortableManifest(version: 1, id: UUID(), createdAt: "2026-12-01T00:00:00Z", source: "x",
                                       files: [Entry(path: "../escaped.txt", sha256: hash, bytes: 4), Entry(path: "ok.txt", sha256: hash, bytes: 4)],
                                       directories: [], partial: nil)
        let target = base.appendingPathComponent("Restored")
        try fm.createDirectory(at: target, withIntermediateDirectories: true)

        let restored = try Repository.restore(hostile, from: repository, into: target, cancel: CancelToken())

        XCTAssertEqual(restored.report.issues.map(\.path), ["../escaped.txt"])
        XCTAssertFalse(fm.fileExists(atPath: target.appendingPathComponent("escaped.txt").path))
        XCTAssertEqual(read(restored.folder.appendingPathComponent("ok.txt")), "test")
    }

    /// Leaves a repository at a known place so the Python tool can be run against it.
    func testExportRepositoryForPythonInterop() async throws {
        guard let out = ProcessInfo.processInfo.environment["IFETCH_INTEROP_DIR"] else { throw XCTSkip("IFETCH_INTEROP_DIR not set") }
        try write("alpha", "a.txt")
        try write("beta", "dir/b.txt")
        try write("alpha", "dir/dup.txt")
        try fm.createDirectory(at: source.appendingPathComponent("empty"), withIntermediateDirectories: true)
        let result = await run(.versioned)
        XCTAssertEqual(result.outcome, .completed)
        let target = URL(fileURLWithPath: out).appendingPathComponent("from-swift")
        try? fm.removeItem(at: target)
        try fm.copyItem(at: repository, to: target)

        // And read one the Python tool wrote, when it is there.
        let python = URL(fileURLWithPath: out).appendingPathComponent("from-python")
        guard fm.fileExists(atPath: python.path) else { return }
        let snapshots = Repository.snapshots(in: python)
        guard snapshots.count == 1 else { return XCTFail("expected one snapshot written by the Python tool, found \(snapshots.count)") }
        XCTAssertNotNil(snapshots[0].date, "Python's timestamp format must parse")
        XCTAssertTrue(try Repository.verify(snapshots[0], in: python, cancel: CancelToken()).isClean)
        let restoreInto = base.appendingPathComponent("FromPython")
        try fm.createDirectory(at: restoreInto, withIntermediateDirectories: true)
        let restored = try Repository.restore(snapshots[0], from: python, into: restoreInto, cancel: CancelToken())
        XCTAssertTrue(restored.report.isClean)
        XCTAssertEqual(read(restored.folder.appendingPathComponent("dir/b.txt")), "beta")
    }
}

final class PathSafetyTests: XCTestCase {
    func testRelativePathRules() {
        for good in ["a.txt", "a/b/c", "..hidden", "a..b/c", "sp ace/ü.txt"] { XCTAssertTrue(PathSafety.isSafeRelative(good), good) }
        for bad in ["", "/abs", "a/../b", "..", "./a", "a//b", "a/", "a/."] { XCTAssertFalse(PathSafety.isSafeRelative(bad), bad) }
    }

    func testResolveRefusesEscapes() {
        let base = URL(fileURLWithPath: "/tmp/base")
        XCTAssertThrowsError(try PathSafety.resolve("../x", under: base))
        XCTAssertEqual(try PathSafety.resolve("a/b?c#d.txt", under: base).path, "/tmp/base/a/b?c#d.txt")
    }

    func testSanitizedNamesAreAcceptableToWindowsFilesystems() {
        XCTAssertEqual(PathSafety.sanitizedComponent("a:b?.txt"), "a_b_.txt")
        XCTAssertEqual(PathSafety.sanitizedComponent("trailing."), "trailing_")
        XCTAssertEqual(PathSafety.sanitizedComponent("trailing "), "trailing_")
        XCTAssertEqual(PathSafety.sanitizedComponent("CON"), "_CON")
        XCTAssertEqual(PathSafety.sanitizedComponent("con.txt"), "_con.txt")
        XCTAssertEqual(PathSafety.sanitizedComponent("normal name.pdf"), "normal name.pdf")
        XCTAssertEqual(PathSafety.sanitizedRelative("a:b/c|d"), "a_b/c_d")
    }

    func testOverlap() {
        let a = URL(fileURLWithPath: "/tmp/x/a"), b = URL(fileURLWithPath: "/tmp/x/a/b"), c = URL(fileURLWithPath: "/tmp/x/ab")
        XCTAssertTrue(PathSafety.overlaps(a, b))
        XCTAssertTrue(PathSafety.overlaps(b, a))
        XCTAssertTrue(PathSafety.overlaps(a, a))
        XCTAssertFalse(PathSafety.overlaps(a, c))
    }

    func testPythonAndSwiftTimestampsBothParse() {
        XCTAssertNotNil(PortableManifest.parseDate("2026-12-01T21:00:00Z"))
        XCTAssertNotNil(PortableManifest.parseDate("2026-12-01T21:00:00.123456+00:00"))
        XCTAssertNotNil(PortableManifest.parseDate("2026-12-01T21:00:00+00:00"))
        XCTAssertNil(PortableManifest.parseDate("yesterday"))
    }
}
