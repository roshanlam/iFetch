import XCTest
import CryptoKit
@testable import iFetch

final class CipherTests: XCTestCase {
    var base: URL!
    var source: URL!
    var destination: URL!
    let fm = FileManager.default
    let iterations = 1000
    let planID = UUID()

    override func setUpWithError() throws {
        base = fm.temporaryDirectory.appendingPathComponent("ifetch-cipher-" + UUID().uuidString, isDirectory: true)
        source = base.appendingPathComponent("Documents", isDirectory: true)
        destination = base.appendingPathComponent("Drive", isDirectory: true)
        try fm.createDirectory(at: source, withIntermediateDirectories: true)
        try fm.createDirectory(at: destination, withIntermediateDirectories: true)
    }

    override func tearDownWithError() throws { try? fm.removeItem(at: base) }

    @discardableResult
    func write(_ data: Data, _ path: String, age: TimeInterval = 0) throws -> URL {
        let url = source.appendingPathComponent(path)
        try fm.createDirectory(at: url.deletingLastPathComponent(), withIntermediateDirectories: true)
        try data.write(to: url)
        try fm.setAttributes([.modificationDate: Date().addingTimeInterval(age)], ofItemAtPath: url.path)
        return url
    }

    func run(passphrase: String? = "correct horse", keepSnapshots: Int = 0) async -> RunResult {
        let request = RunRequest(planID: planID, name: "Documents", folderName: "Documents", source: source, destination: destination,
                                 mode: .versioned, keepReplaced: true, selection: [], keepSnapshots: keepSnapshots,
                                 passphrase: passphrase, kdfIterations: iterations)
        return await BackupEngine.run(request, cancel: CancelToken(), box: ProgressBox())
    }

    var repository: URL { destination.appendingPathComponent(Cipher.folderName) }
    func cipher(_ passphrase: String = "correct horse") throws -> Cipher { try Cipher.open(repository: repository, passphrase: passphrase, create: false) }

    func everythingStored() throws -> (bytes: Data, names: String) {
        var bytes = Data(), names = ""
        for case let url as URL in fm.enumerator(at: repository, includingPropertiesForKeys: nil)! {
            names += url.lastPathComponent + " "
            if let data = try? Data(contentsOf: url) { bytes.append(data) }
        }
        return (bytes, names)
    }

    // MARK: The file format

    func testFilesOfEverySizeRoundTripAndHaveThePredictedSize() throws {
        let key = Cipher(master: SymmetricKey(size: .bits256))
        for size in [0, 1, Cipher.chunk - 1, Cipher.chunk, Cipher.chunk + 1, 2 * Cipher.chunk + 7] {
            let plain = Data((0..<size).map { UInt8(truncatingIfNeeded: $0 &* 31) })
            let input = base.appendingPathComponent("in-\(size)"), sealed = base.appendingPathComponent("sealed-\(size)"), output = base.appendingPathComponent("out-\(size)")
            try plain.write(to: input)
            try key.encrypt(file: input, to: sealed, cancel: CancelToken())
            XCTAssertEqual(FileIO.size(of: sealed), Cipher.sealedSize(Int64(size)), "size \(size)")
            let result = try key.decrypt(file: sealed, copyTo: output, cancel: CancelToken())
            XCTAssertEqual(try Data(contentsOf: output), plain, "size \(size)")
            XCTAssertEqual(result.bytes, Int64(size))
            XCTAssertEqual(result.sha256, FileIO.hex(SHA256.hash(data: plain)))
        }
    }

    func testChangedCutOffOrReorderedDataIsRejected() throws {
        let key = Cipher(master: SymmetricKey(size: .bits256))
        let input = base.appendingPathComponent("in"), sealed = base.appendingPathComponent("sealed")
        try Data(repeating: 7, count: 2 * Cipher.chunk + 100).write(to: input)
        try key.encrypt(file: input, to: sealed, cancel: CancelToken())
        let good = try Data(contentsOf: sealed)
        let block = Cipher.chunk + Cipher.overhead

        var flipped = good
        flipped[good.count / 2] ^= 1
        let cutAtBoundary = good.prefix(4 + block)
        let cutAnywhere = good.prefix(good.count - 5)
        let swapped = good.prefix(4) + good[(4 + block)..<(4 + 2 * block)] + good[4..<(4 + block)] + good[(4 + 2 * block)...]
        for (name, bad) in [("flipped", flipped), ("cut at a chunk boundary", Data(cutAtBoundary)), ("cut", Data(cutAnywhere)), ("reordered", Data(swapped)), ("empty", Data("IFE1".utf8))] {
            try bad.write(to: sealed)
            XCTAssertThrowsError(try key.decrypt(file: sealed, cancel: CancelToken()), name)
        }
        XCTAssertThrowsError(try Cipher(master: SymmetricKey(size: .bits256)).decrypt(file: { try good.write(to: sealed); return sealed }(), cancel: CancelToken()), "another key")
    }

    func testSealedBlobsAreBoundToTheirPurpose() throws {
        let key = Cipher(master: SymmetricKey(size: .bits256))
        let sealed = try key.seal(Data("x".utf8), purpose: "manifest")
        XCTAssertEqual(try key.open(sealed, purpose: "manifest"), Data("x".utf8))
        XCTAssertThrowsError(try key.open(sealed, purpose: "state"))
    }

    // MARK: Whole backups

    func testEncryptedBackupVerifiesRestoresAndLeavesNothingReadable() async throws {
        try write(Data("alpha".utf8), "a.txt")
        try write(Data("the secret plans".utf8), "Private/secret plans.txt")
        try write(Data("alpha".utf8), "Private/dup.txt")
        try write(Data(), "empty.bin")

        let result = await run()

        XCTAssertEqual(result.outcome, .completed, result.message ?? "")
        XCTAssertFalse(fm.fileExists(atPath: destination.appendingPathComponent("iFetchRepository").path))
        let stored = try everythingStored()
        XCTAssertNil(stored.bytes.range(of: Data("secret plans".utf8)), "neither file names nor contents may appear")
        XCTAssertNil(stored.bytes.range(of: Data("alpha".utf8)))
        XCTAssertFalse(stored.names.contains("secret"))
        XCTAssertFalse(stored.names.contains(FileIO.hex(SHA256.hash(data: Data("alpha".utf8)))), "object names must not be content hashes")
        XCTAssertEqual(try fm.contentsOfDirectory(atPath: repository.appendingPathComponent("objects").path).count, 3, "identical files stored once")

        XCTAssertEqual(Repository.snapshots(in: repository), [], "unreadable without the key")
        let key = try cipher()
        let snapshot = try XCTUnwrap(Repository.snapshots(in: repository, cipher: key).first)
        XCTAssertEqual(snapshot.files.count, 4)
        XCTAssertTrue(try Repository.verify(snapshot, in: repository, cipher: key, cancel: CancelToken()).isClean)
        let restored = try Repository.restore(snapshot, from: repository, cipher: key, into: base, cancel: CancelToken())
        XCTAssertTrue(restored.report.isClean)
        XCTAssertEqual(try Data(contentsOf: restored.folder.appendingPathComponent("Private/secret plans.txt")), Data("the secret plans".utf8))
        XCTAssertEqual(try Data(contentsOf: restored.folder.appendingPathComponent("empty.bin")), Data())
    }

    func testSecondRunCopiesNothingAndChangedFilesAddASnapshot() async throws {
        try write(Data("one".utf8), "a.txt")
        _ = await run()
        let again = await run()
        XCTAssertEqual(again.progress.copiedFiles, 0)
        XCTAssertEqual(again.progress.unchanged, 1)

        try write(Data("two".utf8), "a.txt", age: 100)
        try await Task.sleep(nanoseconds: 1_100_000_000)
        let third = await run(keepSnapshots: 1)

        XCTAssertEqual(third.outcome, .completed)
        let key = try cipher()
        XCTAssertEqual(Repository.snapshots(in: repository, cipher: key).count, 1, "the keep-limit works on encrypted backups too")
        XCTAssertEqual(try fm.contentsOfDirectory(atPath: repository.appendingPathComponent("objects").path).count, 1)
    }

    func testWrongPassphraseStopsTheRunAndChangesNothing() async throws {
        try write(Data("one".utf8), "a.txt")
        _ = await run()
        let before = try everythingStored().bytes
        try write(Data("two".utf8), "b.txt")

        let result = await run(passphrase: "incorrect horse")

        XCTAssertEqual(result.outcome, .failed)
        XCTAssertEqual(result.message, BackupError.wrongPassphrase.errorDescription)
        XCTAssertEqual(try everythingStored().bytes, before)
        XCTAssertThrowsError(try cipher("incorrect horse")) { XCTAssertEqual($0 as? BackupError, .wrongPassphrase) }
    }

    func testDataWhoseKeyFileIsGoneIsNeverGivenANewKey() async throws {
        try write(Data("one".utf8), "a.txt")
        _ = await run()
        try fm.removeItem(at: repository.appendingPathComponent("key.json"))

        let result = await run()

        XCTAssertEqual(result.outcome, .failed)
        XCTAssertFalse(fm.fileExists(atPath: repository.appendingPathComponent("key.json").path))
    }

    func testDamagedObjectIsReportedByVerify() async throws {
        try write(Data(repeating: 1, count: 5000), "a.bin")
        _ = await run()
        let key = try cipher()
        let object = try XCTUnwrap(try fm.contentsOfDirectory(at: repository.appendingPathComponent("objects"), includingPropertiesForKeys: nil).first)
        var bytes = try Data(contentsOf: object)
        bytes[100] ^= 1
        try bytes.write(to: object)

        let snapshot = try XCTUnwrap(Repository.snapshots(in: repository, cipher: key).first)
        XCTAssertEqual(try Repository.verify(snapshot, in: repository, cipher: key, cancel: CancelToken()).issues.map(\.path), ["a.bin"])
    }

    // MARK: Through the app model

    @MainActor
    func testEncryptedPlanRunsThroughTheModelAndNeedsItsPassphrase() async throws {
        var secrets: [String: String] = [:]
        let model = AppModel(store: Store(directory: base.appendingPathComponent("store")), defaults: try XCTUnwrap(UserDefaults(suiteName: base.lastPathComponent)))
        model.readSecret = { secrets[$0] }
        model.writeSecret = { secrets[$1] = $0 }
        model.kdfIterations = iterations
        try write(Data("alpha".utf8), "a.txt")
        let plan = model.addPlan(name: "Documents", source: try Bookmarks.make(for: source), destination: try Bookmarks.make(for: destination),
                                 destinationName: "Drive", mode: .versioned, keepReplaced: true, selection: [], passphrase: "correct horse")
        XCTAssertTrue(plan.encrypted)

        model.start(plan.id)
        while model.isRunning { try await Task.sleep(nanoseconds: 20_000_000) }
        XCTAssertEqual(model.plan(plan.id)?.lastRun?.outcome, .completed, model.plan(plan.id)?.lastRun?.message ?? "")
        let snapshots = await model.snapshots(for: plan)
        XCTAssertEqual(snapshots.count, 1)
        let report = try await model.verify(plan, snapshot: snapshots[0])
        XCTAssertTrue(report.isClean)
        let storage = await model.storage(for: plan)
        XCTAssertEqual(storage?.snapshots, 1)

        // A new phone: the plan is there, the passphrase is not.
        secrets.removeAll()
        model.start(plan.id)
        while model.isRunning { try await Task.sleep(nanoseconds: 20_000_000) }
        XCTAssertEqual(model.plan(plan.id)?.lastRun?.message, BackupError.passphraseNeeded.errorDescription)
        let hidden = await model.snapshots(for: plan)
        XCTAssertEqual(hidden, [])

        model.deletePlan(plan.id)
        XCTAssertTrue(secrets.isEmpty)
    }

    /// Leaves an encrypted repository where the Python reader can be pointed at
    /// it, and reads one the Python tool wrote, when IFETCH_INTEROP_DIR is set.
    func testEncryptedInteropWithThePythonReader() async throws {
        guard let out = ProcessInfo.processInfo.environment["IFETCH_INTEROP_DIR"] else { throw XCTSkip("IFETCH_INTEROP_DIR not set") }
        try write(Data("alpha".utf8), "a.txt")
        try write(Data("beta".utf8), "dir/b.txt")
        try write(Data(repeating: 9, count: Cipher.chunk + 10), "big.bin")
        let result = await run()
        XCTAssertEqual(result.outcome, .completed)
        let target = URL(fileURLWithPath: out).appendingPathComponent("encrypted-from-swift")
        try? fm.removeItem(at: target)
        try fm.copyItem(at: repository, to: target)

        let python = URL(fileURLWithPath: out).appendingPathComponent("encrypted-from-python")
        guard fm.fileExists(atPath: python.path) else { return }
        let key = try Cipher.open(repository: python, passphrase: "correct horse", create: false)
        let snapshots = Repository.snapshots(in: python, cipher: key)
        guard snapshots.count == 1 else { return XCTFail("expected one snapshot written by the Python tool, found \(snapshots.count)") }
        XCTAssertTrue(try Repository.verify(snapshots[0], in: python, cipher: key, cancel: CancelToken()).isClean)
        let restored = try Repository.restore(snapshots[0], from: python, cipher: key, into: base, cancel: CancelToken())
        XCTAssertTrue(restored.report.isClean)
        XCTAssertEqual(try Data(contentsOf: restored.folder.appendingPathComponent("dir/b.txt")), Data("beta".utf8))
    }
}
