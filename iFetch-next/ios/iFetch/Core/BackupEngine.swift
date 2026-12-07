import Foundation

struct RunRequest: Sendable {
    let planID: UUID
    let name: String
    let folderName: String
    let source: URL
    let destination: URL
    let mode: BackupMode
    let keepReplaced: Bool
    let selection: [String]
    var kind = PlanKind.folder
    var excludes: [String] = []
    var keepSnapshots = 0
    var keepPreviousDays = 0
    /// Set for an encrypted snapshot backup.
    var passphrase: String? = nil
    var kdfIterations = Cipher.defaultIterations
}

struct EngineProgress: Sendable, Equatable {
    enum Phase: String, Sendable { case preparing, scanning, copying, finishing }
    var phase = Phase.preparing
    var scanned = 0
    var filesTotal = 0
    var bytesTotal: Int64 = 0
    var filesDone = 0
    var bytesDone: Int64 = 0
    var copiedFiles = 0
    var copiedBytes: Int64 = 0
    /// Bytes read so far, including files still in flight. Drives the speed readout.
    var transferred: Int64 = 0
    var unchanged = 0
    var issueCount = 0
    var current = ""

    var fraction: Double? {
        guard phase == .copying || phase == .finishing else { return nil }
        if bytesTotal > 0 { return min(1, Double(bytesDone) / Double(bytesTotal)) }
        return filesTotal > 0 ? min(1, Double(filesDone) / Double(filesTotal)) : 1
    }
}

/// Progress the engine writes from worker threads and the UI samples on a timer.
final class ProgressBox: @unchecked Sendable {
    private let lock = NSLock()
    private var value = EngineProgress()
    var snapshot: EngineProgress { lock.lock(); defer { lock.unlock() }; return value }
    func update(_ change: (inout EngineProgress) -> Void) { lock.lock(); change(&value); lock.unlock() }
}

struct RunResult: Sendable {
    var outcome: Outcome
    var progress: EngineProgress
    var issues: [Issue]
    var message: String?
    var snapshotID: UUID?
    var freedBytes: Int64 = 0
}

/// Where a backup lives at its destination.
struct BackupLayout: Sendable {
    let mode: BackupMode
    /// The mirrored folder, or the `iFetchRepository` folder.
    let root: URL
    let state: URL
    let temporary: URL

    var objects: URL { root.appendingPathComponent("objects", isDirectory: true) }
    var snapshots: URL { root.appendingPathComponent("snapshots", isDirectory: true) }
    var previousVersions: URL { root.appendingPathComponent(PathSafety.previousVersionsFolder, isDirectory: true) }

    static let repositoryName = "iFetchRepository"

    init(mode: BackupMode, destination: URL, folderName: String, encrypted: Bool = false) {
        self.mode = mode
        switch mode {
        case .mirror:
            root = destination.appendingPathComponent(folderName, isDirectory: true)
            let hidden = root.appendingPathComponent(".ifetch", isDirectory: true)
            state = hidden.appendingPathComponent("manifest.json")
            temporary = hidden.appendingPathComponent("tmp", isDirectory: true)
        case .versioned:
            root = destination.appendingPathComponent(encrypted ? Cipher.folderName : BackupLayout.repositoryName, isDirectory: true)
            state = root.appendingPathComponent("state", isDirectory: true).appendingPathComponent(folderName + ".json")
            temporary = root.appendingPathComponent("tmp", isDirectory: true)
        }
    }
}

enum BackupEngine {
    static let maxReportedIssues = 200
    static let attempts = 3
    static let failureStreakLimit = 20
    /// Tests only: slows each file down so a run lasts long enough to pause.
    static var debugDelayPerFile: TimeInterval = 0

    /// Runs one backup to completion, pause or failure. Never throws: every
    /// way it can end is described by the returned `RunResult`.
    static func run(_ request: RunRequest, cancel: CancelToken, box: ProgressBox, workers: Int = 3) async -> RunResult {
        let context = RunContext(request: request, cancel: cancel, box: box)
        do {
            let scan = try await FileIO.blocking { Result { try context.prepare() } }.get()
            await withTaskGroup(of: Void.self) { group in
                var iterator = scan.files.makeIterator()
                var lastSave = Date()
                for _ in 0..<max(1, workers) {
                    if let file = iterator.next() { group.addTask { await FileIO.blocking { context.process(file) } } }
                }
                while await group.next() != nil {
                    if context.shouldStop { continue }
                    if Date().timeIntervalSince(lastSave) > 30 {
                        lastSave = Date()
                        await FileIO.blocking { context.saveState() }
                    }
                    if let file = iterator.next() { group.addTask { await FileIO.blocking { context.process(file) } } }
                }
            }
            return await FileIO.blocking { context.finish(scan) }
        } catch {
            return context.failed(error)
        }
    }
}

/// The mutable state of one run. Methods are called from several I/O threads;
/// everything shared is guarded by `lock`.
final class RunContext: @unchecked Sendable {
    private let request: RunRequest
    private let cancel: CancelToken
    private let box: ProgressBox
    private let layout: BackupLayout
    private let fm = FileManager.default
    private let lock = NSLock()
    private let stamp: String

    private var state: StateFile
    private var issues: [Issue] = []
    private var issueCount = 0
    private var fatal: Error?
    private var failureStreak = 0
    private var needsSafeNames = false
    private var dirty = false
    private var cipher: Cipher?
    /// This run's own corner of the shared temporary folder. Another device
    /// may be backing up into the same repository at the same moment.
    private let scratch: URL
    static let staleScratchAge: TimeInterval = 24 * 3600

    init(request: RunRequest, cancel: CancelToken, box: ProgressBox) {
        self.request = request
        self.cancel = cancel
        self.box = box
        layout = BackupLayout(mode: request.mode, destination: request.destination, folderName: request.folderName,
                              encrypted: request.mode == .versioned && request.passphrase != nil)
        scratch = layout.temporary.appendingPathComponent(UUID().uuidString, isDirectory: true)
        state = StateFile(source: request.name)
        let formatter = DateFormatter()
        formatter.locale = Locale(identifier: "en_US_POSIX")
        formatter.dateFormat = "yyyy-MM-dd HH.mm.ss"
        stamp = formatter.string(from: Date())
    }

    private var origin: String { request.planID.uuidString.lowercased() }

    /// In a shared repository each plan keeps its own cache of what it has
    /// stored; two devices with a same-named folder must not trust each other's.
    private var stateURL: URL {
        guard request.mode == .versioned else { return layout.state }
        return layout.state.deletingLastPathComponent().appendingPathComponent("\(request.folderName).\(origin).json")
    }

    var shouldStop: Bool { cancel.isCancelled || locked { fatal != nil } }

    private func locked<T>(_ body: () -> T) -> T { lock.lock(); defer { lock.unlock() }; return body() }

    // MARK: Prepare

    func prepare() throws -> ScanResult {
        // Covers a destination inside the source as well: the backup would copy itself.
        guard request.kind == .photos || !PathSafety.overlaps(request.source, layout.root) else { throw BackupError.overlapping }
        guard fm.fileExists(atPath: request.destination.path) else { throw BackupError.destinationUnavailable }
        var folders = [layout.root, scratch, stateURL.deletingLastPathComponent()]
        if request.mode == .versioned { folders += [layout.objects, layout.snapshots] }
        for folder in folders { try fm.createDirectory(at: folder, withIntermediateDirectories: true) }
        // Anything left in tmp belongs to a run that was interrupted mid-file.
        // Only old leftovers are swept, never something another device is writing right now.
        let cutoff = Date().addingTimeInterval(-RunContext.staleScratchAge)
        for stale in (try? fm.contentsOfDirectory(at: layout.temporary, includingPropertiesForKeys: [.contentModificationDateKey])) ?? []
        where stale.lastPathComponent != scratch.lastPathComponent {
            let modified = (try? stale.resourceValues(forKeys: [.contentModificationDateKey]))?.contentModificationDate
            if let modified, modified < cutoff { try? fm.removeItem(at: stale) }
        }
        if request.mode == .mirror { needsSafeNames = !destinationAcceptsAnyName() }
        if request.mode == .versioned, let passphrase = request.passphrase {
            cipher = try Cipher.open(repository: layout.root, passphrase: passphrase, create: true, iterations: request.kdfIterations)
        }
        if let saved = try? Repository.readState(at: stateURL, cipher: cipher) { state = saved; state.source = request.name }

        box.update { $0.phase = .scanning }
        let counted: (Int) -> Void = { count in self.box.update { $0.scanned = count } }
        var scan = request.kind == .photos
            ? try PhotoLibrary.scan(cancel: cancel, onProgress: counted)
            : try FileScanner.scan(root: request.source, selection: request.selection, excludes: request.excludes, cancel: cancel, onProgress: counted)
        for issue in scan.skipped { record(issue) }
        if request.mode == .mirror { dropNameClashes(&scan) }

        let pending = scan.files.filter { file in
            guard let known = state.files[file.path] else { return true }
            return !Self.unchanged(known, file)
        }.reduce(Int64(0)) { $0 + max(0, $1.size) }
        if let free = FileIO.freeSpace(at: layout.root), pending > free {
            throw BackupError.outOfSpace(needed: pending, available: free)
        }
        box.update { $0.phase = .copying; $0.filesTotal = scan.files.count; $0.bytesTotal = scan.totalBytes; $0.scanned = scan.files.count }
        return scan
    }

    /// Two source files can land on one name at the destination: "a:b" and
    /// "a_b" on a drive that cannot store a colon, or "A.txt" and "a.txt" on
    /// one that ignores case. Copying both would have each overwrite the
    /// other, run after run. The first (in path order) is backed up; the
    /// others are reported, which is honest where a silent overwrite is not.
    private func dropNameClashes(_ scan: inout ScanResult) {
        let foldsCase = FileIO.isCaseInsensitive(in: scratch)
        guard needsSafeNames || foldsCase else { return }
        let clashes = RunContext.nameClashes(scan.files.map(\.path), stored: destinationPath, foldsCase: foldsCase)
        guard !clashes.isEmpty else { return }
        for (path, first) in clashes.sorted(by: { $0.key < $1.key }) {
            record(Issue(path: path, reason: "This drive would store it under the same name as “\(first)”. Rename one of them, or back up to a drive formatted APFS."))
        }
        scan.files.removeAll { clashes[$0.path] != nil }
    }

    /// Paths that would land on a name an earlier path (in the given order)
    /// already takes, mapped to that earlier path.
    static func nameClashes(_ paths: [String], stored: (String) -> String, foldsCase: Bool) -> [String: String] {
        var taken: [String: String] = [:]
        var clashes: [String: String] = [:]
        for path in paths {
            let name = foldsCase ? stored(path).lowercased() : stored(path)
            if let first = taken[name] { clashes[path] = first } else { taken[name] = path }
        }
        return clashes
    }

    /// Asking once up front keeps every file in a run mapped the same way.
    private func destinationAcceptsAnyName() -> Bool { FileIO.acceptsAnyName(in: scratch) }

    /// Same size and modification time as last time. A photo's size is not
    /// known before it is exported, so its edit date alone decides.
    private static func unchanged(_ known: FileState, _ file: ScannedFile) -> Bool {
        abs(known.mtime - file.mtime) < 0.001 && (file.size < 0 || known.size == file.size)
    }

    private func destinationPath(_ path: String) -> String { needsSafeNames ? PathSafety.sanitizedRelative(path) : path }

    // MARK: One file

    func process(_ file: ScannedFile) {
        if shouldStop { return }
        box.update { $0.current = file.path }
        let expected = max(0, file.size)
        if let known = locked({ state.files[file.path] }), Self.unchanged(known, file), storedCopyExists(file, known) {
            box.update { $0.unchanged += 1; $0.filesDone += 1; $0.bytesDone += expected }
            return
        }
        if BackupEngine.debugDelayPerFile > 0 { Thread.sleep(forTimeInterval: BackupEngine.debugDelayPerFile) }
        var lastError: Error = BackupError.sourceUnavailable
        for attempt in 0..<BackupEngine.attempts {
            if shouldStop { return }
            var counted: Int64 = 0
            do {
                let stored = try transfer(file) { bytes in
                    counted += bytes
                    self.box.update { $0.bytesDone += bytes; $0.transferred += bytes }
                }
                locked { state.files[file.path] = stored; failureStreak = 0; dirty = true }
                box.update {
                    $0.bytesDone += expected - counted
                    $0.filesDone += 1; $0.copiedFiles += 1; $0.copiedBytes += stored.size
                }
                return
            } catch {
                box.update { $0.bytesDone -= counted; $0.transferred -= counted }
                if error is CancellationError || cancel.isCancelled { return }
                if let stop = fatalVersion(of: error) { locked { if fatal == nil { fatal = stop } }; return }
                lastError = error
                if attempt < BackupEngine.attempts - 1 { Thread.sleep(forTimeInterval: 0.4 * Double(attempt + 1)) }
            }
        }
        record(Issue(path: file.path, reason: lastError.localizedDescription))
        box.update { $0.filesDone += 1; $0.bytesDone += expected }
        locked {
            failureStreak += 1
            if failureStreak >= BackupEngine.failureStreakLimit && fatal == nil { fatal = BackupError.tooManyFailures }
        }
    }

    private func storedCopyExists(_ file: ScannedFile, _ known: FileState) -> Bool {
        switch request.mode {
        case .mirror:
            guard let url = try? PathSafety.resolve(destinationPath(file.path), under: layout.root) else { return false }
            return FileIO.size(of: url) == known.size
        case .versioned:
            return Repository.objectIsStored(known.sha256, bytes: known.size, in: layout.root, cipher: cipher)
        }
    }

    private func transfer(_ file: ScannedFile, onBytes: (Int64) -> Void) throws -> FileState {
        let temporary = scratch.appendingPathComponent(UUID().uuidString + ".partial")
        defer { try? fm.removeItem(at: temporary) }
        let stored: FileState
        if let photo = file.photo {
            // Photos hands over the original (downloading it from iCloud if
            // need be); it is hashed once it is on the destination's volume.
            try PhotoLibrary.export(photo, to: temporary)
            try cancel.check()
            let copied = try FileIO.stream(temporary, cancel: cancel, onBytes: onBytes)
            stored = FileState(size: copied.bytes, mtime: file.mtime, sha256: copied.sha256)
        } else {
            stored = try FileIO.coordinatedRead(file.url) { readable in
                let before = try FileIO.stat(readable)
                let copied = try FileIO.stream(readable, copyTo: temporary, cancel: cancel, onBytes: onBytes)
                let after = try FileIO.stat(readable)
                guard before.size == after.size, before.mtime == after.mtime, copied.bytes == after.size else {
                    throw BackupError.changedDuringCopy
                }
                return FileState(size: copied.bytes, mtime: after.mtime, sha256: copied.sha256)
            }
        }
        // Touched but identical (a re-saved file, a favourited photo): not worth keeping twice.
        let identical = locked { state.files[file.path]?.sha256 } == stored.sha256
        switch request.mode {
        case .mirror: try placeInMirror(temporary, path: file.path, mtime: stored.mtime, identical: identical)
        case .versioned: try placeObject(temporary, stored)
        }
        // The file was only on iCloud before we read it; hand the space back.
        if file.dataless { try? fm.evictUbiquitousItem(at: file.url) }
        return stored
    }

    private func placeInMirror(_ temporary: URL, path: String, mtime: Double, identical: Bool) throws {
        let relative = destinationPath(path)
        let target = try PathSafety.resolve(relative, under: layout.root)
        try fm.createDirectory(at: target.deletingLastPathComponent(), withIntermediateDirectories: true)
        if fm.fileExists(atPath: target.path) {
            if request.keepReplaced && !identical {
                let old = try PathSafety.resolve(stamp + "/" + relative, under: layout.previousVersions)
                try fm.createDirectory(at: old.deletingLastPathComponent(), withIntermediateDirectories: true)
                try fm.moveItem(at: target, to: old)
            } else {
                try fm.removeItem(at: target)
            }
        }
        try fm.moveItem(at: temporary, to: target)
        try? fm.setAttributes([.modificationDate: Date(timeIntervalSince1970: mtime)], ofItemAtPath: target.path)
    }

    private func placeObject(_ temporary: URL, _ stored: FileState) throws {
        func present() -> Bool { Repository.objectIsStored(stored.sha256, bytes: stored.size, in: layout.root, cipher: cipher) }
        if present() { return }
        let target = try Repository.object(stored.sha256, in: layout.root, cipher: cipher)
        var ready = temporary
        if let cipher {
            ready = scratch.appendingPathComponent(UUID().uuidString + ".sealed")
            try cipher.encrypt(file: temporary, to: ready, cancel: cancel)
        }
        defer { if ready != temporary { try? fm.removeItem(at: ready) } }
        if fm.fileExists(atPath: target.path) { try fm.removeItem(at: target) }
        do { try fm.moveItem(at: ready, to: target) } catch {
            // Another worker may have stored the same content a moment ago.
            if present() { return }
            throw error
        }
    }

    /// Errors that mean "stop the run" rather than "skip this file".
    private func fatalVersion(of error: Error) -> Error? {
        if FileIO.isOutOfSpace(error) { return BackupError.outOfSpace(needed: 0, available: 0) }
        if !fm.fileExists(atPath: layout.root.path) { return BackupError.destinationUnavailable }
        if request.kind == .folder, !fm.fileExists(atPath: request.source.path) { return BackupError.sourceUnavailable }
        return nil
    }

    private func record(_ issue: Issue) {
        locked {
            issueCount += 1
            if issues.count < BackupEngine.maxReportedIssues { issues.append(issue) }
        }
        box.update { $0.issueCount += 1 }
    }

    // MARK: Finish

    func saveState() {
        let copy: StateFile? = locked {
            guard dirty else { return nil }
            dirty = false
            state.updatedAt = Date()
            return state
        }
        if let copy { try? Repository.writeState(copy, to: stateURL, cipher: cipher) }
    }

    func finish(_ scan: ScanResult) -> RunResult {
        box.update { $0.phase = .finishing; $0.current = "" }
        removeScratch()
        if cancel.isCancelled {
            saveState()
            return result(.paused, message: nil)
        }
        if let fatal = locked({ fatal }) {
            saveState()
            return result(.failed, message: fatal.localizedDescription)
        }
        var snapshotID: UUID?
        do {
            switch request.mode {
            case .mirror:
                // Empty folders are part of the tree too.
                let parents = Set(scan.files.map { ($0.path as NSString).deletingLastPathComponent })
                    .union(scan.directories.map { ($0 as NSString).deletingLastPathComponent })
                for directory in scan.directories where !parents.contains(directory) {
                    try fm.createDirectory(at: PathSafety.resolve(destinationPath(directory), under: layout.root), withIntermediateDirectories: true)
                }
            case .versioned:
                // The state file is only a cache here; keep it the size of the source.
                let present = Set(scan.files.map(\.path))
                locked { let before = state.files.count; state.files = state.files.filter { present.contains($0.key) }; if state.files.count != before { dirty = true } }
                snapshotID = try writeSnapshot(scan)
            }
            saveState()
        } catch {
            saveState()
            return result(.failed, message: error.localizedDescription)
        }
        let clean = locked { issueCount == 0 }
        var finished = result(clean ? .completed : .completedWithIssues, message: nil, snapshotID: snapshotID)
        // A run that could not read everything proves nothing about what is
        // safe to discard: the files it missed may live only in an older snapshot.
        if clean { finished.freedBytes = applyKeepLimits() }
        return finished
    }

    /// The only place a backup run removes anything, and only what the plan's
    /// own limits ask for: snapshots beyond the newest N, or replaced versions
    /// older than N days. Runs only after a backup in which every file was
    /// read. In a repository shared with other devices or tools, only
    /// snapshots this plan wrote are candidates, and incomplete snapshots do
    /// not count towards the N that are kept.
    private func applyKeepLimits() -> Int64 {
        var freed: Int64 = 0
        switch request.mode {
        case .versioned:
            guard request.keepSnapshots > 0 else { return 0 }
            let mine = Repository.snapshots(in: layout.root, cipher: cipher).filter { $0.origin == origin }
            var complete = 0
            for snapshot in mine {
                if complete >= request.keepSnapshots {
                    freed += (try? Repository.delete(snapshot, in: layout.root, cipher: cipher)) ?? 0
                } else if snapshot.partial != true {
                    complete += 1
                }
            }
        case .mirror:
            guard request.keepPreviousDays > 0 else { return 0 }
            let cutoff = Date().addingTimeInterval(-Double(request.keepPreviousDays) * 86_400)
            for version in MirrorRestorer.versions(layout: layout) {
                guard let date = version.date, date < cutoff else { continue }
                let folder = layout.previousVersions.appendingPathComponent(version.id, isDirectory: true)
                let size = FileIO.treeSize(folder)
                if (try? fm.removeItem(at: folder)) != nil { freed += size }
            }
        }
        return freed
    }

    private func writeSnapshot(_ scan: ScanResult) throws -> UUID {
        let files = locked { scan.files.compactMap { file in state.files[file.path].map { Entry(path: file.path, sha256: $0.sha256, bytes: $0.size) } } }
        let previous = Repository.snapshots(in: layout.root, cipher: cipher).first { $0.source == request.name && $0.origin == origin }
        let partial = files.count < scan.files.count || locked({ issueCount > 0 })
        if let previous, previous.files == files, previous.directories == scan.directories, (previous.partial ?? false) == partial { return previous.id }
        let id = UUID()
        let manifest = PortableManifest(
            version: 1, id: id, createdAt: ISO8601DateFormatter().string(from: Date()), source: request.name,
            files: files, directories: scan.directories, partial: partial ? true : nil, origin: origin)
        try Repository.write(manifest, in: layout.root, cipher: cipher)
        return id
    }

    func failed(_ error: Error) -> RunResult {
        removeScratch()
        if error is CancellationError || cancel.isCancelled { return result(.paused, message: nil) }
        return result(.failed, message: error.localizedDescription)
    }

    /// Removes this run's temporary files, and the shared folder too once nobody else is using it.
    private func removeScratch() {
        try? fm.removeItem(at: scratch)
        if let left = try? fm.contentsOfDirectory(atPath: layout.temporary.path), left.isEmpty { try? fm.removeItem(at: layout.temporary) }
    }

    private func result(_ outcome: Outcome, message: String?, snapshotID: UUID? = nil) -> RunResult {
        locked { RunResult(outcome: outcome, progress: box.snapshot, issues: issues, message: message, snapshotID: snapshotID) }
    }
}
