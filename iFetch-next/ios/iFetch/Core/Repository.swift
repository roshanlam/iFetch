import Foundation

struct VerifyReport: Sendable, Equatable {
    var checked = 0
    var issues: [Issue] = []
    var isClean: Bool { issues.isEmpty }
}

/// Read-side operations on a portable `iFetchRepository` (snapshot mode).
/// Paths in a manifest are treated as untrusted: the repository may have been
/// written by another tool or damaged on the way here.
enum Repository {
    /// Newest first. A manifest that cannot be parsed is ignored rather than
    /// hiding every other snapshot. Pass the cipher for an encrypted repository.
    static func snapshots(in repository: URL, cipher: Cipher? = nil) -> [PortableManifest] {
        let folder = repository.appendingPathComponent("snapshots", isDirectory: true)
        let files = (try? FileManager.default.contentsOfDirectory(at: folder, includingPropertiesForKeys: nil)) ?? []
        let suffix = cipher == nil ? ".json" : ".json.enc"
        return files.filter { $0.lastPathComponent.hasSuffix(suffix) }.compactMap { url -> PortableManifest? in
            guard var data = try? Data(contentsOf: url) else { return nil }
            if let cipher { guard let opened = try? cipher.open(data, purpose: "manifest") else { return nil }; data = opened }
            guard let manifest = try? JSONDecoder().decode(PortableManifest.self, from: data),
                  manifest.version == 1,
                  manifest.id.uuidString.lowercased() == String(url.lastPathComponent.dropLast(suffix.count)).lowercased() else { return nil }
            return manifest
        }.sorted { ($0.date ?? .distantPast) > ($1.date ?? .distantPast) }
    }

    /// How many entries in the snapshots folder are not usable manifests.
    /// Deleting stored data is only safe when this is zero: an unreadable
    /// manifest (damaged, half-synced, from a newer version, not yet
    /// downloaded) may need the very files a delete would remove.
    static func unreadableManifests(in repository: URL, cipher: Cipher? = nil) -> Int {
        let folder = repository.appendingPathComponent("snapshots", isDirectory: true)
        let entries = ((try? FileManager.default.contentsOfDirectory(atPath: folder.path)) ?? [])
            .filter { $0 != ".DS_Store" && !$0.hasSuffix(".partial") }
        return max(0, entries.count - snapshots(in: repository, cipher: cipher).count)
    }

    static func manifestURL(_ id: UUID, in repository: URL, cipher: Cipher?) -> URL {
        repository.appendingPathComponent("snapshots", isDirectory: true)
            .appendingPathComponent(id.uuidString.lowercased() + (cipher == nil ? ".json" : ".json.enc"))
    }

    static func write(_ manifest: PortableManifest, in repository: URL, cipher: Cipher?) throws {
        let url = manifestURL(manifest.id, in: repository, cipher: cipher)
        guard let cipher else { return try FileIO.writeJSON(manifest, to: url, pretty: true) }
        let encoder = JSONEncoder()
        encoder.outputFormatting = [.sortedKeys]
        try cipher.seal(try encoder.encode(manifest), purpose: "manifest").write(to: url, options: .atomic)
    }

    static func readState(at url: URL, cipher: Cipher?) throws -> StateFile {
        guard let cipher else { return try FileIO.readJSON(StateFile.self, from: url) }
        let decoder = JSONDecoder()
        decoder.dateDecodingStrategy = .iso8601
        return try decoder.decode(StateFile.self, from: cipher.open(Data(contentsOf: url), purpose: "state"))
    }

    static func writeState(_ state: StateFile, to url: URL, cipher: Cipher?) throws {
        guard let cipher else { return try FileIO.writeJSON(state, to: url) }
        let encoder = JSONEncoder()
        encoder.dateEncodingStrategy = .iso8601
        try FileManager.default.createDirectory(at: url.deletingLastPathComponent(), withIntermediateDirectories: true)
        try cipher.seal(try encoder.encode(state), purpose: "state").write(to: url, options: .atomic)
    }

    static func object(_ sha256: String, in repository: URL, cipher: Cipher? = nil) throws -> URL {
        guard sha256.count == 64, sha256.allSatisfy({ $0.isHexDigit && !$0.isUppercase }) else { throw BackupError.integrity(sha256) }
        return repository.appendingPathComponent("objects", isDirectory: true).appendingPathComponent(cipher?.name(for: sha256) ?? sha256)
    }

    /// Whether a complete stored copy of this content is already there.
    static func objectIsStored(_ sha256: String, bytes: Int64, in repository: URL, cipher: Cipher?) -> Bool {
        guard let url = try? object(sha256, in: repository, cipher: cipher) else { return false }
        return FileIO.size(of: url) == (cipher == nil ? bytes : Cipher.sealedSize(bytes))
    }

    /// Reads a stored object back as the original bytes, hashing them.
    static func read(_ sha256: String, in repository: URL, cipher: Cipher?, copyTo copy: URL? = nil,
                     cancel: CancelToken) throws -> (sha256: String, bytes: Int64) {
        let url = try object(sha256, in: repository, cipher: cipher)
        if let cipher { return try cipher.decrypt(file: url, copyTo: copy, cancel: cancel) }
        return try FileIO.stream(url, copyTo: copy, cancel: cancel)
    }

    /// Re-reads every object a snapshot needs and compares it with the recorded hash.
    static func verify(_ manifest: PortableManifest, in repository: URL, cipher: Cipher? = nil, cancel: CancelToken,
                       onProgress: (Int, Int) -> Void = { _, _ in }) throws -> VerifyReport {
        var report = VerifyReport()
        var seen: [String: Bool] = [:]
        for entry in manifest.files {
            try cancel.check()
            if seen[entry.sha256] == nil {
                let actual = try? read(entry.sha256, in: repository, cipher: cipher, cancel: cancel)
                try cancel.check()
                seen[entry.sha256] = actual?.sha256 == entry.sha256 && actual?.bytes == entry.bytes
            }
            if seen[entry.sha256] == false {
                report.issues.append(Issue(path: entry.path, reason: "Stored data is missing or damaged."))
            }
            report.checked += 1
            onProgress(report.checked, manifest.files.count)
        }
        return report
    }

    /// Restores into a new folder inside `parent`; nothing existing is overwritten.
    static func restore(_ manifest: PortableManifest, from repository: URL, cipher: Cipher? = nil, into parent: URL, cancel: CancelToken,
                        onProgress: (Int, Int) -> Void = { _, _ in }) throws -> (folder: URL, report: VerifyReport) {
        let fm = FileManager.default
        let stampFormat = DateFormatter()
        stampFormat.locale = Locale(identifier: "en_US_POSIX")
        stampFormat.dateFormat = "yyyy-MM-dd HH.mm.ss"
        let name = PathSafety.sanitizedComponent("\(manifest.source) restored \(stampFormat.string(from: Date()))")
        let output = parent.appendingPathComponent(name, isDirectory: true)
        try fm.createDirectory(at: output, withIntermediateDirectories: false)
        let safeNames = !FileIO.acceptsAnyName(in: output)
        func target(_ path: String) throws -> URL {
            try PathSafety.resolve(safeNames ? PathSafety.sanitizedRelative(path) : path, under: output)
        }
        var report = VerifyReport()
        for directory in manifest.directories {
            try fm.createDirectory(at: target(directory), withIntermediateDirectories: true)
        }
        for entry in manifest.files {
            try cancel.check()
            do {
                let destination = try target(entry.path)
                try fm.createDirectory(at: destination.deletingLastPathComponent(), withIntermediateDirectories: true)
                let copied = try read(entry.sha256, in: repository, cipher: cipher, copyTo: destination, cancel: cancel)
                if copied.sha256 != entry.sha256 || copied.bytes != entry.bytes {
                    try? fm.removeItem(at: destination)
                    throw BackupError.integrity(entry.path)
                }
            } catch {
                if error is CancellationError { throw error }
                if FileIO.isOutOfSpace(error) { throw BackupError.outOfSpace(needed: 0, available: 0) }
                report.issues.append(Issue(path: entry.path, reason: error.localizedDescription))
            }
            report.checked += 1
            onProgress(report.checked, manifest.files.count)
        }
        return (output, report)
    }

    /// Removes one snapshot and whatever stored data no other snapshot needs.
    /// Returns the bytes freed.
    @discardableResult
    static func delete(_ manifest: PortableManifest, in repository: URL, cipher: Cipher? = nil) throws -> Int64 {
        let fm = FileManager.default
        let unreadable = unreadableManifests(in: repository, cipher: cipher)
        guard unreadable == 0 else { throw BackupError.unreadableSnapshots(unreadable) }
        let others = snapshots(in: repository, cipher: cipher).filter { $0.id != manifest.id }
        let live = Set(others.flatMap { $0.files.map(\.sha256) })
        let dead = Set(manifest.files.map(\.sha256)).subtracting(live)
        // Manifest first: a crash after this leaves unreferenced data, never a
        // snapshot pointing at data that is gone.
        try fm.removeItem(at: manifestURL(manifest.id, in: repository, cipher: cipher))
        var freed: Int64 = 0
        for hash in dead {
            guard let url = try? object(hash, in: repository, cipher: cipher), let size = FileIO.size(of: url) else { continue }
            if (try? fm.removeItem(at: url)) != nil { freed += size }
        }
        return freed
    }

    /// Bytes a snapshot's deletion would free.
    static func reclaimable(_ manifest: PortableManifest, among all: [PortableManifest]) -> Int64 {
        let live = Set(all.filter { $0.id != manifest.id }.flatMap { $0.files.map(\.sha256) })
        var counted = Set<String>()
        return manifest.files.reduce(0) { total, entry in
            guard !live.contains(entry.sha256), counted.insert(entry.sha256).inserted else { return total }
            return total + entry.bytes
        }
    }

    /// Bytes actually stored once duplicates are counted a single time.
    static func storedBytes(_ manifests: [PortableManifest]) -> Int64 {
        var counted = Set<String>()
        return manifests.flatMap(\.files).reduce(0) { counted.insert($1.sha256).inserted ? $0 + $1.bytes : $0 }
    }
}

/// "Verify" for plain-copy backups: re-hash the files on the drive and compare
/// with what was recorded when they were copied. Catches a failing drive.
enum MirrorVerifier {
    static func verify(layout: BackupLayout, cancel: CancelToken, onProgress: (Int, Int) -> Void = { _, _ in }) throws -> VerifyReport {
        let state = try FileIO.readJSON(StateFile.self, from: layout.state)
        let fm = FileManager.default
        let safeNames = !FileIO.acceptsAnyName(in: layout.root.appendingPathComponent(".ifetch", isDirectory: true))
        var report = VerifyReport()
        for (path, known) in state.files.sorted(by: { $0.key < $1.key }) {
            try cancel.check()
            let relative = safeNames ? PathSafety.sanitizedRelative(path) : path
            if let url = try? PathSafety.resolve(relative, under: layout.root), fm.fileExists(atPath: url.path) {
                let actual = try? FileIO.stream(url, cancel: cancel)
                try cancel.check()
                if actual?.sha256 != known.sha256 {
                    report.issues.append(Issue(path: path, reason: "Contents no longer match what was backed up."))
                }
            } else {
                report.issues.append(Issue(path: path, reason: "Missing from the backup."))
            }
            report.checked += 1
            onProgress(report.checked, state.files.count)
        }
        return report
    }
}

/// Getting files back out of a plain-copy backup: either the current copy or
/// one of the dated sets of replaced files.
enum MirrorRestorer {
    struct Version: Identifiable, Equatable, Sendable {
        /// The folder name under "_iFetch Previous Versions", e.g. "2026-12-01 21.00.00".
        let id: String
        let date: Date?
    }

    static let stampFormat: DateFormatter = {
        let formatter = DateFormatter()
        formatter.locale = Locale(identifier: "en_US_POSIX")
        formatter.dateFormat = "yyyy-MM-dd HH.mm.ss"
        return formatter
    }()

    /// Newest first.
    static func versions(layout: BackupLayout) -> [Version] {
        let folders = (try? FileManager.default.contentsOfDirectory(at: layout.previousVersions, includingPropertiesForKeys: [.isDirectoryKey])) ?? []
        return folders.filter { (try? $0.resourceValues(forKeys: [.isDirectoryKey]).isDirectory) == true }
            .map { Version(id: $0.lastPathComponent, date: stampFormat.date(from: $0.lastPathComponent)) }
            .sorted { $0.id > $1.id }
    }

    /// Copies into a new folder inside `parent`; nothing existing is overwritten.
    /// `version` is nil for the current copy. The current copy is checked
    /// against the hashes recorded when it was backed up.
    static func restore(layout: BackupLayout, version: String?, into parent: URL, cancel: CancelToken,
                        onProgress: (Int, Int) -> Void = { _, _ in }) throws -> (folder: URL, report: VerifyReport) {
        let fm = FileManager.default
        let source: URL
        if let version {
            guard PathSafety.isSafeRelative(version), !version.contains("/") else { throw BackupError.unsafePath(version) }
            source = layout.previousVersions.appendingPathComponent(version, isDirectory: true)
        } else {
            source = layout.root
        }
        guard fm.fileExists(atPath: source.path) else { throw BackupError.notFound("That backup") }
        let scan = try FileScanner.scan(root: source, cancel: cancel)
        var recorded: [String: FileState] = [:]
        if version == nil, let state = try? FileIO.readJSON(StateFile.self, from: layout.state) {
            for (path, known) in state.files { recorded[path] = known; recorded[PathSafety.sanitizedRelative(path)] = known }
        }
        let label = version.map { "\(layout.root.lastPathComponent) as of \($0)" } ?? layout.root.lastPathComponent
        let name = PathSafety.sanitizedComponent("\(label) restored \(stampFormat.string(from: Date()))")
        let output = parent.appendingPathComponent(name, isDirectory: true)
        try fm.createDirectory(at: output, withIntermediateDirectories: false)
        let safeNames = !FileIO.acceptsAnyName(in: output)
        func target(_ path: String) throws -> URL {
            try PathSafety.resolve(safeNames ? PathSafety.sanitizedRelative(path) : path, under: output)
        }
        var report = VerifyReport()
        for directory in scan.directories { try fm.createDirectory(at: target(directory), withIntermediateDirectories: true) }
        for file in scan.files {
            try cancel.check()
            do {
                let destination = try target(file.path)
                try fm.createDirectory(at: destination.deletingLastPathComponent(), withIntermediateDirectories: true)
                let copied = try FileIO.stream(file.url, copyTo: destination, cancel: cancel)
                try? fm.setAttributes([.modificationDate: Date(timeIntervalSince1970: file.mtime)], ofItemAtPath: destination.path)
                if let known = recorded[file.path], known.sha256 != copied.sha256 {
                    report.issues.append(Issue(path: file.path, reason: "Restored, but its contents no longer match what was backed up."))
                }
            } catch {
                if error is CancellationError { throw error }
                if FileIO.isOutOfSpace(error) { throw BackupError.outOfSpace(needed: 0, available: 0) }
                report.issues.append(Issue(path: file.path, reason: error.localizedDescription))
            }
            report.checked += 1
            onProgress(report.checked, scan.files.count)
        }
        return (output, report)
    }
}

/// What a backup occupies, for the storage view.
struct StorageReport: Equatable, Sendable {
    /// Bytes on the destination for the current copy (plain) or for all snapshots, each stored file counted once (snapshots).
    var backupBytes: Int64 = 0
    var files = 0
    /// Plain copy: replaced versions kept aside.
    var previousBytes: Int64 = 0
    var previousVersions = 0
    /// Snapshots: what the snapshots would occupy without deduplication.
    var logicalBytes: Int64 = 0
    var snapshots = 0
    var free: Int64?

    var savedByDeduplication: Int64 { max(0, logicalBytes - backupBytes) }
}

enum Storage {
    static func report(layout: BackupLayout, source: String, cipher: Cipher? = nil) -> StorageReport {
        var report = StorageReport()
        report.free = FileIO.freeSpace(at: layout.root) ?? FileIO.freeSpace(at: layout.root.deletingLastPathComponent())
        switch layout.mode {
        case .mirror:
            if let state = try? FileIO.readJSON(StateFile.self, from: layout.state) {
                report.files = state.files.count
                report.backupBytes = state.files.values.reduce(0) { $0 + $1.size }
            }
            report.previousVersions = MirrorRestorer.versions(layout: layout).count
            report.previousBytes = FileIO.treeSize(layout.previousVersions)
        case .versioned:
            let mine = Repository.snapshots(in: layout.root, cipher: cipher).filter { $0.source == source }
            report.snapshots = mine.count
            report.files = mine.first?.files.count ?? 0
            report.backupBytes = Repository.storedBytes(mine)
            report.logicalBytes = mine.reduce(0) { $0 + $1.totalBytes }
        }
        return report
    }
}
