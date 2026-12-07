import Foundation

/// How a backup is laid out at the destination.
enum BackupMode: String, Codable, CaseIterable, Identifiable, Sendable {
    /// Ordinary folders and files, readable on any computer without iFetch.
    case mirror
    /// The portable `iFetchRepository` format: deduplicated, with point-in-time snapshots.
    case versioned

    var id: String { rawValue }
    var title: String { self == .mirror ? "Plain copy" : "Snapshots" }
    var symbol: String { self == .mirror ? "folder" : "clock.arrow.circlepath" }
    var detail: String {
        switch self {
        case .mirror:
            return "Normal folders and files you can open on any computer. Each run copies only what changed."
        case .versioned:
            return "Every run is a snapshot you can restore later. Identical files are stored once. Needs iFetch to read."
        }
    }
}

/// What a backup reads from.
enum PlanKind: String, Codable, Sendable {
    /// A folder chosen in the Files picker.
    case folder
    /// The photo library: every original, organised by month.
    case photos
}

/// A saved "back up this folder to that place" pairing.
///
/// Decoding is deliberately forgiving (see the extension below): a field
/// added in a later version must never make an older saved plan unreadable.
struct BackupPlan: Codable, Identifiable, Equatable, Sendable {
    var id = UUID()
    /// Display name, taken from the source folder.
    var name: String
    /// Folder (or state key) used at the destination. Stable so a reinstall resumes the same backup.
    var folderName: String
    var kind = PlanKind.folder
    /// Empty for a photo library backup.
    var sourceBookmark: Data
    /// `nil` means "On this iPhone" (the app's Documents folder, visible in Files).
    var destinationBookmark: Data?
    var destinationName: String
    var mode: BackupMode = .mirror
    /// Plain-copy mode only: move a file aside instead of overwriting it.
    var keepReplaced = true
    /// Relative paths to include. Empty means everything.
    var selection: [String] = []
    /// Name or path patterns to leave out, e.g. `*.tmp`, `node_modules`, `Old/Drafts`.
    var excludes: [String] = []
    /// Snapshot mode: keep only the newest N snapshots. 0 keeps all.
    var keepSnapshots = 0
    /// Plain-copy mode: delete replaced versions older than N days. 0 keeps them forever.
    var keepPreviousDays = 0
    /// Snapshot mode only, fixed when the backup is created. The passphrase lives in the keychain.
    var encrypted = false
    var createdAt = Date()
    var lastRun: RunSummary?
}

extension BackupPlan {
    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(UUID.self, forKey: .id)
        name = try c.decode(String.self, forKey: .name)
        folderName = (try? c.decode(String.self, forKey: .folderName)) ?? PathSafety.sanitizedComponent(name)
        kind = (try? c.decode(PlanKind.self, forKey: .kind)) ?? .folder
        sourceBookmark = (try? c.decode(Data.self, forKey: .sourceBookmark)) ?? Data()
        destinationBookmark = try? c.decode(Data.self, forKey: .destinationBookmark)
        destinationName = (try? c.decode(String.self, forKey: .destinationName)) ?? "On this iPhone"
        mode = (try? c.decode(BackupMode.self, forKey: .mode)) ?? .mirror
        keepReplaced = (try? c.decode(Bool.self, forKey: .keepReplaced)) ?? true
        selection = (try? c.decode([String].self, forKey: .selection)) ?? []
        excludes = (try? c.decode([String].self, forKey: .excludes)) ?? []
        keepSnapshots = (try? c.decode(Int.self, forKey: .keepSnapshots)) ?? 0
        keepPreviousDays = (try? c.decode(Int.self, forKey: .keepPreviousDays)) ?? 0
        encrypted = (try? c.decode(Bool.self, forKey: .encrypted)) ?? false
        createdAt = (try? c.decode(Date.self, forKey: .createdAt)) ?? Date()
        lastRun = try? c.decode(RunSummary.self, forKey: .lastRun)
    }
}

/// Decodes an array one element at a time, so one unreadable entry costs that
/// entry and not the whole list.
struct LossyArray<Element: Decodable>: Decodable {
    var items: [Element] = []
    var dropped = 0

    private struct Anything: Decodable {}

    init(from decoder: Decoder) throws {
        var container = try decoder.unkeyedContainer()
        while !container.isAtEnd {
            if let item = try? container.decode(Element.self) { items.append(item); continue }
            dropped += 1
            // A failed decode does not advance the container; step over the entry.
            guard (try? container.decode(Anything.self)) != nil else { break }
        }
    }
}

struct Issue: Codable, Hashable, Sendable {
    let path: String
    let reason: String
}

enum Outcome: String, Codable, Sendable {
    case completed, completedWithIssues, paused, failed

    var title: String {
        switch self {
        case .completed: return "Backed up"
        case .completedWithIssues: return "Backed up with issues"
        case .paused: return "Paused"
        case .failed: return "Failed"
        }
    }
}

struct RunSummary: Codable, Equatable, Identifiable, Sendable {
    var id = UUID()
    var planID: UUID
    var planName: String
    var startedAt: Date
    var finishedAt: Date
    var outcome: Outcome
    var totalFiles: Int
    var totalBytes: Int64
    var copiedFiles: Int
    var copiedBytes: Int64
    var unchangedFiles: Int
    var issueCount: Int
    /// Capped; `issueCount` is the true total.
    var issues: [Issue]
    var message: String?
    var snapshotID: UUID?
    /// Space reclaimed by the plan's own keep-limits during this run.
    var freedBytes: Int64?
}

extension RunSummary {
    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = (try? c.decode(UUID.self, forKey: .id)) ?? UUID()
        planID = try c.decode(UUID.self, forKey: .planID)
        planName = (try? c.decode(String.self, forKey: .planName)) ?? "Backup"
        finishedAt = (try? c.decode(Date.self, forKey: .finishedAt)) ?? Date()
        startedAt = (try? c.decode(Date.self, forKey: .startedAt)) ?? finishedAt
        outcome = (try? c.decode(Outcome.self, forKey: .outcome)) ?? .failed
        totalFiles = (try? c.decode(Int.self, forKey: .totalFiles)) ?? 0
        totalBytes = (try? c.decode(Int64.self, forKey: .totalBytes)) ?? 0
        copiedFiles = (try? c.decode(Int.self, forKey: .copiedFiles)) ?? 0
        copiedBytes = (try? c.decode(Int64.self, forKey: .copiedBytes)) ?? 0
        unchangedFiles = (try? c.decode(Int.self, forKey: .unchangedFiles)) ?? 0
        issues = (try? c.decode([Issue].self, forKey: .issues)) ?? []
        issueCount = (try? c.decode(Int.self, forKey: .issueCount)) ?? issues.count
        message = try? c.decode(String.self, forKey: .message)
        snapshotID = try? c.decode(UUID.self, forKey: .snapshotID)
        freedBytes = try? c.decode(Int64.self, forKey: .freedBytes)
    }
}

/// What iFetch knows about one file it has already stored.
struct FileState: Codable, Equatable, Sendable {
    var size: Int64
    var mtime: Double
    var sha256: String
}

/// The per-backup record kept at the destination. In plain-copy mode this is
/// also the integrity manifest that "Verify" checks against.
struct StateFile: Codable, Sendable {
    var version = 1
    var source: String
    var updatedAt = Date()
    var files: [String: FileState] = [:]
}

// MARK: - Portable repository (shared with shared/repository.py)

struct Entry: Codable, Equatable, Sendable {
    let path: String
    let sha256: String
    let bytes: Int64
}

struct PortableManifest: Codable, Identifiable, Equatable, Sendable {
    let version: Int
    let id: UUID
    let createdAt: String
    let source: String
    let files: [Entry]
    let directories: [String]
    /// Present and true when some files could not be read for this snapshot.
    var partial: Bool?
    /// Which backup wrote this snapshot (the app's plan ID). Several devices
    /// and tools can share one repository; automatic clean-up only ever
    /// touches snapshots carrying its own plan's ID. Absent in snapshots
    /// written by other tools.
    var origin: String?

    var totalBytes: Int64 { files.reduce(0) { $0 + $1.bytes } }
    var date: Date? { PortableManifest.parseDate(createdAt) }

    /// Accepts both Swift's `2026-12-01T21:00:00Z` and Python's
    /// `2026-12-01T21:00:00.123456+00:00`.
    static func parseDate(_ text: String) -> Date? {
        let plain = ISO8601DateFormatter()
        if let d = plain.date(from: text) { return d }
        let fractional = ISO8601DateFormatter()
        fractional.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        if let d = fractional.date(from: text) { return d }
        let stripped = text.replacingOccurrences(of: #"\.\d+"#, with: "", options: .regularExpression)
        return plain.date(from: stripped)
    }
}

// MARK: - Errors

enum BackupError: LocalizedError, Equatable {
    case accessLost(String)
    case overlapping
    case unsafePath(String)
    case destinationUnavailable
    case sourceUnavailable
    case outOfSpace(needed: Int64, available: Int64)
    case changedDuringCopy
    case integrity(String)
    case tooManyFailures
    case notFound(String)
    case photosDenied
    case wrongPassphrase
    case passphraseNeeded
    case unreadableSnapshots(Int)
    case busy(String)

    var errorDescription: String? {
        switch self {
        case .accessLost(let name):
            return "iFetch no longer has access to “\(name)”. Choose the folder again."
        case .overlapping:
            return "The backup destination is inside the folder being backed up (or the other way round). Choose a different destination."
        case .unsafePath(let path):
            return "Unsafe file path: \(path)"
        case .destinationUnavailable:
            return "The destination disappeared. Reconnect the drive or network share, then resume."
        case .sourceUnavailable:
            return "The source folder is no longer reachable. Check the connection, then resume."
        case .outOfSpace(let needed, let available):
            if needed > 0 {
                let f = ByteCountFormatter()
                f.countStyle = .file
                return "Not enough space at the destination: \(f.string(fromByteCount: needed)) needed, \(f.string(fromByteCount: available)) free."
            }
            return "The destination is full."
        case .changedDuringCopy:
            return "The file changed while it was being copied."
        case .integrity(let path):
            return "Integrity check failed: \(path)"
        case .tooManyFailures:
            return "Too many files failed in a row, so the backup stopped. Check the source and destination, then resume."
        case .notFound(let what):
            return "\(what) was not found."
        case .unreadableSnapshots(let count):
            return "Nothing was deleted. \(count) item\(count == 1 ? "" : "s") in the backup's snapshots folder could not be read, so iFetch cannot tell which stored files are still needed. Make sure the drive is fully connected (and, on iCloud, fully downloaded), then try again."
        case .busy(let what):
            return "\(what) is still in progress. Wait for it to finish, then try again."
        case .wrongPassphrase:
            return "That passphrase does not open this encrypted backup. Open the backup, tap Edit, and enter the passphrase it was created with."
        case .passphraseNeeded:
            return "This encrypted backup needs its passphrase on this iPhone. Open the backup, tap Edit, and enter it."
        case .photosDenied:
            return "iFetch is not allowed to read your photos. Allow it in Settings › Privacy & Security › Photos › iFetch, then try again."
        }
    }
}
