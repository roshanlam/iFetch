import Foundation

enum PathSafety {
    /// System clutter and iFetch's own bookkeeping; never backed up.
    static let skippedNames: Set<String> = [
        ".DS_Store", ".Trash", ".Trashes", ".TemporaryItems", ".Spotlight-V100",
        ".fseventsd", ".DocumentRevisions-V100", ".ifetch", previousVersionsFolder,
    ]
    static let previousVersionsFolder = "_iFetch Previous Versions"

    static func isSafeRelative(_ path: String) -> Bool {
        guard !path.isEmpty, !path.hasPrefix("/"), !path.contains("\0") else { return false }
        return path.split(separator: "/", omittingEmptySubsequences: false)
            .allSatisfy { !$0.isEmpty && $0 != "." && $0 != ".." }
    }

    /// Joins a relative path onto `base`, refusing anything that could leave it.
    static func resolve(_ path: String, under base: URL) throws -> URL {
        guard isSafeRelative(path) else { throw BackupError.unsafePath(path) }
        var url = base
        for part in path.split(separator: "/") { url.appendPathComponent(String(part), isDirectory: false) }
        return url
    }

    /// True when one location contains (or is) the other.
    static func overlaps(_ a: URL, _ b: URL) -> Bool {
        let x = a.standardizedFileURL.resolvingSymlinksInPath().path
        let y = b.standardizedFileURL.resolvingSymlinksInPath().path
        return x == y || x.hasPrefix(y + "/") || y.hasPrefix(x + "/")
    }

    private static let forbidden = CharacterSet(charactersIn: "\\:*?\"<>|").union(.controlCharacters)
    private static let reserved: Set<String> = {
        var names: Set<String> = ["CON", "PRN", "AUX", "NUL"]
        for i in 1...9 { names.insert("COM\(i)"); names.insert("LPT\(i)") }
        return names
    }()

    /// A name that exFAT, FAT32 and SMB shares will all accept.
    static func sanitizedComponent(_ name: String) -> String {
        var out = String(String.UnicodeScalarView(name.unicodeScalars.map { forbidden.contains($0) ? "_" : $0 }))
        while let last = out.last, last == "." || last == " " { out.removeLast(); out.append("_"); if out.allSatisfy({ $0 == "_" }) { break } }
        if out.isEmpty { out = "_" }
        let stem = out.split(separator: ".", maxSplits: 1).first.map(String.init) ?? out
        if reserved.contains(stem.uppercased()) { out = "_" + out }
        return out
    }

    static func sanitizedRelative(_ path: String) -> String {
        path.split(separator: "/").map { sanitizedComponent(String($0)) }.joined(separator: "/")
    }
}

/// A thread-safe "please stop" flag shared between the UI and blocking file work.
final class CancelToken: @unchecked Sendable {
    private let lock = NSLock()
    private var cancelled = false
    var isCancelled: Bool { lock.lock(); defer { lock.unlock() }; return cancelled }
    func cancel() { lock.lock(); cancelled = true; lock.unlock() }
    func check() throws { if isCancelled { throw CancellationError() } }
}
