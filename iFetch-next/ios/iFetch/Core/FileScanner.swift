import Foundation

struct ScannedFile: Sendable {
    let path: String
    let url: URL
    let size: Int64
    let mtime: Double
    /// In iCloud but not downloaded to this device when the scan saw it.
    let dataless: Bool
    /// Set when the item is a photo library resource rather than a file. `size` is then -1 (not known until exported).
    var photo: PhotoRef? = nil
}

/// Patterns the user asked to leave out. A pattern without a slash is matched
/// against each file and folder name (`*.tmp`, `node_modules`); one with a
/// slash is matched against the path from the top of the backup (`Old/Drafts`).
enum Exclusions {
    static func clean(_ patterns: [String]) -> [String] {
        patterns.map { $0.trimmingCharacters(in: .whitespaces) }
            .map { $0.hasSuffix("/") ? String($0.dropLast()) : $0 }
            .map { $0.hasPrefix("/") ? String($0.dropFirst()) : $0 }
            .filter { !$0.isEmpty }
    }

    static func matches(path: String, name: String, patterns: [String]) -> Bool {
        patterns.contains { pattern in
            pattern.contains("/")
                ? fnmatch(pattern, path, FNM_CASEFOLD) == 0
                : fnmatch(pattern, name, FNM_CASEFOLD) == 0
        }
    }
}

struct ScanResult: Sendable {
    var files: [ScannedFile] = []
    var directories: [String] = []
    var skipped: [Issue] = []
    var totalBytes: Int64 { files.reduce(0) { $0 + max(0, $1.size) } }
}

/// One row in the "choose what to include" browser.
struct Listing: Identifiable, Hashable, Sendable {
    var id: String { path }
    let path: String
    let name: String
    let isDirectory: Bool
    let size: Int64
}

enum FileScanner {
    private static let keys: [URLResourceKey] = [
        .isDirectoryKey, .isRegularFileKey, .isSymbolicLinkKey, .fileSizeKey,
        .contentModificationDateKey, .ubiquitousItemDownloadingStatusKey,
    ]

    static func includes(_ path: String, selection: [String]) -> Bool {
        selection.isEmpty || selection.contains { path == $0 || path.hasPrefix($0 + "/") }
    }

    /// Walks the tree one directory at a time. A folder that cannot be read is
    /// reported and skipped; it does not abort the backup of everything else.
    static func scan(root: URL, selection: [String] = [], excludes: [String] = [], cancel: CancelToken,
                     onProgress: (Int) -> Void = { _ in }) throws -> ScanResult {
        let fm = FileManager.default
        let excludes = Exclusions.clean(excludes)
        var result = ScanResult()
        var stack: [(URL, String)] = [(root, "")]
        while let (directory, prefix) = stack.popLast() {
            try cancel.check()
            let children: [URL]
            do {
                children = try fm.contentsOfDirectory(at: directory, includingPropertiesForKeys: keys, options: [])
            } catch {
                if prefix.isEmpty { throw error }
                result.skipped.append(Issue(path: prefix, reason: "Folder could not be read: \(error.localizedDescription)"))
                continue
            }
            for child in children {
                let name = child.lastPathComponent
                if PathSafety.skippedNames.contains(name) { continue }
                let path = prefix.isEmpty ? name : prefix + "/" + name
                guard PathSafety.isSafeRelative(path) else {
                    result.skipped.append(Issue(path: path, reason: "Unsupported file name."))
                    continue
                }
                if !excludes.isEmpty, Exclusions.matches(path: path, name: name, patterns: excludes) { continue }
                let included = includes(path, selection: selection)
                guard let values = try? child.resourceValues(forKeys: Set(keys)) else {
                    if included { result.skipped.append(Issue(path: path, reason: "Could not be inspected.")) }
                    continue
                }
                if values.isSymbolicLink == true {
                    if included { result.skipped.append(Issue(path: path, reason: "Links are not backed up.")) }
                } else if values.isDirectory == true {
                    if included { result.directories.append(path) }
                    if included || selection.contains(where: { $0.hasPrefix(path + "/") }) { stack.append((child, path)) }
                } else if values.isRegularFile == true {
                    guard included else { continue }
                    result.files.append(ScannedFile(
                        path: path, url: child, size: Int64(values.fileSize ?? 0),
                        mtime: values.contentModificationDate?.timeIntervalSince1970 ?? 0,
                        dataless: values.ubiquitousItemDownloadingStatus == .notDownloaded))
                    if result.files.count % 200 == 0 { onProgress(result.files.count) }
                } else if included {
                    result.skipped.append(Issue(path: path, reason: "Not a regular file."))
                }
            }
        }
        result.files.sort { $0.path < $1.path }
        result.directories.sort()
        onProgress(result.files.count)
        return result
    }

    /// The immediate children of `relative` inside `root`, folders first.
    static func list(root: URL, relative: String) throws -> [Listing] {
        let directory = relative.isEmpty ? root : try PathSafety.resolve(relative, under: root)
        let children = try FileManager.default.contentsOfDirectory(
            at: directory, includingPropertiesForKeys: [.isDirectoryKey, .fileSizeKey, .isSymbolicLinkKey], options: [])
        return children.compactMap { child -> Listing? in
            let name = child.lastPathComponent
            guard !PathSafety.skippedNames.contains(name),
                  let values = try? child.resourceValues(forKeys: [.isDirectoryKey, .fileSizeKey, .isSymbolicLinkKey]),
                  values.isSymbolicLink != true else { return nil }
            let path = relative.isEmpty ? name : relative + "/" + name
            return Listing(path: path, name: name, isDirectory: values.isDirectory == true, size: Int64(values.fileSize ?? 0))
        }.sorted {
            $0.isDirectory != $1.isDirectory ? $0.isDirectory : $0.name.localizedStandardCompare($1.name) == .orderedAscending
        }
    }
}
