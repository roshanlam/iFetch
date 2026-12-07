import Foundation
import CryptoKit

enum FileIO {
    static let chunk = 1024 * 1024

    /// Blocking file work runs here rather than on Swift's cooperative pool,
    /// which file coordination and slow network shares would otherwise starve.
    static let queue = DispatchQueue(label: "ifetch.io", qos: .userInitiated, attributes: .concurrent)

    static func blocking<T: Sendable>(_ work: @escaping @Sendable () -> T) async -> T {
        await withCheckedContinuation { continuation in queue.async { continuation.resume(returning: work()) } }
    }

    static func hex(_ digest: SHA256.Digest) -> String { digest.map { String(format: "%02x", $0) }.joined() }

    /// Reads `source` once, hashing it and (optionally) writing it to `copy`.
    static func stream(_ source: URL, copyTo copy: URL? = nil, cancel: CancelToken,
                       onBytes: (Int64) -> Void = { _ in }) throws -> (sha256: String, bytes: Int64) {
        let input = try FileHandle(forReadingFrom: source)
        defer { try? input.close() }
        var output: FileHandle?
        if let copy {
            guard FileManager.default.createFile(atPath: copy.path, contents: nil) else {
                throw CocoaError(.fileWriteUnknown, userInfo: [NSFilePathErrorKey: copy.path])
            }
            output = try FileHandle(forWritingTo: copy)
        }
        defer { try? output?.close() }
        var sha = SHA256()
        var total: Int64 = 0
        var finished = false
        while !finished {
            try cancel.check()
            try autoreleasepool {
                guard let data = try input.read(upToCount: chunk), !data.isEmpty else { finished = true; return }
                sha.update(data: data)
                try output?.write(contentsOf: data)
                total += Int64(data.count)
                onBytes(Int64(data.count))
            }
        }
        try output?.synchronize()
        return (hex(sha.finalize()), total)
    }

    /// Reads through NSFileCoordinator, which is what makes iCloud download a
    /// file that is not on the device yet and keeps providers from changing it mid-read.
    static func coordinatedRead<T>(_ url: URL, _ body: (URL) throws -> T) throws -> T {
        var coordinationError: NSError?
        var result: Result<T, Error>?
        NSFileCoordinator().coordinate(readingItemAt: url, options: .withoutChanges, error: &coordinationError) { readable in
            result = Result { try body(readable) }
        }
        if let coordinationError { throw coordinationError }
        guard let result else { throw CocoaError(.fileReadUnknown) }
        return try result.get()
    }

    static func size(of url: URL) -> Int64? {
        guard let attributes = try? FileManager.default.attributesOfItem(atPath: url.path),
              (attributes[.type] as? FileAttributeType) == .typeRegular,
              let size = attributes[.size] as? NSNumber else { return nil }
        return size.int64Value
    }

    static func stat(_ url: URL) throws -> (size: Int64, mtime: Double) {
        let attributes = try FileManager.default.attributesOfItem(atPath: url.path)
        let size = (attributes[.size] as? NSNumber)?.int64Value ?? 0
        let mtime = (attributes[.modificationDate] as? Date)?.timeIntervalSince1970 ?? 0
        return (size, mtime)
    }

    /// Free space at `url`, or nil when the provider does not say.
    static func freeSpace(at url: URL) -> Int64? {
        let values = try? url.resourceValues(forKeys: [.volumeAvailableCapacityForImportantUsageKey, .volumeAvailableCapacityKey])
        if let important = values?.volumeAvailableCapacityForImportantUsage, important > 0 { return important }
        if let plain = values?.volumeAvailableCapacity, plain > 0 { return Int64(plain) }
        return nil
    }

    /// USB sticks and network shares often reject characters iCloud allows.
    static func acceptsAnyName(in folder: URL) -> Bool {
        let probe = folder.appendingPathComponent("probe:\"?*<>|.tmp")
        defer { try? FileManager.default.removeItem(at: probe) }
        return FileManager.default.createFile(atPath: probe.path, contents: Data())
    }

    /// Whether `folder`'s volume treats "A.txt" and "a.txt" as the same file.
    static func isCaseInsensitive(in folder: URL) -> Bool {
        let fm = FileManager.default
        let name = "CaseProbe-" + UUID().uuidString
        let probe = folder.appendingPathComponent(name)
        defer { try? fm.removeItem(at: probe) }
        guard fm.createFile(atPath: probe.path, contents: Data()) else { return false }
        return fm.fileExists(atPath: folder.appendingPathComponent(name.lowercased()).path)
    }

    /// Total size of the regular files under `folder`.
    static func treeSize(_ folder: URL) -> Int64 {
        guard let walker = FileManager.default.enumerator(at: folder, includingPropertiesForKeys: [.fileSizeKey, .isRegularFileKey]) else { return 0 }
        var total: Int64 = 0
        for case let url as URL in walker {
            let values = try? url.resourceValues(forKeys: [.fileSizeKey, .isRegularFileKey])
            if values?.isRegularFile == true { total += Int64(values?.fileSize ?? 0) }
        }
        return total
    }

    static func isOutOfSpace(_ error: Error) -> Bool {
        var current: NSError? = error as NSError
        while let e = current {
            if e.domain == NSCocoaErrorDomain && e.code == NSFileWriteOutOfSpaceError { return true }
            if e.domain == NSPOSIXErrorDomain && (e.code == Int(ENOSPC) || e.code == Int(EDQUOT)) { return true }
            current = e.userInfo[NSUnderlyingErrorKey] as? NSError
        }
        return false
    }

    static func writeJSON<T: Encodable>(_ value: T, to url: URL, pretty: Bool = false) throws {
        let encoder = JSONEncoder()
        encoder.dateEncodingStrategy = .iso8601
        encoder.outputFormatting = pretty ? [.prettyPrinted, .sortedKeys] : [.sortedKeys]
        try FileManager.default.createDirectory(at: url.deletingLastPathComponent(), withIntermediateDirectories: true)
        try encoder.encode(value).write(to: url, options: .atomic)
    }

    static func readJSON<T: Decodable>(_ type: T.Type, from url: URL) throws -> T {
        let decoder = JSONDecoder()
        decoder.dateDecodingStrategy = .iso8601
        return try decoder.decode(type, from: Data(contentsOf: url))
    }
}
