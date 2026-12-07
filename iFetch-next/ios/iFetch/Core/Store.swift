import Foundation
import Security

/// Plans and run history, kept as two small JSON files in Application Support.
struct Store {
    let directory: URL

    init(directory: URL = URL.applicationSupportDirectory.appendingPathComponent("iFetch", isDirectory: true)) {
        self.directory = directory
    }

    private var plansURL: URL { directory.appendingPathComponent("plans.json") }
    private var historyURL: URL { directory.appendingPathComponent("history.json") }

    private var markerURL: URL { directory.appendingPathComponent("running.json") }

    /// Reads a saved list. Anything that cannot be read is never silently
    /// replaced: the file is first copied aside, and `keptCopy` names the copy.
    private func load<T: Decodable>(_ type: T.Type, from url: URL) -> (items: [T], keptCopy: String?) {
        guard FileManager.default.fileExists(atPath: url.path) else { return ([], nil) }
        let decoded = try? FileIO.readJSON(LossyArray<T>.self, from: url)
        if let decoded, decoded.dropped == 0 { return (decoded.items, nil) }
        let formatter = DateFormatter()
        formatter.locale = Locale(identifier: "en_US_POSIX")
        formatter.dateFormat = "yyyy-MM-dd HH.mm.ss"
        let name = "\(url.deletingPathExtension().lastPathComponent) unreadable \(formatter.string(from: Date())).json"
        try? FileManager.default.copyItem(at: url, to: directory.appendingPathComponent(name))
        return (decoded?.items ?? [], name)
    }

    func loadPlansChecked() -> (items: [BackupPlan], keptCopy: String?) { load(BackupPlan.self, from: plansURL) }
    func loadPlans() -> [BackupPlan] { loadPlansChecked().items }
    func savePlans(_ plans: [BackupPlan]) throws { try FileIO.writeJSON(plans, to: plansURL) }
    func loadHistory() -> [RunSummary] { load(RunSummary.self, from: historyURL).items }
    func saveHistory(_ history: [RunSummary]) throws { try FileIO.writeJSON(history, to: historyURL) }

    /// Written while a backup runs and removed when it ends, so a run that was
    /// cut off (app killed, phone restarted) can be reported honestly next time.
    struct RunMarker: Codable, Equatable { var planID: UUID; var startedAt: Date }
    func setMarker(_ marker: RunMarker?) {
        if let marker { try? FileIO.writeJSON(marker, to: markerURL) } else { try? FileManager.default.removeItem(at: markerURL) }
    }
    func loadMarker() -> RunMarker? { try? FileIO.readJSON(RunMarker.self, from: markerURL) }
}

/// Security-scoped bookmarks are how iOS lets an app return to a folder the
/// user picked. They go stale (drive re-plugged, provider updated); a stale
/// one usually still resolves and only needs saving again.
enum Bookmarks {
    /// Call while access to `url` is active (right after the picker returns it).
    static func make(for url: URL) throws -> Data {
        try url.bookmarkData(options: [], includingResourceValuesForKeys: nil, relativeTo: nil)
    }

    /// Resolves a bookmark and starts access. Call `close()` when finished.
    static func open(_ data: Data, name: String) throws -> ScopedURL {
        var stale = false
        guard let url = try? URL(resolvingBookmarkData: data, options: [], relativeTo: nil, bookmarkDataIsStale: &stale) else {
            throw BackupError.accessLost(name)
        }
        // Folders inside the app's own container are not security-scoped, so
        // "false" there is not a refusal.
        let started = url.startAccessingSecurityScopedResource()
        guard started || FileManager.default.isReadableFile(atPath: url.path) else { throw BackupError.accessLost(name) }
        return ScopedURL(url: url, started: started, refreshed: stale ? try? make(for: url) : nil)
    }
}

struct ScopedURL: Sendable {
    let url: URL
    let started: Bool
    /// A replacement bookmark to save, when the old one had gone stale.
    let refreshed: Data?
    func close() { if started { url.stopAccessingSecurityScopedResource() } }
}

/// The server access token is the only secret the app holds.
enum Keychain {
    private static let service = "ifetch.remote"

    static func set(_ value: String?, account: String) {
        let query: [String: Any] = [kSecClass as String: kSecClassGenericPassword, kSecAttrService as String: service, kSecAttrAccount as String: account]
        SecItemDelete(query as CFDictionary)
        guard let value else { return }
        var item = query
        item[kSecValueData as String] = Data(value.utf8)
        item[kSecAttrAccessible as String] = kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly
        SecItemAdd(item as CFDictionary, nil)
    }

    static func get(account: String) -> String? {
        let query: [String: Any] = [kSecClass as String: kSecClassGenericPassword, kSecAttrService as String: service, kSecAttrAccount as String: account,
                                    kSecReturnData as String: true, kSecMatchLimit as String: kSecMatchLimitOne]
        var out: CFTypeRef?
        guard SecItemCopyMatching(query as CFDictionary, &out) == errSecSuccess, let data = out as? Data else { return nil }
        return String(data: data, encoding: .utf8)
    }
}
