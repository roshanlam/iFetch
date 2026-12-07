import Foundation
import Network
import UIKit

/// A small rolling log of what backups did, kept on the device. It is never
/// sent anywhere; the user can export it from Settings to attach to a report.
enum Log {
    static var url = URL.applicationSupportDirectory.appendingPathComponent("iFetch", isDirectory: true).appendingPathComponent("diagnostics.log")
    static let limit = 400_000
    private static let queue = DispatchQueue(label: "ifetch.log")

    static func write(_ text: String) {
        let line = "\(ISO8601DateFormatter().string(from: Date())) \(text)\n"
        queue.async {
            let fm = FileManager.default
            try? fm.createDirectory(at: url.deletingLastPathComponent(), withIntermediateDirectories: true)
            if let size = FileIO.size(of: url), size > Int64(limit), let data = try? Data(contentsOf: url) {
                // Keep the newer half, starting at a line boundary.
                let tail = data.suffix(limit / 2)
                let start = tail.firstIndex(of: 0x0A).map { tail.index(after: $0) } ?? tail.startIndex
                try? Data(tail[start...]).write(to: url, options: .atomic)
            }
            if let handle = try? FileHandle(forWritingTo: url) {
                defer { try? handle.close() }
                _ = try? handle.seekToEnd()
                try? handle.write(contentsOf: Data(line.utf8))
            } else {
                try? Data(line.utf8).write(to: url, options: .atomic)
            }
        }
    }

    /// Waits for pending lines; used before exporting and in tests.
    static func flush() { queue.sync {} }

    /// A copy of the log with a header describing the app and device.
    @MainActor
    static func export() -> URL {
        flush()
        let info = Bundle.main.infoDictionary
        let header = """
        iFetch \(info?["CFBundleShortVersionString"] as? String ?? "?") (\(info?["CFBundleVersion"] as? String ?? "?"))
        \(UIDevice.current.systemName) \(UIDevice.current.systemVersion), \(UIDevice.current.model)
        Exported \(ISO8601DateFormatter().string(from: Date()))
        This file lists backup runs and the names of files that could not be backed up. It contains no file contents.

        """
        let body = (try? String(contentsOf: url, encoding: .utf8)) ?? "(nothing logged yet)\n"
        let out = FileManager.default.temporaryDirectory.appendingPathComponent("iFetch diagnostics.txt")
        try? (header + body).write(to: out, atomically: true, encoding: .utf8)
        return out
    }
}

/// "Only on Wi-Fi" and "only while charging".
@MainActor
final class Conditions {
    static let shared = Conditions()
    private let monitor = NWPathMonitor()
    private var path: NWPath?

    private init() {
        monitor.pathUpdateHandler = { [weak self] path in Task { @MainActor in self?.path = path } }
        monitor.start(queue: DispatchQueue(label: "ifetch.network"))
        UIDevice.current.isBatteryMonitoringEnabled = true
    }

    /// Why a backup should wait, or nil when it can go ahead.
    func unmet(wifiOnly: Bool, chargingOnly: Bool) -> String? {
        Self.unmet(wifiOnly: wifiOnly, chargingOnly: chargingOnly,
                   expensive: (path ?? monitor.currentPath).isExpensive, battery: UIDevice.current.batteryState)
    }

    nonisolated static func unmet(wifiOnly: Bool, chargingOnly: Bool, expensive: Bool, battery: UIDevice.BatteryState) -> String? {
        if wifiOnly && expensive { return "This iPhone is using mobile data or a personal hotspot, and backups are set to wait for Wi-Fi." }
        // "Unknown" is what the simulator and some iPads report; it is not a reason to refuse.
        if chargingOnly && battery == .unplugged { return "This iPhone is not charging, and backups are set to wait for power." }
        return nil
    }
}
