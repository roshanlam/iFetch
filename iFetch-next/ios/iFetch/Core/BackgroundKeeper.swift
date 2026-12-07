import UIKit
import BackgroundTasks
import UserNotifications

/// Keeps a backup alive when the user leaves the app.
///
/// iOS suspends apps shortly after they leave the screen. On iOS 26 and later
/// a user-started job can ask to continue (`BGContinuedProcessingTask`), with
/// the system showing its progress. Earlier versions only grant a short grace
/// period, so there the run pauses cleanly and resumes when the app returns.
@MainActor
final class BackgroundKeeper {
    private var grace = UIBackgroundTaskIdentifier.invalid
    /// iOS terminates an app that registers the same identifier twice, so this is per process.
    private static var registered = false
    private static weak var current: BackgroundKeeper?
    private var continued: AnyObject?
    /// Called when iOS takes the runtime away; the owner should pause the run.
    var onExpire: (() -> Void)?
    /// True when the system has granted continued background processing.
    private(set) var hasContinuedTask = false
    private var active = false

    private var identifier: String { (Bundle.main.bundleIdentifier ?? "ifetch") + ".backup" }

    func begin(title: String, keepAwake: Bool) {
        active = true
        UIApplication.shared.isIdleTimerDisabled = keepAwake
        if grace == .invalid {
            grace = UIApplication.shared.beginBackgroundTask(withName: "iFetch backup") { [weak self] in
                Task { @MainActor in
                    guard let self else { return }
                    if !self.hasContinuedTask { self.onExpire?() }
                    self.endGrace()
                }
            }
        }
        if #available(iOS 26.0, *) { requestContinued(title: title) }
    }

    func update(fraction: Double?, subtitle: String) {
        if #available(iOS 26.0, *), let task = continued as? BGContinuedProcessingTask {
            task.progress.totalUnitCount = 1000
            task.progress.completedUnitCount = Int64((fraction ?? 0) * 1000)
            task.updateTitle(task.title, subtitle: subtitle)
        }
    }

    func end(success: Bool) {
        active = false
        UIApplication.shared.isIdleTimerDisabled = false
        if #available(iOS 26.0, *), let task = continued as? BGContinuedProcessingTask {
            task.setTaskCompleted(success: success)
        }
        continued = nil
        hasContinuedTask = false
        endGrace()
    }

    private func endGrace() {
        guard grace != .invalid else { return }
        UIApplication.shared.endBackgroundTask(grace)
        grace = .invalid
    }

    @available(iOS 26.0, *)
    private func requestContinued(title: String) {
        BackgroundKeeper.current = self
        if !BackgroundKeeper.registered {
            BackgroundKeeper.registered = BGTaskScheduler.shared.register(forTaskWithIdentifier: identifier, using: .main) { task in
                guard let task = task as? BGContinuedProcessingTask else { return }
                MainActor.assumeIsolated {
                    // The backup may already be over by the time iOS grants this.
                    guard let keeper = BackgroundKeeper.current, keeper.active else { task.setTaskCompleted(success: false); return }
                    keeper.continued = task
                    keeper.hasContinuedTask = true
                    task.expirationHandler = {
                        Task { @MainActor in
                            BackgroundKeeper.current?.hasContinuedTask = false
                            BackgroundKeeper.current?.onExpire?()
                        }
                    }
                }
            }
        }
        guard BackgroundKeeper.registered else { return }
        let request = BGContinuedProcessingTaskRequest(identifier: identifier, title: title, subtitle: "Starting…")
        request.strategy = .fail
        // Not every device or moment allows this; the grace period above still applies.
        try? BGTaskScheduler.shared.submit(request)
    }
}

enum Notifier {
    static func requestPermission() async -> Bool {
        (try? await UNUserNotificationCenter.current().requestAuthorization(options: [.alert, .sound])) ?? false
    }

    static func post(title: String, body: String) {
        let content = UNMutableNotificationContent()
        content.title = title
        content.body = body
        content.sound = .default
        UNUserNotificationCenter.current().add(UNNotificationRequest(identifier: UUID().uuidString, content: content, trigger: nil))
    }
}
