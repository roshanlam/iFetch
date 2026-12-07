import SwiftUI
import AppIntents

/// A long operation other than a backup (verify, restore) shown in the UI.
struct Activity: Equatable {
    var title: String
    var done = 0
    var total = 0
}

@MainActor
final class AppModel: ObservableObject {
    static let shared = AppModel()

    @Published private(set) var plans: [BackupPlan]
    @Published private(set) var history: [RunSummary]
    @Published private(set) var activePlanID: UUID?
    @Published private(set) var queued: [UUID] = []
    @Published private(set) var progress = EngineProgress()
    @Published private(set) var bytesPerSecond: Double = 0
    @Published private(set) var activity: Activity?
    @Published var alert: String?
    /// Set to open the New Backup sheet from elsewhere in the app.
    @Published var wantsNewBackup = false

    /// A start that the Wi-Fi or charging setting is holding back, for the UI to confirm.
    struct HeldStart: Equatable { var ids: [UUID]; var reason: String }
    @Published var heldStart: HeldStart?

    @Published var wifiOnly: Bool { didSet { defaults.set(wifiOnly, forKey: "wifiOnly") } }
    @Published var chargingOnly: Bool { didSet { defaults.set(chargingOnly, forKey: "chargingOnly") } }
    @Published var keepAwake: Bool { didSet { defaults.set(keepAwake, forKey: "keepAwake") } }
    @Published var notifyWhenDone: Bool { didSet { defaults.set(notifyWhenDone, forKey: "notifyWhenDone") } }

    private let store: Store
    private let defaults: UserDefaults
    private let keeper = BackgroundKeeper()
    private var cancel: CancelToken?
    private var activityCancel: CancelToken?
    private var ticker: Timer?
    private var pausedBySystem = false
    private var resumeWhenActive: [UUID] = []
    private var lastSample: (time: Date, bytes: Int64)?

    init(store: Store = Store(), defaults: UserDefaults = .standard) {
        self.store = store
        self.defaults = defaults
        let loaded = store.loadPlansChecked()
        plans = loaded.items
        history = store.loadHistory()
        wifiOnly = defaults.bool(forKey: "wifiOnly")
        chargingOnly = defaults.bool(forKey: "chargingOnly")
        keepAwake = defaults.object(forKey: "keepAwake") as? Bool ?? true
        notifyWhenDone = defaults.bool(forKey: "notifyWhenDone")
        keeper.onExpire = { [weak self] in
            guard let self, self.activePlanID != nil else { return }
            self.pausedBySystem = true
            self.cancel?.cancel()
        }
        if let copy = loaded.keptCopy {
            Log.write("plans file could not be fully read; kept a copy as \(copy)")
            alert = "Some saved backups could not be read, so they are missing from the list. Nothing you backed up was touched. Set the backup up again with the same folder and destination and it carries on where it left off. (A copy of the old list was kept for troubleshooting.)"
        }
        noteInterruptedRun()
    }

    /// A marker left behind means the last run never reached its end: the app
    /// was closed or the phone restarted. Say so instead of showing the run before it.
    private func noteInterruptedRun() {
        guard let marker = store.loadMarker() else { return }
        store.setMarker(nil)
        guard let index = plans.firstIndex(where: { $0.id == marker.planID }) else { return }
        let summary = RunSummary(
            planID: marker.planID, planName: plans[index].name, startedAt: marker.startedAt, finishedAt: Date(), outcome: .paused,
            totalFiles: 0, totalBytes: 0, copiedFiles: 0, copiedBytes: 0, unchangedFiles: 0, issueCount: 0, issues: [],
            message: "Interrupted when iFetch was closed. Resume to carry on; files already copied are not copied again.")
        plans[index].lastRun = summary
        history.insert(summary, at: 0)
        Log.write("run of \(plans[index].folderName) was interrupted (started \(marker.startedAt))")
        persist()
    }

    var isRunning: Bool { activePlanID != nil }
    func plan(_ id: UUID) -> BackupPlan? { plans.first { $0.id == id } }

    /// Seconds left at the current speed, when that can be estimated honestly.
    var secondsRemaining: Double? {
        guard progress.phase == .copying, bytesPerSecond > 1024 else { return nil }
        return Double(max(0, progress.bytesTotal - progress.bytesDone)) / bytesPerSecond
    }

    // MARK: Plans

    @discardableResult
    func addPlan(name: String, source: Data, destination: Data?, destinationName: String,
                 mode: BackupMode, keepReplaced: Bool, selection: [String], kind: PlanKind = .folder,
                 excludes: [String] = [], keepSnapshots: Int = 0, keepPreviousDays: Int = 0,
                 passphrase: String? = nil) -> BackupPlan {
        var folder = PathSafety.sanitizedComponent(name.isEmpty ? "Backup" : name)
        let taken = Set(plans.map { $0.folderName.lowercased() })
        var suffix = 2
        let original = folder
        while taken.contains(folder.lowercased()) { folder = "\(original) \(suffix)"; suffix += 1 }
        let plan = BackupPlan(name: name.isEmpty ? "Backup" : name, folderName: folder, kind: kind, sourceBookmark: source,
                              destinationBookmark: destination, destinationName: destinationName, mode: mode,
                              keepReplaced: keepReplaced, selection: selection, excludes: Exclusions.clean(excludes),
                              keepSnapshots: keepSnapshots, keepPreviousDays: keepPreviousDays,
                              encrypted: mode == .versioned && passphrase != nil)
        if plan.encrypted { setPassphrase(passphrase, for: plan.id) }
        plans.append(plan)
        persist()
        return plan
    }

    func update(_ plan: BackupPlan) {
        guard let index = plans.firstIndex(where: { $0.id == plan.id }) else { return }
        plans[index] = plan
        persist()
    }

    /// Removes the plan only. Files already backed up are never deleted here.
    func deletePlan(_ id: UUID) {
        guard activePlanID != id else { return }
        queued.removeAll { $0 == id }
        plans.removeAll { $0.id == id }
        setPassphrase(nil, for: id)
        persist()
    }

    private func persist() {
        do { try store.savePlans(plans); try store.saveHistory(history) } catch { alert = error.localizedDescription }
    }

    // MARK: Folder access

    /// Where a plan's backup lives, with access opened. Call `close` when done.
    func openDestination(_ plan: BackupPlan) throws -> (url: URL, close: @Sendable () -> Void) {
        guard let bookmark = plan.destinationBookmark else {
            let documents = URL.documentsDirectory
            try FileManager.default.createDirectory(at: documents, withIntermediateDirectories: true)
            return (documents, {})
        }
        let scoped = try Bookmarks.open(bookmark, name: plan.destinationName)
        if let refreshed = scoped.refreshed, var current = self.plan(plan.id) { current.destinationBookmark = refreshed; update(current) }
        return (scoped.url, { scoped.close() })
    }

    func openSource(_ plan: BackupPlan) throws -> ScopedURL {
        if plan.kind == .photos {
            guard PhotoLibrary.isAllowed else { throw BackupError.photosDenied }
            return ScopedURL(url: URL(fileURLWithPath: "/dev/null"), started: false, refreshed: nil)
        }
        let scoped = try Bookmarks.open(plan.sourceBookmark, name: plan.name)
        if let refreshed = scoped.refreshed, var current = self.plan(plan.id) { current.sourceBookmark = refreshed; update(current) }
        return scoped
    }

    func layout(for plan: BackupPlan, destination: URL) -> BackupLayout {
        BackupLayout(mode: plan.mode, destination: destination, folderName: plan.folderName, encrypted: plan.encrypted && plan.mode == .versioned)
    }

    // MARK: Passphrases (encrypted backups)

    /// Tests replace these to stay out of the real keychain.
    var readSecret: (String) -> String? = { Keychain.get(account: $0) }
    var writeSecret: (String?, String) -> Void = { Keychain.set($0, account: $1) }

    func setPassphrase(_ passphrase: String?, for id: UUID) { writeSecret(passphrase, "passphrase." + id.uuidString) }
    func hasPassphrase(for plan: BackupPlan) -> Bool { readSecret("passphrase." + plan.id.uuidString) != nil }

    /// Nil for an ordinary backup; throws when an encrypted one has no passphrase on this device.
    func passphrase(for plan: BackupPlan) throws -> String? {
        guard plan.encrypted, plan.mode == .versioned else { return nil }
        guard let secret = readSecret("passphrase." + plan.id.uuidString) else { throw BackupError.passphraseNeeded }
        return secret
    }

    /// Lowered in tests; the real work factor takes about a second per unlock.
    var kdfIterations = Cipher.defaultIterations

    // MARK: Running backups

    /// `force` skips the Wi-Fi and charging settings, for "Back Up Anyway".
    func start(_ id: UUID, force: Bool = false) {
        guard let plan = plan(id) else { return }
        // A snapshot being deleted and a backup deciding what is already
        // stored must never overlap on the same repository.
        if let activity { alert = BackupError.busy(activity.title).errorDescription; return }
        if !force, activePlanID != id, !queued.contains(id),
           let reason = Conditions.shared.unmet(wifiOnly: wifiOnly, chargingOnly: chargingOnly) {
            heldStart = HeldStart(ids: (heldStart?.ids ?? []).filter { $0 != id } + [id], reason: reason)
            return
        }
        if activePlanID != nil {
            if activePlanID != id, !queued.contains(id) { queued.append(id) }
            return
        }
        begin(plan)
    }

    func startAll(force: Bool = false) { plans.forEach { start($0.id, force: force) } }

    func startHeld() {
        let ids = heldStart?.ids ?? []
        heldStart = nil
        ids.forEach { start($0, force: true) }
    }

    func pause() {
        queued.removeAll()
        resumeWhenActive.removeAll()
        pausedBySystem = false
        cancel?.cancel()
    }

    func unqueue(_ id: UUID) { queued.removeAll { $0 == id } }

    /// Call when the app returns to the foreground: picks up what iOS interrupted.
    func didBecomeActive() {
        guard activePlanID == nil, !resumeWhenActive.isEmpty else { return }
        let pending = resumeWhenActive
        resumeWhenActive = []
        pending.forEach { start($0, force: true) }
    }

    private func begin(_ plan: BackupPlan) {
        let started = Date()
        let source: ScopedURL
        let destination: (url: URL, close: @Sendable () -> Void)
        let secret: String?
        do {
            secret = try passphrase(for: plan)
            source = try openSource(plan)
            do { destination = try openDestination(plan) } catch { source.close(); throw error }
        } catch {
            let empty = RunResult(outcome: .failed, progress: EngineProgress(), issues: [], message: error.localizedDescription)
            finish(plan.id, started: started, result: empty)
            return
        }
        let request = RunRequest(planID: plan.id, name: plan.folderName, folderName: plan.folderName, source: source.url,
                                 destination: destination.url, mode: plan.mode, keepReplaced: plan.keepReplaced, selection: plan.selection,
                                 kind: plan.kind, excludes: plan.excludes, keepSnapshots: plan.keepSnapshots, keepPreviousDays: plan.keepPreviousDays,
                                 passphrase: secret, kdfIterations: kdfIterations)
        store.setMarker(Store.RunMarker(planID: plan.id, startedAt: started))
        Log.write("start \(plan.folderName) kind=\(plan.kind.rawValue) mode=\(plan.mode.rawValue) to=\(plan.destinationBookmark == nil ? "this-device" : "external") encrypted=\(plan.encrypted)")
        let token = CancelToken()
        let box = ProgressBox()
        cancel = token
        activePlanID = plan.id
        progress = EngineProgress()
        bytesPerSecond = 0
        lastSample = nil
        pausedBySystem = false
        keeper.begin(title: "Backing up \(plan.name)", keepAwake: keepAwake)
        ticker = Timer.scheduledTimer(withTimeInterval: 0.5, repeats: true) { [weak self] _ in
            Task { @MainActor in self?.sample(box) }
        }
        Task {
            let result = await BackupEngine.run(request, cancel: token, box: box)
            source.close()
            destination.close()
            self.finish(plan.id, started: started, result: result)
        }
    }

    private func sample(_ box: ProgressBox) {
        let now = Date()
        let current = box.snapshot
        if let last = lastSample {
            let elapsed = now.timeIntervalSince(last.time)
            if elapsed > 0 {
                let instant = Double(max(0, current.transferred - last.bytes)) / elapsed
                bytesPerSecond = bytesPerSecond == 0 ? instant : bytesPerSecond * 0.8 + instant * 0.2
            }
        }
        lastSample = (now, current.transferred)
        progress = current
        keeper.update(fraction: current.fraction, subtitle: Format.progressLine(current))
    }

    private func finish(_ id: UUID, started: Date, result: RunResult) {
        ticker?.invalidate()
        ticker = nil
        cancel = nil
        progress = result.progress
        bytesPerSecond = 0
        let name = plan(id)?.name ?? "Backup"
        let p = result.progress
        let summary = RunSummary(
            planID: id, planName: name, startedAt: started, finishedAt: Date(), outcome: result.outcome,
            totalFiles: p.filesTotal, totalBytes: p.bytesTotal, copiedFiles: p.copiedFiles, copiedBytes: p.copiedBytes,
            unchangedFiles: p.unchanged, issueCount: max(p.issueCount, result.issues.count), issues: result.issues,
            message: result.message, snapshotID: result.snapshotID, freedBytes: result.freedBytes > 0 ? result.freedBytes : nil)
        store.setMarker(nil)
        Log.write("end \(plan(id)?.folderName ?? "?") \(result.outcome.rawValue) files=\(p.filesTotal) copied=\(p.copiedFiles) unchanged=\(p.unchanged) issues=\(summary.issueCount) bytes=\(p.copiedBytes) freed=\(result.freedBytes)\(result.message.map { " message=\($0)" } ?? "")")
        for issue in result.issues.prefix(30) { Log.write("  not backed up: \(issue.path): \(issue.reason)") }
        if let index = plans.firstIndex(where: { $0.id == id }) { plans[index].lastRun = summary }
        history.insert(summary, at: 0)
        if history.count > 100 { history.removeLast(history.count - 100) }
        persist()
        keeper.end(success: result.outcome == .completed || result.outcome == .completedWithIssues)
        activePlanID = nil

        if result.outcome == .paused && pausedBySystem {
            // iOS took the runtime away. Nothing is lost; carry on when the app is next opened.
            pausedBySystem = false
            resumeWhenActive = [id] + queued
            queued = []
            if notifyWhenDone { Notifier.post(title: "Backup paused", body: "Open iFetch to continue backing up \(name).") }
            return
        }
        if !queued.isEmpty, let next = plan(queued.removeFirst()) {
            begin(next)
            return
        }
        if notifyWhenDone, UIApplication.shared.applicationState != .active, result.outcome != .paused {
            Notifier.post(title: "\(name): \(result.outcome.title.lowercased())", body: Format.summaryLine(summary))
        }
    }

    // MARK: Verify, snapshots, restore

    func cancelActivity() { activityCancel?.cancel() }

    /// Runs blocking work against a plan's destination with progress reporting.
    private func perform<T: Sendable>(_ title: String, on plan: BackupPlan,
                                      _ work: @escaping @Sendable (BackupLayout, Cipher?, CancelToken, @escaping @Sendable (Int, Int) -> Void) throws -> T) async throws -> T {
        guard activity == nil else { throw CocoaError(.userCancelled) }
        let secret = try passphrase(for: plan)
        let destination = try openDestination(plan)
        defer { destination.close() }
        let layout = layout(for: plan, destination: destination.url)
        let token = CancelToken()
        activityCancel = token
        activity = Activity(title: title)
        defer { activity = nil; activityCancel = nil }
        let report: @Sendable (Int, Int) -> Void = { done, total in
            guard done % 20 == 0 || done == total else { return }
            Task { @MainActor in if self.activity != nil { self.activity?.done = done; self.activity?.total = total } }
        }
        return try await FileIO.blocking {
            Result {
                // Unlocking stretches the passphrase, which is slow on purpose; keep it off the main thread.
                let cipher = try secret.map { try Cipher.open(repository: layout.root, passphrase: $0, create: false) }
                return try work(layout, cipher, token, report)
            }
        }.get()
    }

    func snapshots(for plan: BackupPlan) async -> [PortableManifest] {
        guard plan.mode == .versioned, let destination = try? openDestination(plan) else { return [] }
        defer { destination.close() }
        let root = layout(for: plan, destination: destination.url).root
        let name = plan.folderName
        let secret = try? passphrase(for: plan)
        if plan.encrypted && secret == nil { return [] }
        return await FileIO.blocking {
            let cipher = secret.flatMap { try? Cipher.open(repository: root, passphrase: $0, create: false) }
            if secret != nil && cipher == nil { return [] }
            return Repository.snapshots(in: root, cipher: cipher).filter { $0.source == name }
        }
    }

    func verify(_ plan: BackupPlan, snapshot: PortableManifest? = nil) async throws -> VerifyReport {
        try await perform("Verifying \(plan.name)", on: plan) { layout, cipher, cancel, report in
            if let snapshot { return try Repository.verify(snapshot, in: layout.root, cipher: cipher, cancel: cancel, onProgress: report) }
            guard layout.mode == .mirror else { throw BackupError.notFound("A snapshot") }
            guard FileManager.default.fileExists(atPath: layout.state.path) else { throw BackupError.notFound("A completed backup") }
            return try MirrorVerifier.verify(layout: layout, cancel: cancel, onProgress: report)
        }
    }

    func restore(_ snapshot: PortableManifest, of plan: BackupPlan, into parent: URL) async throws -> (folder: String, report: VerifyReport) {
        let started = parent.startAccessingSecurityScopedResource()
        defer { if started { parent.stopAccessingSecurityScopedResource() } }
        return try await perform("Restoring \(plan.name)", on: plan) { layout, cipher, cancel, report in
            let restored = try Repository.restore(snapshot, from: layout.root, cipher: cipher, into: parent, cancel: cancel, onProgress: report)
            return (restored.folder.lastPathComponent, restored.report)
        }
    }

    func previousVersions(for plan: BackupPlan) async -> [MirrorRestorer.Version] {
        guard plan.mode == .mirror, let destination = try? openDestination(plan) else { return [] }
        defer { destination.close() }
        let layout = layout(for: plan, destination: destination.url)
        return await FileIO.blocking { MirrorRestorer.versions(layout: layout) }
    }

    /// Restores a plain-copy backup (or one dated set of replaced files) into a new folder.
    func restoreCopy(of plan: BackupPlan, version: String?, into parent: URL) async throws -> (folder: String, report: VerifyReport) {
        let started = parent.startAccessingSecurityScopedResource()
        defer { if started { parent.stopAccessingSecurityScopedResource() } }
        return try await perform("Restoring \(plan.name)", on: plan) { layout, _, cancel, report in
            let restored = try MirrorRestorer.restore(layout: layout, version: version, into: parent, cancel: cancel, onProgress: report)
            return (restored.folder.lastPathComponent, restored.report)
        }
    }

    func storage(for plan: BackupPlan) async -> StorageReport? {
        guard let destination = try? openDestination(plan) else { return nil }
        defer { destination.close() }
        let layout = layout(for: plan, destination: destination.url)
        let name = plan.folderName
        let secret = try? passphrase(for: plan)
        if plan.encrypted && secret == nil { return nil }
        return await FileIO.blocking {
            let cipher = secret.flatMap { try? Cipher.open(repository: layout.root, passphrase: $0, create: false) }
            if secret != nil && cipher == nil { return nil }
            return Storage.report(layout: layout, source: name, cipher: cipher)
        }
    }

    func delete(_ snapshot: PortableManifest, of plan: BackupPlan) async throws -> Int64 {
        guard activePlanID == nil else { throw CocoaError(.userCancelled) }
        return try await perform("Deleting snapshot", on: plan) { layout, cipher, _, _ in try Repository.delete(snapshot, in: layout.root, cipher: cipher) }
    }
}

// MARK: - Shortcuts

/// A backup, as Shortcuts sees it.
struct BackupEntity: AppEntity {
    static var typeDisplayRepresentation: TypeDisplayRepresentation = "Backup"
    static var defaultQuery = BackupQuery()
    var id: UUID
    var name: String
    var displayRepresentation: DisplayRepresentation { DisplayRepresentation(title: "\(name)") }
}

struct BackupQuery: EntityQuery {
    @MainActor
    func entities(for identifiers: [UUID]) async throws -> [BackupEntity] {
        AppModel.shared.plans.filter { identifiers.contains($0.id) }.map { BackupEntity(id: $0.id, name: $0.name) }
    }

    @MainActor
    func suggestedEntities() async throws -> [BackupEntity] {
        AppModel.shared.plans.map { BackupEntity(id: $0.id, name: $0.name) }
    }
}

/// Lets people automate backups ("every night when charging, run iFetch
/// backups") with a Shortcuts automation, which is the dependable way to
/// schedule work on iOS. Leave "Backup" empty to run all of them.
struct RunBackupsIntent: AppIntent {
    static var title: LocalizedStringResource = "Run iFetch Backups"
    static var description = IntentDescription("Opens iFetch and runs one backup, or every backup when none is chosen. Respects the Wi-Fi and charging settings.")
    static var openAppWhenRun = true

    @Parameter(title: "Backup", description: "Leave empty to run every backup.")
    var backup: BackupEntity?

    static var parameterSummary: some ParameterSummary { Summary("Run \(\.$backup)") }

    @MainActor
    func perform() async throws -> some IntentResult & ProvidesDialog {
        let model = AppModel.shared
        if let reason = Conditions.shared.unmet(wifiOnly: model.wifiOnly, chargingOnly: model.chargingOnly) {
            Log.write("shortcut run skipped: \(reason)")
            return .result(dialog: IntentDialog(stringLiteral: "Backup not started. " + reason))
        }
        if let backup {
            guard model.plan(backup.id) != nil else { return .result(dialog: "That backup no longer exists in iFetch.") }
            model.start(backup.id, force: true)
            return .result(dialog: IntentDialog(stringLiteral: "Backing up \(backup.name)."))
        }
        model.startAll(force: true)
        return .result(dialog: "Running your iFetch backups.")
    }
}

struct iFetchShortcuts: AppShortcutsProvider {
    static var appShortcuts: [AppShortcut] {
        AppShortcut(intent: RunBackupsIntent(),
                    phrases: ["Run \(.applicationName) backups", "Back up with \(.applicationName)"],
                    shortTitle: "Run Backups", systemImageName: "arrow.triangle.2.circlepath")
    }
}

// MARK: - Formatting

enum Format {
    static func bytes(_ count: Int64) -> String { ByteCountFormatter.string(fromByteCount: count, countStyle: .file) }

    static func progressLine(_ p: EngineProgress) -> String {
        switch p.phase {
        case .preparing: return "Preparing…"
        case .scanning: return p.scanned > 0 ? "Looking through files… \(p.scanned) found" : "Looking through files…"
        case .copying: return "\(p.filesDone) of \(p.filesTotal) files · \(bytes(p.bytesDone)) of \(bytes(p.bytesTotal))"
        case .finishing: return "Finishing…"
        }
    }

    static func summaryLine(_ run: RunSummary) -> String {
        switch run.outcome {
        case .failed: return run.message ?? "The backup could not finish."
        case .paused: return run.message ?? "Paused at \(run.copiedFiles + run.unchangedFiles) of \(run.totalFiles) files."
        case .completed, .completedWithIssues:
            let copied = run.copiedFiles == 0
                ? "Everything was already up to date"
                : "\(run.copiedFiles) \(run.copiedFiles == 1 ? "file" : "files") copied (\(bytes(run.copiedBytes)))"
            return run.issueCount == 0 ? copied + "." : copied + ", \(run.issueCount) could not be backed up."
        }
    }

    static func duration(_ seconds: Double) -> String {
        let formatter = DateComponentsFormatter()
        formatter.unitsStyle = .abbreviated
        formatter.allowedUnits = seconds >= 3600 ? [.hour, .minute] : seconds >= 60 ? [.minute] : [.second]
        formatter.maximumUnitCount = 2
        return formatter.string(from: max(1, seconds)) ?? ""
    }
}
