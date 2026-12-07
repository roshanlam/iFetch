import SwiftUI

@main
struct iFetchApp: App {
    @StateObject private var model: AppModel
    @StateObject private var remote: RemoteModel
    @Environment(\.scenePhase) private var scenePhase

    init() {
        // Runs before the models first load, so a debug reset really starts clean.
        #if DEBUG
        DemoData.seedIfRequested()
        #endif
        _model = StateObject(wrappedValue: AppModel.shared)
        _remote = StateObject(wrappedValue: RemoteModel())
    }

    var body: some Scene {
        WindowGroup {
            RootView()
                .environmentObject(model)
                .environmentObject(remote)
                .onChange(of: scenePhase) { _, phase in
                    if phase == .active { model.didBecomeActive() }
                }
                #if DEBUG
                .task { if CommandLine.arguments.contains("-demo-run") { model.startAll() } }
                #endif
        }
    }
}

struct RootView: View {
    @EnvironmentObject private var model: AppModel
    @AppStorage("onboarded") private var onboarded = false
    @AppStorage("selectedTab") private var tab = 0

    var body: some View {
        TabView(selection: $tab) {
            BackupsView().tabItem { Label("Backups", systemImage: "externaldrive.badge.checkmark") }.tag(0)
            HistoryView().tabItem { Label("History", systemImage: "clock") }.tag(1)
            ComputerView().tabItem { Label("Computer", systemImage: "desktopcomputer") }.tag(2)
            SettingsView().tabItem { Label("Settings", systemImage: "gearshape") }.tag(3)
        }
        .fullScreenCover(isPresented: Binding(get: { !onboarded }, set: { onboarded = !$0 })) {
            OnboardingView { onboarded = true; tab = 0; if model.plans.isEmpty { model.wantsNewBackup = true } }
        }
        .alert("Something went wrong", isPresented: Binding(get: { model.alert != nil }, set: { if !$0 { model.alert = nil } })) {
            Button("OK", role: .cancel) {}
        } message: { Text(model.alert ?? "") }
        .alert("Back up now?", isPresented: Binding(get: { model.heldStart != nil }, set: { if !$0 { model.heldStart = nil } })) {
            Button("Back Up Anyway") { model.startHeld() }
            Button("Not Now", role: .cancel) { model.heldStart = nil }
        } message: { Text(model.heldStart?.reason ?? "") }
    }
}

struct OnboardingView: View {
    let done: () -> Void

    var body: some View {
        ScrollView {
        VStack(alignment: .leading, spacing: 28) {
            Image(systemName: "externaldrive.badge.checkmark")
                .font(.system(size: 52)).foregroundStyle(.tint).accessibilityHidden(true)
            Text("A second copy of your files, somewhere you choose.")
                .font(.largeTitle.bold())
            VStack(alignment: .leading, spacing: 20) {
                point("folder", "Pick a folder", "iCloud Drive, or anything else in the Files app.")
                point("externaldrive", "Pick where the copy goes", "A USB drive, a network share, another cloud, or this iPhone.")
                point("lock", "It stays between those two places", "No account, no iFetch server, nothing uploaded anywhere else. Your originals are never changed or deleted.")
            }
        }
        .frame(maxWidth: 560, alignment: .leading)
        .padding(28)
        .padding(.top, 40)
        .frame(maxWidth: .infinity)
        }
        // Pinned, so it is reachable however large the text is.
        .safeAreaInset(edge: .bottom) {
            Button(action: done) { Text("Get Started").frame(maxWidth: .infinity) }
                .buttonStyle(.borderedProminent).controlSize(.large)
                .frame(maxWidth: 560).padding(.horizontal, 28).padding(.vertical, 12)
                .frame(maxWidth: .infinity).background(.regularMaterial)
        }
    }

    private func point(_ symbol: String, _ title: String, _ detail: String) -> some View {
        HStack(alignment: .top, spacing: 16) {
            Image(systemName: symbol).font(.title2).foregroundStyle(.tint).frame(minWidth: 32).accessibilityHidden(true)
            VStack(alignment: .leading, spacing: 3) {
                Text(title).font(.headline)
                Text(detail).font(.subheadline).foregroundStyle(.secondary)
            }
        }
        .accessibilityElement(children: .combine)
    }
}

#if DEBUG
/// `-demo` on the command line seeds sample folders and backups, for
/// screenshots and for trying the app in the simulator without a file picker.
@MainActor
enum DemoData {
    static func seedIfRequested() {
        let fm = FileManager.default
        if CommandLine.arguments.contains("-reset") {
            for folder in [URL.applicationSupportDirectory, URL.documentsDirectory] {
                for item in (try? fm.contentsOfDirectory(at: folder, includingPropertiesForKeys: nil)) ?? [] { try? fm.removeItem(at: item) }
            }
            if let bundle = Bundle.main.bundleIdentifier { UserDefaults.standard.removePersistentDomain(forName: bundle) }
        }
        if CommandLine.arguments.contains("-slow") { BackupEngine.debugDelayPerFile = 1.5 }
        guard CommandLine.arguments.contains("-demo") else { return }
        UserDefaults.standard.set(true, forKey: "onboarded")
        let root = URL.applicationSupportDirectory.appendingPathComponent("Demo", isDirectory: true)
        guard !fm.fileExists(atPath: root.path) else { return }
        let samples: [(String, Int)] = [
            ("iCloud Drive/Documents/Lease 2026.pdf", 420_000), ("iCloud Drive/Documents/Taxes/2025 return.pdf", 1_800_000),
            ("iCloud Drive/Documents/Taxes/Receipts.numbers", 240_000), ("iCloud Drive/Keynote/Wedding slideshow.key", 9_600_000),
            ("iCloud Drive/Pages/Novel draft.pages", 730_000), ("iCloud Drive/Scans/Passport.jpg", 2_100_000),
            ("Work/Contracts/Acme.docx", 88_000), ("Work/Contracts/Globex.docx", 91_000), ("Work/Budget.xlsx", 310_000),
        ]
        for (path, size) in samples {
            let url = root.appendingPathComponent(path)
            try? fm.createDirectory(at: url.deletingLastPathComponent(), withIntermediateDirectories: true)
            var bytes = Data(count: size)
            bytes.withUnsafeMutableBytes { buffer in
                var seed = UInt64(truncatingIfNeeded: path.hashValue) | 1
                for i in stride(from: 0, to: buffer.count, by: 997) { seed = seed &* 6364136223846793005 &+ 1; buffer[i] = UInt8(truncatingIfNeeded: seed >> 33) }
            }
            try? bytes.write(to: url)
        }
        let model = AppModel.shared
        guard model.plans.isEmpty else { return }
        for (folder, mode) in [("iCloud Drive", BackupMode.mirror), ("Work", BackupMode.versioned)] {
            guard let bookmark = try? Bookmarks.make(for: root.appendingPathComponent(folder)) else { continue }
            model.addPlan(name: folder, source: bookmark, destination: nil, destinationName: "On this iPhone",
                          mode: mode, keepReplaced: true, selection: [])
        }
    }
}
#endif
