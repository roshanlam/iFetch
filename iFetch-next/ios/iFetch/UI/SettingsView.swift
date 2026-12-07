import SwiftUI
import UniformTypeIdentifiers

struct SettingsView: View {
    @EnvironmentObject private var model: AppModel

    private var version: String {
        let info = Bundle.main.infoDictionary
        return "\(info?["CFBundleShortVersionString"] as? String ?? "") (\(info?["CFBundleVersion"] as? String ?? ""))"
    }

    var body: some View {
        NavigationStack {
            Form {
                Section {
                    Toggle("Keep screen on during backups", isOn: $model.keepAwake)
                    Toggle("Tell me when a backup finishes", isOn: Binding(
                        get: { model.notifyWhenDone },
                        set: { wanted in
                            guard wanted else { model.notifyWhenDone = false; return }
                            Task { model.notifyWhenDone = await Notifier.requestPermission() }
                        }))
                } header: { Text("While backing up") } footer: {
                    Text("iOS pauses apps that are not on screen. On iOS 26 and later a backup you start can keep going in the background and shows its progress on the Lock Screen. On earlier versions it pauses when you leave iFetch and continues when you come back, without recopying anything.")
                }

                Section {
                    Toggle("Only on Wi-Fi", isOn: $model.wifiOnly)
                    Toggle("Only while charging", isOn: $model.chargingOnly)
                } header: { Text("When to back up") } footer: {
                    Text("Applies to automations, and asks first when you start a backup yourself. Mobile data matters when the files are still in iCloud or the destination is a network share or cloud.")
                }

                Section {
                    Label("Open the Shortcuts app", systemImage: "1.circle")
                    Label("Automation › New Automation › pick a time, or “When charger connects”", systemImage: "2.circle")
                    Label("Add the action “Run iFetch Backups”", systemImage: "3.circle")
                } header: { Text("Back up automatically") } footer: {
                    Text("The automation opens iFetch and starts every backup, or just the one you pick in the action. For backups that run with no phone at all, use iFetch on a computer (Computer tab).")
                }

                Section {
                    Label("No account and no iFetch server. Files go from the folder you pick straight to the place you pick.", systemImage: "lock")
                    Label("No analytics, ads or tracking.", systemImage: "eye.slash")
                    Label("Your originals are only read. Nothing is removed from a backup except older versions past a limit you set.", systemImage: "hand.raised")
                } header: { Text("Privacy") }

                Section("About") {
                    LabeledContent("Version", value: version)
                    Link(destination: URL(string: "https://github.com/roshanlam/iFetch")!) { Label("Source code and help", systemImage: "chevron.left.forwardslash.chevron.right") }
                    Link(destination: URL(string: "https://github.com/roshanlam/iFetch/issues")!) { Label("Report a problem", systemImage: "ladybug") }
                }

                Section {
                    ShareLink(item: DiagnosticsFile(), preview: SharePreview("iFetch diagnostics")) { Label("Export Diagnostics", systemImage: "square.and.arrow.up") }
                } header: { Text("Troubleshooting") } footer: {
                    Text("A text file listing recent backup runs and the names of files that could not be backed up. It stays on this iPhone unless you share it; attach it when reporting a problem.")
                }
            }
            .navigationTitle("Settings")
        }
    }
}

/// Written at the moment it is shared, so it is never stale.
struct DiagnosticsFile: Transferable {
    static var transferRepresentation: some TransferRepresentation {
        FileRepresentation(exportedContentType: .plainText) { _ in SentTransferredFile(await Log.export()) }
    }
}
