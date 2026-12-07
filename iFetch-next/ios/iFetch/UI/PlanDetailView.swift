import SwiftUI
import UniformTypeIdentifiers

struct PlanDetailView: View {
    @EnvironmentObject private var model: AppModel
    @Environment(\.dismiss) private var dismiss
    let planID: UUID

    @State private var snapshots: [PortableManifest] = []
    @State private var notice: Notice?
    @State private var confirmingDelete = false
    /// What "Restore to a Folder…" was tapped on.
    enum RestoreTarget { case snapshot(PortableManifest), copy(version: String?) }
    @State private var restoring: RestoreTarget?
    @State private var choosingRestoreFolder = false
    @State private var editing = false
    @State private var storage: StorageReport?
    @State private var versions: [MirrorRestorer.Version] = []
    @State private var deleting: PortableManifest?

    struct Notice: Identifiable {
        let id = UUID()
        let title: String
        let message: String
        var issues: [Issue] = []
    }

    var body: some View {
        if let plan = model.plan(planID) {
            List {
                Section { PlanControls(plan: plan) }

                if let run = plan.lastRun, run.issueCount > 0 || run.message != nil {
                    Section("Last backup") {
                        NavigationLink { RunDetailView(run: run) } label: {
                            Label(run.issueCount > 0 ? "\(run.issueCount) files not backed up" : "See what happened", systemImage: "exclamationmark.triangle")
                        }
                    }
                }

                Section("Backup") {
                    LabeledContent("From", value: plan.kind == .photos ? "Photo Library" : plan.folderName)
                    LabeledContent("To", value: plan.destinationName)
                    LabeledContent("Kept as", value: plan.encrypted ? "Encrypted snapshots" : plan.mode.title)
                    if plan.kind == .folder {
                        NavigationLink {
                            SelectionBrowser(bookmark: plan.sourceBookmark, name: plan.name, selection: Binding(
                                get: { Set(model.plan(planID)?.selection ?? []) },
                                set: { var changed = model.plan(planID) ?? plan; changed.selection = PlanEditor.minimal($0); model.update(changed) }))
                        } label: {
                            LabeledContent("Includes", value: plan.selection.isEmpty ? "Everything" : "\(plan.selection.count) selected items")
                        }
                        .disabled(model.activePlanID == plan.id)
                        if !plan.excludes.isEmpty { LabeledContent("Leaves out", value: plan.excludes.joined(separator: ", ")) }
                    }
                    LabeledContent("Older versions", value: olderVersions(plan))
                }

                storageSection(plan)

                if plan.mode == .mirror {
                    Section {
                        Button { verify(plan, snapshot: nil) } label: { Label("Check Backup for Damage", systemImage: "checkmark.shield") }
                            .disabled(plan.lastRun == nil || busy)
                    } footer: {
                        Text("Your files are in the Files app under \(plan.destinationName) › \(plan.folderName), as ordinary folders. Checking re-reads every copied file and compares it with what was originally backed up.")
                    }
                    Section {
                        Button { restoring = .copy(version: nil); choosingRestoreFolder = true } label: { Label("Restore to a Folder…", systemImage: "arrow.uturn.backward") }
                            .disabled(plan.lastRun == nil || busy)
                        ForEach(versions) { version in
                            Button { restoring = .copy(version: version.id); choosingRestoreFolder = true } label: {
                                Label("Files replaced on \(version.date?.formatted(date: .abbreviated, time: .shortened) ?? version.id)", systemImage: "clock.arrow.circlepath")
                            }
                            .disabled(busy)
                        }
                    } header: { Text("Get files back") } footer: {
                        Text(versions.isEmpty
                             ? "Restoring copies the backup into a new folder you choose; nothing is overwritten."
                             : "Restoring copies into a new folder you choose; nothing is overwritten. The dated entries hold the older copies of files that changed in that backup.")
                    }
                } else {
                    snapshotSection(plan)
                }

                Section {
                    Button("Remove This Backup…", role: .destructive) { confirmingDelete = true }.disabled(model.activePlanID == plan.id)
                } footer: { Text("Removing it here leaves the files already backed up exactly where they are.") }
            }
            .navigationTitle(plan.name)
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .topBarTrailing) { Button("Edit") { editing = true }.disabled(model.activePlanID == plan.id) }
            }
            .sheet(isPresented: $editing) { PlanEditor(editing: plan) }
            .task(id: "\(plan.lastRun?.id.uuidString ?? "")|\(plan.mode.rawValue)|\(plan.destinationName)") {
                snapshots = await model.snapshots(for: plan)
                versions = await model.previousVersions(for: plan)
                storage = await model.storage(for: plan)
            }
            .overlay(alignment: .bottom) { activityBar }
            .confirmationDialog("Remove “\(plan.name)” from iFetch?", isPresented: $confirmingDelete, titleVisibility: .visible) {
                Button("Remove Backup", role: .destructive) { model.deletePlan(plan.id); dismiss() }
            } message: { Text("Files already backed up are not deleted.") }
            .confirmationDialog("Delete this snapshot?", isPresented: Binding(get: { deleting != nil }, set: { if !$0 { deleting = nil } }),
                                titleVisibility: .visible, presenting: deleting) { snapshot in
                Button("Delete Snapshot", role: .destructive) { delete(snapshot, plan) }
            } message: { snapshot in
                Text("Frees \(Format.bytes(Repository.reclaimable(snapshot, among: snapshots))). Files that other snapshots still need are kept. This cannot be undone.")
            }
            .fileImporter(isPresented: $choosingRestoreFolder, allowedContentTypes: [.folder]) { result in
                // The picker closes before this runs, so the snapshot is held separately from its presentation.
                let target = restoring
                restoring = nil
                guard let target, let folder = try? result.get() else { return }
                restore(target, plan, into: folder)
            }
            .sheet(item: $notice) { NoticeView(notice: $0) }
        } else {
            ContentUnavailableView("Backup removed", systemImage: "trash")
        }
    }

    private var busy: Bool { model.activity != nil || model.isRunning }

    @ViewBuilder
    private func snapshotSection(_ plan: BackupPlan) -> some View {
        Section {
            if snapshots.isEmpty {
                Text("No snapshots yet. Each backup that finds changes adds one.").foregroundStyle(.secondary)
            }
            ForEach(snapshots) { snapshot in
                Menu {
                    Button { restoring = .snapshot(snapshot); choosingRestoreFolder = true } label: { Label("Restore to a Folder…", systemImage: "arrow.uturn.backward") }
                    Button { verify(plan, snapshot: snapshot) } label: { Label("Check for Damage", systemImage: "checkmark.shield") }
                    Button(role: .destructive) { deleting = snapshot } label: { Label("Delete…", systemImage: "trash") }
                } label: {
                    HStack {
                        VStack(alignment: .leading, spacing: 2) {
                            Text(snapshot.date?.formatted(date: .abbreviated, time: .shortened) ?? snapshot.createdAt).foregroundStyle(.primary)
                            Text("\(snapshot.files.count) files · \(Format.bytes(snapshot.totalBytes))\(snapshot.partial == true ? " · incomplete" : "")")
                                .font(.caption).foregroundStyle(.secondary)
                        }
                        Spacer()
                        Image(systemName: "ellipsis.circle").foregroundStyle(.tint)
                    }
                }
                .disabled(busy)
            }
        } header: { Text("Snapshots") } footer: {
            if !snapshots.isEmpty {
                Text("\(Format.bytes(Repository.storedBytes(snapshots))) stored for \(Format.bytes(snapshots.reduce(0) { $0 + $1.totalBytes })) of snapshots. Restoring always creates a new folder; nothing is overwritten.")
            }
        }
    }

    @ViewBuilder
    private var activityBar: some View {
        if let activity = model.activity {
            HStack(spacing: 12) {
                VStack(alignment: .leading, spacing: 4) {
                    Text(activity.title).font(.subheadline.weight(.medium))
                    if activity.total > 0 {
                        ProgressView(value: Double(activity.done), total: Double(activity.total))
                    } else { ProgressView() }
                }
                Button("Cancel") { model.cancelActivity() }.buttonStyle(.bordered)
            }
            .padding()
            .background(.regularMaterial, in: RoundedRectangle(cornerRadius: 16))
            .padding()
        }
    }

    private func verify(_ plan: BackupPlan, snapshot: PortableManifest?) {
        Task {
            do {
                let report = try await model.verify(plan, snapshot: snapshot)
                notice = report.isClean
                    ? Notice(title: "No damage found", message: "All \(report.checked) files match what was backed up.")
                    : Notice(title: "\(report.issues.count) of \(report.checked) files have a problem",
                             message: "Run the backup again to replace missing files. If files keep getting damaged, the drive may be failing.", issues: report.issues)
            } catch { fail(error) }
        }
    }

    private func olderVersions(_ plan: BackupPlan) -> String {
        if plan.mode == .versioned { return PlanEditor.snapshotLabel(plan.keepSnapshots) }
        return plan.keepReplaced ? "Kept " + PlanEditor.dayLabel(plan.keepPreviousDays).lowercased() : "Not kept"
    }

    @ViewBuilder
    private func storageSection(_ plan: BackupPlan) -> some View {
        if let storage, plan.lastRun != nil {
            Section {
                LabeledContent(plan.mode == .mirror ? "Current copy" : "Stored", value: "\(Format.bytes(storage.backupBytes)) · \(storage.files) files")
                if plan.mode == .mirror, storage.previousVersions > 0 {
                    LabeledContent("Replaced versions", value: Format.bytes(storage.previousBytes))
                }
                if plan.mode == .versioned, storage.savedByDeduplication > 0 {
                    LabeledContent("Saved by storing identical files once", value: Format.bytes(storage.savedByDeduplication))
                }
                if let free = storage.free { LabeledContent("Free at the destination", value: Format.bytes(free)) }
            } header: { Text("Storage") }
        }
    }

    private func restore(_ target: RestoreTarget, _ plan: BackupPlan, into folder: URL) {
        Task {
            do {
                let result: (folder: String, report: VerifyReport)
                switch target {
                case .snapshot(let snapshot): result = try await model.restore(snapshot, of: plan, into: folder)
                case .copy(let version): result = try await model.restoreCopy(of: plan, version: version, into: folder)
                }
                notice = result.report.isClean
                    ? Notice(title: "Restored", message: "\(result.report.checked) files are in the new folder “\(result.folder)”.")
                    : Notice(title: "Restored with problems", message: "\(result.report.issues.count) of \(result.report.checked) files had a problem. The rest are in “\(result.folder)”.", issues: result.report.issues)
            } catch { fail(error) }
        }
    }

    private func delete(_ snapshot: PortableManifest, _ plan: BackupPlan) {
        Task {
            do {
                let freed = try await model.delete(snapshot, of: plan)
                snapshots = await model.snapshots(for: plan)
                storage = await model.storage(for: plan)
                notice = Notice(title: "Snapshot deleted", message: "\(Format.bytes(freed)) freed.")
            } catch { fail(error) }
        }
    }

    private func fail(_ error: Error) {
        if error is CancellationError || (error as? CocoaError)?.code == .userCancelled { return }
        notice = Notice(title: "Could not finish", message: error.localizedDescription)
    }
}

private struct NoticeView: View {
    @Environment(\.dismiss) private var dismiss
    let notice: PlanDetailView.Notice

    var body: some View {
        NavigationStack {
            List {
                Section { Text(notice.message) }
                IssueSection(title: "Files", issues: notice.issues, total: notice.issues.count)
            }
            .navigationTitle(notice.title)
            .navigationBarTitleDisplayMode(.inline)
            .toolbar { ToolbarItem(placement: .confirmationAction) { Button("Done") { dismiss() } } }
        }
        .presentationDetents(notice.issues.isEmpty ? [.height(220)] : [.medium, .large])
    }
}
