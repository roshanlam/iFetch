import SwiftUI

struct BackupsView: View {
    @EnvironmentObject private var model: AppModel
    @State private var creating = false

    var body: some View {
        NavigationStack {
            Group {
                if model.plans.isEmpty {
                    ContentUnavailableView {
                        Label("No backups yet", systemImage: "externaldrive.badge.plus")
                    } description: {
                        Text("Choose a folder and where its copy should live. iFetch does the rest, and only copies what changed next time.")
                    } actions: {
                        Button("New Backup") { creating = true }.buttonStyle(.borderedProminent)
                    }
                } else {
                    List {
                        ForEach(model.plans) { plan in
                            Section {
                                NavigationLink(value: plan.id) { PlanSummaryRow(plan: plan) }
                                PlanControls(plan: plan)
                            }
                        }
                    }
                    .listStyle(.insetGrouped)
                }
            }
            .navigationTitle("Backups")
            .navigationDestination(for: UUID.self) { PlanDetailView(planID: $0) }
            .toolbar {
                ToolbarItem(placement: .topBarTrailing) {
                    Button { creating = true } label: { Label("New Backup", systemImage: "plus") }
                }
                if model.plans.count > 1 {
                    ToolbarItem(placement: .topBarLeading) {
                        Button("Back Up All") { model.startAll() }.disabled(model.isRunning)
                    }
                }
            }
            .sheet(isPresented: $creating) { PlanEditor() }
            .onChange(of: model.wantsNewBackup, initial: true) { _, wanted in
                if wanted { model.wantsNewBackup = false; creating = true }
            }
        }
    }
}

struct PlanSummaryRow: View {
    @Environment(\.dynamicTypeSize) private var typeSize
    let plan: BackupPlan

    var body: some View {
        HStack(spacing: 14) {
            // At the largest text sizes the words need the whole row.
            if !typeSize.isAccessibilitySize {
                Image(systemName: plan.kind == .photos ? "photo.on.rectangle" : plan.mode.symbol).font(.title2).foregroundStyle(.tint).frame(width: 34).accessibilityHidden(true)
            }
            VStack(alignment: .leading, spacing: 3) {
                Text(plan.name).font(.headline)
                Text("to \(plan.destinationName) · \(plan.encrypted ? "Encrypted snapshots" : plan.mode.title)").font(.subheadline).foregroundStyle(.secondary)
            }
        }
        .padding(.vertical, 4)
        .accessibilityElement(children: .combine)
    }
}

/// Status plus the one button that matters right now: start, resume or pause.
struct PlanControls: View {
    @EnvironmentObject private var model: AppModel
    let plan: BackupPlan

    private var isActive: Bool { model.activePlanID == plan.id }
    private var isQueued: Bool { model.queued.contains(plan.id) }

    var body: some View {
        if isActive {
            RunningView()
        } else if isQueued {
            HStack {
                Label("Waiting for the current backup", systemImage: "hourglass").foregroundStyle(.secondary)
                Spacer()
                Button("Remove") { model.unqueue(plan.id) }.buttonStyle(.borderless)
            }
            .font(.subheadline)
        } else {
            VStack(alignment: .leading, spacing: 10) {
                LastRunLine(run: plan.lastRun)
                Button { model.start(plan.id) } label: {
                    Label(plan.lastRun?.outcome == .paused ? "Resume" : "Back Up Now", systemImage: "arrow.triangle.2.circlepath")
                        .frame(maxWidth: .infinity)
                }
                .buttonStyle(.bordered)
            }
            .padding(.vertical, 2)
        }
    }
}

struct LastRunLine: View {
    let run: RunSummary?

    var body: some View {
        if let run {
            HStack(alignment: .top, spacing: 8) {
                OutcomeIcon(outcome: run.outcome)
                VStack(alignment: .leading, spacing: 2) {
                    Text(Format.summaryLine(run)).font(.subheadline)
                    Text(run.finishedAt, format: .relative(presentation: .named)).font(.caption).foregroundStyle(.secondary)
                }
            }
            .accessibilityElement(children: .combine)
        } else {
            Label("Not backed up yet", systemImage: "circle.dashed").font(.subheadline).foregroundStyle(.secondary)
        }
    }
}

struct OutcomeIcon: View {
    let outcome: Outcome

    var body: some View {
        switch outcome {
        case .completed: Image(systemName: "checkmark.circle.fill").foregroundStyle(.green).accessibilityLabel("Succeeded")
        case .completedWithIssues: Image(systemName: "exclamationmark.triangle.fill").foregroundStyle(.orange).accessibilityLabel("Finished with issues")
        case .paused: Image(systemName: "pause.circle.fill").foregroundStyle(.secondary).accessibilityLabel("Paused")
        case .failed: Image(systemName: "xmark.octagon.fill").foregroundStyle(.red).accessibilityLabel("Failed")
        }
    }
}

struct RunningView: View {
    @EnvironmentObject private var model: AppModel

    var body: some View {
        let progress = model.progress
        VStack(alignment: .leading, spacing: 8) {
            if let fraction = progress.fraction {
                ProgressView(value: fraction).accessibilityLabel("Backup progress")
            } else {
                // No total yet, so no percentage: an honest spinner instead.
                ProgressView().frame(maxWidth: .infinity, alignment: .leading)
            }
            Text(Format.progressLine(progress)).font(.subheadline).monospacedDigit()
            if progress.phase == .copying {
                HStack(spacing: 6) {
                    if model.bytesPerSecond > 1024 { Text("\(Format.bytes(Int64(model.bytesPerSecond)))/s") }
                    if let remaining = model.secondsRemaining { Text("· about \(Format.duration(remaining)) left") }
                    if progress.issueCount > 0 { Text("· \(progress.issueCount) skipped").foregroundStyle(.orange) }
                }
                .font(.caption).foregroundStyle(.secondary).monospacedDigit()
                if !progress.current.isEmpty {
                    Text(progress.current).font(.caption).foregroundStyle(.secondary).lineLimit(1).truncationMode(.middle)
                }
            }
            Button(role: .cancel) { model.pause() } label: { Label("Pause", systemImage: "pause.fill").frame(maxWidth: .infinity) }
                .buttonStyle(.bordered)
        }
        .padding(.vertical, 2)
    }
}

struct HistoryView: View {
    @EnvironmentObject private var model: AppModel

    var body: some View {
        NavigationStack {
            Group {
                if model.history.isEmpty {
                    ContentUnavailableView("Nothing yet", systemImage: "clock", description: Text("Each backup you run is listed here with what it copied and anything it could not."))
                } else {
                    List(model.history) { run in
                        NavigationLink { RunDetailView(run: run) } label: {
                            HStack(alignment: .top, spacing: 10) {
                                OutcomeIcon(outcome: run.outcome)
                                VStack(alignment: .leading, spacing: 2) {
                                    Text(run.planName).font(.headline)
                                    Text(Format.summaryLine(run)).font(.subheadline).foregroundStyle(.secondary)
                                    Text(run.finishedAt, format: .dateTime.day().month().year().hour().minute()).font(.caption).foregroundStyle(.secondary)
                                }
                            }
                        }
                    }
                }
            }
            .navigationTitle("History")
        }
    }
}

struct RunDetailView: View {
    let run: RunSummary

    var body: some View {
        List {
            Section {
                LabeledContent("Result") { HStack { OutcomeIcon(outcome: run.outcome); Text(run.outcome.title) } }
                LabeledContent("Started", value: run.startedAt.formatted(date: .abbreviated, time: .shortened))
                LabeledContent("Took", value: Format.duration(run.finishedAt.timeIntervalSince(run.startedAt)))
                LabeledContent("Files checked", value: "\(run.totalFiles) (\(Format.bytes(run.totalBytes)))")
                LabeledContent("Copied", value: "\(run.copiedFiles) (\(Format.bytes(run.copiedBytes)))")
                LabeledContent("Already up to date", value: "\(run.unchangedFiles)")
                if let freed = run.freedBytes, freed > 0 { LabeledContent("Older versions removed", value: Format.bytes(freed)) }
            }
            if let message = run.message { Section("What happened") { Text(message) } }
            IssueSection(title: "Not backed up", issues: run.issues, total: run.issueCount)
        }
        .navigationTitle(run.planName)
        .navigationBarTitleDisplayMode(.inline)
    }
}

struct IssueSection: View {
    let title: String
    let issues: [Issue]
    let total: Int

    var body: some View {
        if !issues.isEmpty {
            Section {
                ForEach(Array(issues.enumerated()), id: \.offset) { _, issue in
                    VStack(alignment: .leading, spacing: 2) {
                        Text(issue.path).font(.subheadline).lineLimit(2).truncationMode(.middle)
                        Text(issue.reason).font(.caption).foregroundStyle(.secondary)
                    }
                }
            } header: { Text("\(title) (\(max(total, issues.count)))") } footer: {
                if total > issues.count { Text("Showing the first \(issues.count).") }
            }
        }
    }
}
