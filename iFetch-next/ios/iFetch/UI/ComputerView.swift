import SwiftUI

/// Remote control for `ifetch serve` on the user's own computer or NAS: the
/// machine that can keep backing up iCloud while the phone is in a pocket.
struct ComputerView: View {
    @EnvironmentObject private var remote: RemoteModel
    @State private var link = ""
    @State private var scanning = false

    var body: some View {
        NavigationStack {
            Group {
                if remote.endpoint == nil { setup } else { ConnectedView() }
            }
            .navigationTitle("Computer")
        }
    }

    private var setup: some View {
        Form {
            Section {
                Text("iFetch on a Mac, PC or NAS can download your whole iCloud Drive by itself, on a schedule. Link it here to watch it, control it, and enter the sign-in code Apple sends you.")
            }
            Section {
                step(1, "Install iFetch", "pip install ifetch")
                step(2, "Set it up (asks for your Apple Account once)", "ifetch setup")
                step(3, "Start it for this iPhone", "ifetch serve --phone")
            } header: { Text("On the computer, in Terminal") } footer: {
                Text("The last command shows a code to scan.")
            }
            Section {
                if CodeScanner.isUsable {
                    Button { scanning = true } label: { Label("Scan Code", systemImage: "qrcode.viewfinder") }
                }
                PasteButton(payloadType: String.self) { strings in
                    guard let first = strings.first else { return }
                    Task { @MainActor in link = first; await remote.connect(first) }
                }
                .labelStyle(.titleAndIcon)
                TextField("or type the link: http://…:8765/?t=…", text: $link, axis: .vertical)
                    .textInputAutocapitalization(.never).autocorrectionDisabled().keyboardType(.URL)
                    .font(.callout.monospaced())
                Button {
                    Task { await remote.connect(link) }
                } label: {
                    if remote.busy { ProgressView() } else { Text("Connect") }
                }
                .disabled(link.trimmingCharacters(in: .whitespaces).isEmpty || remote.busy)
                if let error = remote.error { Text(error).font(.footnote).foregroundStyle(.red) }
            } header: { Text("Link this iPhone") } footer: {
                Text("Both devices need to be on the same Wi-Fi. The code is a password for your iCloud files while the computer is serving, so only use it on a network you trust.")
            }
        }
        .sheet(isPresented: $scanning) {
            CodeScannerSheet { text in Task { await remote.connect(text) } }
        }
    }

    private func step(_ number: Int, _ title: String, _ command: String?) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            Text("\(number). \(title)").font(.subheadline.weight(.medium))
            if let command {
                Text(command).font(.callout.monospaced()).foregroundStyle(.secondary)
            }
        }
        // Read as one item; these are typed on the computer, not tapped here.
        .accessibilityElement(children: .combine)
    }
}

struct ConnectedView: View {
    @EnvironmentObject private var remote: RemoteModel
    @State private var email = ""
    @State private var code = ""

    var body: some View {
        List {
            if let error = remote.error {
                Section { Label(error, systemImage: "wifi.exclamationmark").foregroundStyle(.red).font(.footnote) }
            }
            if let state = remote.state {
                account(state)
                if let job = state.job { Section("Running now") { JobView(job: job, running: true) } }
                if state.auth.state == "signed_in" {
                    Section {
                        NavigationLink { RemoteBrowser(path: "", title: "iCloud Drive", defaultLocal: state.paths?.defaultLocal ?? "") } label: {
                            Label("Browse iCloud Drive", systemImage: "icloud")
                        }
                    } footer: { Text("Choose a folder there to download it onto the computer.") }
                }
                if state.job == nil { checks(state) }
                if let last = state.last, state.job == nil {
                    Section("Last job") {
                        JobView(job: last, running: false)
                        if let report = last.result, last.state == "done" { ReportView(kind: last.kind, report: report) }
                    }
                }
            } else if remote.error == nil {
                Section { ProgressView() }
            }
            Section {
                LabeledContent("Server", value: remote.endpoint?.displayHost ?? "")
                if let version = remote.state?.version { LabeledContent("iFetch version", value: version) }
                Button("Disconnect", role: .destructive) { remote.disconnect() }
            }
        }
        .refreshable { await remote.refresh() }
        .onAppear { remote.startPolling() }
        .onDisappear { remote.stopPolling() }
    }

    @ViewBuilder
    private func checks(_ state: RemoteState) -> some View {
        let drive = state.paths?.icloudDrive ?? ""
        let backup = state.paths?.defaultLocal ?? ""
        if !drive.isEmpty || !backup.isEmpty {
            Section {
                if !drive.isEmpty {
                    Button { Task { await remote.perform { try await $0.checkOnlyInICloud(localPath: drive) } } } label: {
                        Label("Find Files That Are Only in iCloud", systemImage: "icloud.and.arrow.down")
                    }
                }
                if !backup.isEmpty {
                    Button { Task { await remote.perform { try await $0.checkDeletedFromICloud(localPath: backup) } } } label: {
                        Label("Find Files Deleted from iCloud", systemImage: "trash.slash")
                    }
                }
                if let problem = remote.actionError, state.auth.state == "signed_in" {
                    Label(problem, systemImage: "exclamationmark.triangle.fill").font(.footnote).foregroundStyle(.red)
                }
            } header: { Text("Checks") } footer: {
                Text("The first looks at the computer's iCloud Drive folder for files it does not actually hold. The second compares the backup in \(backup.isEmpty ? "the backup folder" : backup) with what iCloud lists now.")
            }
            .disabled(remote.busy)
        }
    }

    @ViewBuilder
    private func account(_ state: RemoteState) -> some View {
        Section("Apple Account") {
            switch state.auth.state {
            case "signed_in":
                LabeledContent("Signed in", value: state.auth.email ?? "")
                if let days = state.auth.expiresInDays {
                    Label(days < 5 ? "Apple will ask for a new code in about \(Int(days.rounded())) days" : "Session good for about \(Int(days.rounded())) days",
                          systemImage: days < 5 ? "exclamationmark.triangle" : "checkmark.seal")
                        .font(.footnote).foregroundStyle(days < 5 ? .orange : .secondary)
                }
                Button("Sign Out") { Task { await remote.perform { try await $0.signOut() } } }.disabled(remote.busy)
            case "needs_2fa":
                Text("Apple sent a six-digit code to your devices. Enter it here to let the computer finish signing in.").font(.subheadline)
                TextField("Six-digit code", text: $code).keyboardType(.numberPad).textContentType(.oneTimeCode).font(.title3.monospacedDigit())
                Button("Submit Code") {
                    let entered = code
                    Task { await remote.perform { try await $0.submitCode(entered) }; code = "" }
                }
                .disabled(code.count < 6 || remote.busy)
                if let problem = remote.actionError { Label(problem, systemImage: "exclamationmark.triangle.fill").font(.footnote).foregroundStyle(.red) }
            default:
                if let problem = signInProblem(state) {
                    Label(problem, systemImage: "exclamationmark.triangle.fill").font(.footnote).foregroundStyle(.red)
                }
                TextField("Apple Account email", text: $email)
                    .keyboardType(.emailAddress).textContentType(.username).textInputAutocapitalization(.never).autocorrectionDisabled()
                Button {
                    let entered = email
                    Task { await remote.perform { try await $0.startSignIn(email: entered) } }
                } label: {
                    if remote.busy { HStack { ProgressView(); Text("Contacting Apple…") } } else { Text("Sign In on the Computer") }
                }
                .disabled(!email.contains("@") || remote.busy)
                Text("Your password is never typed here. The computer reads it from its own keychain.").font(.caption).foregroundStyle(.secondary)
            }
        }
        .onAppear { if email.isEmpty { email = state.auth.email ?? "" } }
    }
}

extension ConnectedView {
    /// What went wrong with sign-in, in words that say what to do next.
    func signInProblem(_ state: RemoteState) -> String? {
        let raw = remote.actionError ?? (state.auth.state == "error" ? state.auth.message : nil)
        guard let raw, !raw.isEmpty else { return nil }
        if raw.localizedCaseInsensitiveContains("invalid credentials") || raw.localizedCaseInsensitiveContains("invalid email/password") {
            return "Apple rejected the password saved on the computer. Run “ifetch setup” there to enter the current one, then try again."
        }
        if raw.localizedCaseInsensitiveContains("password") && raw.localizedCaseInsensitiveContains("no ") {
            return "\(raw) Run “ifetch setup” on the computer to save it."
        }
        return raw
    }
}

private struct JobView: View {
    @EnvironmentObject private var remote: RemoteModel
    let job: RemoteJob
    let running: Bool

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            HStack {
                Text(job.label ?? job.kind.capitalized).font(.subheadline.weight(.medium))
                Spacer()
                if !running { Text(job.state.capitalized).font(.caption).foregroundStyle(job.state == "failed" ? .red : .secondary) }
            }
            if running {
                if let fraction = job.fraction { ProgressView(value: fraction) } else { ProgressView() }
            }
            if let progress = job.progress {
                Text(line(progress)).font(.caption).foregroundStyle(.secondary).monospacedDigit()
                if running, let current = progress.current, !current.isEmpty {
                    Text(current).font(.caption).foregroundStyle(.secondary).lineLimit(1).truncationMode(.middle)
                }
            }
            if let message = job.message, !message.isEmpty { Text(message).font(.caption) }
            if running {
                Button("Stop", role: .destructive) { Task { await remote.perform { try await $0.cancel() } } }.buttonStyle(.bordered)
            }
        }
    }

    private func line(_ p: RemoteJob.Progress) -> String {
        var parts: [String] = []
        if let done = p.filesDone { parts.append(p.filesTotal.map { "\(done) of \($0) files" } ?? "\(done) files") }
        if let done = p.bytesDone, done > 0 { parts.append(p.bytesTotal.map { "\(Format.bytes(done)) of \(Format.bytes($0))" } ?? Format.bytes(done)) }
        if let skipped = p.skipped, skipped > 0 { parts.append("\(skipped) unchanged") }
        if let failed = p.failed, failed > 0 { parts.append("\(failed) failed") }
        return parts.joined(separator: " · ")
    }
}

/// The outcome of one of the server's checks, in its own cautious terms.
struct ReportView: View {
    let kind: String
    let report: RemoteReport

    var body: some View {
        if kind == "guard" { onlyInICloud } else if kind == "vanish" { deleted }
    }

    @ViewBuilder
    private var onlyInICloud: some View {
        let count = report.totals?.evictedFiles ?? report.evicted?.count ?? 0
        if report.complete == false {
            Label("The check could not look at everything, so this is a minimum, not the full picture.", systemImage: "exclamationmark.triangle")
                .font(.footnote).foregroundStyle(.orange)
        }
        if count == 0 {
            Label(report.complete == false ? "No iCloud-only files were found in the part that was checked." : "Every file checked is stored on the computer.",
                  systemImage: report.complete == false ? "questionmark.circle" : "checkmark.circle").font(.subheadline)
        } else {
            Text("\(count) files (\(Format.bytes(report.totals?.evictedBytes ?? 0))) exist only on Apple's servers. If the account were lost, so would they be.")
                .font(.subheadline)
            if let unknown = report.totals?.evictedUnknownSize, unknown > 0 {
                Text("\(unknown) of them have no known size, so the total is larger than shown.").font(.caption).foregroundStyle(.secondary)
            }
            rows(report.evicted ?? [])
        }
    }

    @ViewBuilder
    private var deleted: some View {
        if report.refused == true || report.breaker?.tripped == true {
            // The server declined to call these deletions; neither may the app.
            Label("The check refused to give a result.", systemImage: "hand.raised").font(.subheadline.weight(.medium))
            if let reason = report.breaker?.detail ?? report.breaker?.reason, !reason.isEmpty {
                Text(reason).font(.footnote).foregroundStyle(.secondary)
            }
        } else if (report.items ?? []).isEmpty {
            Label("Nothing in the backup is missing from iCloud.", systemImage: "checkmark.circle").font(.subheadline)
        } else {
            Text("\(report.items?.count ?? 0) backed-up files (\(Format.bytes(report.totalBytes ?? 0))) are no longer in iCloud. Your backup still has them.")
                .font(.subheadline)
            if let deadline = report.soonestPurgeDeadlineBeforeIso, let date = PortableManifest.parseDate(deadline) {
                Text("If they were deleted by mistake, iCloud's Recently Deleted may still hold them until about \(date.formatted(date: .abbreviated, time: .omitted)) at the latest.")
                    .font(.caption).foregroundStyle(.secondary)
            }
            rows(report.items ?? [])
        }
    }

    @ViewBuilder
    private func rows(_ items: [RemoteReport.Item]) -> some View {
        ForEach(Array(items.prefix(50).enumerated()), id: \.offset) { _, item in
            HStack {
                Text(item.path).font(.caption).lineLimit(1).truncationMode(.middle)
                Spacer()
                if let size = item.size { Text(Format.bytes(size)).font(.caption).foregroundStyle(.secondary) }
            }
        }
        if items.count > 50 { Text("and \(items.count - 50) more; see the full report on the computer.").font(.caption).foregroundStyle(.secondary) }
    }
}

private struct RemoteBrowser: View {
    @EnvironmentObject private var remote: RemoteModel
    @Environment(\.dismiss) private var dismiss
    let path: String
    let title: String
    let defaultLocal: String

    @State private var listing: RemoteListing?
    @State private var problem: String?
    @State private var asking = false
    @State private var localPath = ""

    var body: some View {
        List {
            if let problem { Text(problem).foregroundStyle(.red).font(.footnote) }
            ForEach(listing?.entries ?? []) { item in
                if item.kind == "dir" {
                    NavigationLink {
                        RemoteBrowser(path: path.isEmpty ? item.name : path + "/" + item.name, title: item.name, defaultLocal: defaultLocal)
                    } label: { Label(item.name, systemImage: "folder") }
                } else {
                    HStack {
                        Label(item.name, systemImage: item.kind == "package" ? "shippingbox" : "doc")
                        Spacer()
                        if let size = item.size { Text(Format.bytes(size)).font(.caption).foregroundStyle(.secondary) }
                    }
                }
            }
        }
        .overlay { if listing == nil && problem == nil { ProgressView() } }
        .navigationTitle(title)
        .navigationBarTitleDisplayMode(.inline)
        .toolbar {
            if !path.isEmpty {
                ToolbarItem(placement: .topBarTrailing) { Button("Download") { localPath = defaultLocal; asking = true } }
            }
        }
        .alert("Download “\(title)” to the computer", isPresented: $asking) {
            TextField("Folder on the computer", text: $localPath).textInputAutocapitalization(.never).autocorrectionDisabled()
            Button("Download") {
                let target = localPath
                Task { await remote.perform { try await $0.download(icloudPath: path, localPath: target) } }
            }
            Button("Cancel", role: .cancel) {}
        } message: { Text("Files already there and unchanged are skipped.") }
        .task {
            do { listing = try await remote.browse(path) } catch { problem = error.localizedDescription }
        }
    }
}
