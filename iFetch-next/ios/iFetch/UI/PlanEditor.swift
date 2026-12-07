import SwiftUI
import UniformTypeIdentifiers

/// The "New Backup" sheet, and the same sheet for changing an existing backup.
struct PlanEditor: View {
    @EnvironmentObject private var model: AppModel
    @Environment(\.dismiss) private var dismiss

    private enum Picking { case source, destination }
    static let snapshotLimits = [0, 5, 10, 30, 100]
    static let dayLimits = [0, 30, 90, 365]

    /// Nil when creating.
    private let editing: BackupPlan?

    @State private var kind: PlanKind
    @State private var name: String
    @State private var sourceBookmark: Data?
    @State private var sourceName: String
    @State private var destinationBookmark: Data?
    @State private var destinationName: String
    @State private var mode: BackupMode
    @State private var keepReplaced: Bool
    @State private var selection: Set<String>
    @State private var excludes: String
    @State private var keepSnapshots: Int
    @State private var keepPreviousDays: Int
    @State private var encrypt = false
    @State private var passphrase = ""
    @State private var confirmation = ""
    @State private var picking = Picking.source
    @State private var showingPicker = false
    @State private var problem: String?

    init(editing plan: BackupPlan? = nil) {
        editing = plan
        _kind = State(initialValue: plan?.kind ?? .folder)
        _name = State(initialValue: plan?.name ?? "")
        _sourceBookmark = State(initialValue: plan?.sourceBookmark)
        _sourceName = State(initialValue: plan?.name ?? "")
        _destinationBookmark = State(initialValue: plan?.destinationBookmark)
        _destinationName = State(initialValue: plan?.destinationName ?? "On this iPhone")
        _mode = State(initialValue: plan?.mode ?? .mirror)
        _keepReplaced = State(initialValue: plan?.keepReplaced ?? true)
        _selection = State(initialValue: Set(plan?.selection ?? []))
        _excludes = State(initialValue: (plan?.excludes ?? []).joined(separator: ", "))
        _keepSnapshots = State(initialValue: plan?.keepSnapshots ?? 0)
        _keepPreviousDays = State(initialValue: plan?.keepPreviousDays ?? 0)
    }

    private var isEncrypted: Bool { editing?.encrypted ?? (encrypt && mode == .versioned) }
    private var canSave: Bool {
        guard kind == .photos || sourceBookmark != nil else { return false }
        if editing == nil, encrypt, mode == .versioned {
            return passphrase.count >= Cipher.minimumPassphraseLength && passphrase == confirmation
        }
        return true
    }
    private var movesBackup: Bool {
        guard let editing else { return false }
        return editing.mode != mode || editing.destinationBookmark != destinationBookmark
    }

    var body: some View {
        NavigationStack {
            Form {
                if let editing {
                    Section {
                        TextField("Name", text: $name)
                        LabeledContent("Backs up", value: editing.kind == .photos ? "Photo Library" : editing.folderName)
                    } header: { Text("Name") } footer: {
                        Text("To back up a different folder, add a new backup.")
                    }
                } else {
                    sourceSection
                }
                if kind == .folder, let sourceBookmark {
                    Section {
                        NavigationLink {
                            SelectionBrowser(bookmark: sourceBookmark, name: sourceName, selection: $selection)
                        } label: {
                            LabeledContent("Include", value: selection.isEmpty ? "Everything" : "\(selection.count) selected")
                        }
                        TextField("Leave out, e.g. *.tmp, node_modules", text: $excludes, axis: .vertical)
                            .textInputAutocapitalization(.never).autocorrectionDisabled()
                            .accessibilityLabel("Leave out")
                    } header: { Text("What to include") } footer: {
                        Text("Leave out: names or patterns separated by commas. “*.tmp” skips every file ending in .tmp; “node_modules” skips every folder with that name; “Old/Drafts” skips that one folder.")
                    }
                }

                Section {
                    Button { destinationBookmark = nil; destinationName = "On this iPhone" } label: {
                        choiceRow("On this iPhone", "iphone", selected: destinationBookmark == nil)
                    }
                    Button { picking = .destination; showingPicker = true } label: {
                        choiceRow(destinationBookmark == nil ? "A drive, network share or cloud…" : destinationName,
                                  "externaldrive", selected: destinationBookmark != nil)
                    }
                } header: { Text("Where the copy goes") } footer: {
                    Text(destinationBookmark == nil
                         ? "A copy on the same iPhone protects against deleting a file by mistake, not against losing the phone. An external drive or network share is safer."
                         : "Anything that appears in the Files app works: a USB drive, a NAS connected with Connect to Server, or another cloud app.")
                }

                if editing?.encrypted == true {
                    Section {
                        LabeledContent("Kept as", value: "Encrypted snapshots")
                        SecureField("Passphrase", text: $passphrase).textContentType(.password)
                    } header: { Text("How") } footer: {
                        Text(model.hasPassphrase(for: editing!)
                             ? "The passphrase is saved on this iPhone. Leave this empty unless you need to enter it again."
                             : "Enter the passphrase this backup was created with. It is needed once on each iPhone.")
                    }
                } else {
                Section {
                    ForEach(BackupMode.allCases) { option in
                        Button { mode = option } label: {
                            HStack(alignment: .top) {
                                VStack(alignment: .leading, spacing: 3) {
                                    Text(option.title).foregroundStyle(.primary)
                                    Text(option.detail).font(.caption).foregroundStyle(.secondary)
                                }
                                Spacer()
                                if mode == option { Image(systemName: "checkmark").foregroundStyle(.tint).accessibilityLabel("Selected") }
                            }
                        }
                    }
                    if editing == nil, mode == .versioned {
                        Toggle("Encrypt with a passphrase", isOn: $encrypt)
                        if encrypt {
                            SecureField("Passphrase (8 or more characters)", text: $passphrase).textContentType(.newPassword)
                            SecureField("Passphrase again", text: $confirmation).textContentType(.newPassword)
                        }
                    }
                } header: { Text("How") } footer: {
                    if editing == nil, mode == .versioned, encrypt {
                        Text(passphrase.isEmpty || passphrase == confirmation || confirmation.isEmpty
                             ? "File names and contents are unreadable at the destination without the passphrase. Write it down: if it is lost, the backup cannot be opened by anyone, including iFetch. It cannot be changed later."
                             : "The two passphrases do not match.")
                    } else if editing == nil, mode == .versioned {
                        Text("Worth turning on when the destination is a shared drive or another company's cloud.")
                    }
                }
                }

                Section {
                    if mode == .mirror {
                        Toggle("Keep replaced versions", isOn: $keepReplaced)
                        if keepReplaced {
                            Picker("Keep them for", selection: $keepPreviousDays) {
                                ForEach(Self.dayLimits, id: \.self) { Text(Self.dayLabel($0)).tag($0) }
                            }
                        }
                    } else {
                        Picker("Keep", selection: $keepSnapshots) {
                            ForEach(Self.snapshotLimits, id: \.self) { Text(Self.snapshotLabel($0)).tag($0) }
                        }
                    }
                } header: { Text("Older versions") } footer: { Text(limitFooter) }

                Section {} footer: {
                    Text(movesBackup
                         ? "The next backup makes a fresh copy in the new place. The copy made so far stays where it is; iFetch does not move or delete it."
                         : "iFetch only reads what you back up. It never changes or deletes your originals, and it removes nothing from a backup except older versions past a limit you set above.")
                }
            }
            .navigationTitle(editing == nil ? "New Backup" : "Edit Backup")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .cancellationAction) { Button("Cancel") { dismiss() } }
                ToolbarItem(placement: .confirmationAction) { Button("Save") { save() }.disabled(!canSave) }
            }
            .fileImporter(isPresented: $showingPicker, allowedContentTypes: [.folder]) { picked($0) }
            .alert("That will not work", isPresented: Binding(get: { problem != nil }, set: { if !$0 { problem = nil } })) {
                Button("OK", role: .cancel) {}
            } message: { Text(problem ?? "") }
        }
    }

    private var sourceSection: some View {
        Section {
            Button { kind = .folder; picking = .source; showingPicker = true } label: {
                HStack {
                    Label(kind == .folder && !sourceName.isEmpty ? sourceName : "A folder…", systemImage: "folder").foregroundStyle(.primary)
                    Spacer()
                    if kind == .folder && sourceBookmark != nil { Image(systemName: "checkmark").foregroundStyle(.tint).accessibilityLabel("Selected") }
                    else if kind == .folder { Text("Choose…").foregroundStyle(.tint) }
                }
            }
            .accessibilityIdentifier("Folder")
            Button { choosePhotos() } label: { choiceRow("Photo Library", "photo.on.rectangle", selected: kind == .photos) }
        } header: { Text("What to back up") } footer: {
            Text(kind == .photos
                 ? "Every photo and video, as the original file, filed in folders by year and month. Live Photos keep their video; edited photos are saved both ways."
                 : "For all of iCloud Drive: tap Browse, choose iCloud Drive, then tap Open without going into a folder.")
        }
    }

    private var limitFooter: String {
        if mode == .versioned {
            return keepSnapshots == 0
                ? "Every snapshot is kept until you delete it. The backup grows each time files change."
                : "After each backup, snapshots older than the newest \(keepSnapshots) are deleted, along with stored files nothing else needs."
        }
        if !keepReplaced { return "When a file changes, its copy in the backup is overwritten." }
        return keepPreviousDays == 0
            ? "When a file changes, the older copy moves to “\(PathSafety.previousVersionsFolder)” in the backup and stays there."
            : "When a file changes, the older copy moves to “\(PathSafety.previousVersionsFolder)”. After each backup, the ones older than \(Self.dayLabel(keepPreviousDays)) are deleted."
    }

    static func snapshotLabel(_ count: Int) -> String { count == 0 ? "All snapshots" : "Newest \(count)" }
    static func dayLabel(_ days: Int) -> String { days == 0 ? "Forever" : days == 365 ? "1 year" : "\(days) days" }

    private func choiceRow(_ title: String, _ symbol: String, selected: Bool) -> some View {
        HStack {
            Label(title, systemImage: symbol).foregroundStyle(.primary)
            Spacer()
            if selected { Image(systemName: "checkmark").foregroundStyle(.tint).accessibilityLabel("Selected") }
        }
    }

    private func choosePhotos() {
        Task {
            if await PhotoLibrary.requestAccess() { kind = .photos; sourceName = "Photos" }
            else { problem = BackupError.photosDenied.errorDescription }
        }
    }

    private func picked(_ result: Result<URL, Error>) {
        do {
            let url = try result.get()
            let started = url.startAccessingSecurityScopedResource()
            defer { if started { url.stopAccessingSecurityScopedResource() } }
            let bookmark = try Bookmarks.make(for: url)
            let picked = url.lastPathComponent == "com~apple~CloudDocs" ? "iCloud Drive" : url.lastPathComponent
            switch picking {
            case .source:
                kind = .folder
                sourceBookmark = bookmark
                sourceName = picked
                selection.removeAll()
            case .destination:
                destinationBookmark = bookmark
                destinationName = picked
            }
        } catch {
            if (error as? CocoaError)?.code != .userCancelled { problem = error.localizedDescription }
        }
    }

    private func save() {
        if kind == .folder, let sourceBookmark, let destinationBookmark,
           let source = try? Bookmarks.open(sourceBookmark, name: sourceName),
           let destination = try? Bookmarks.open(destinationBookmark, name: destinationName) {
            defer { source.close(); destination.close() }
            let inside = destination.url.standardizedFileURL.path.hasPrefix(source.url.standardizedFileURL.path + "/")
            if inside || destination.url.standardizedFileURL == source.url.standardizedFileURL {
                problem = BackupError.overlapping.errorDescription
                return
            }
        }
        let patterns = Exclusions.clean(excludes.split(whereSeparator: { $0 == "," || $0 == "\n" }).map(String.init))
        if var changed = editing {
            let trimmed = name.trimmingCharacters(in: .whitespaces)
            changed.name = trimmed.isEmpty ? changed.name : trimmed
            changed.destinationBookmark = destinationBookmark
            changed.destinationName = destinationName
            changed.mode = mode
            changed.keepReplaced = keepReplaced
            changed.selection = Self.minimal(selection)
            changed.excludes = patterns
            changed.keepSnapshots = keepSnapshots
            changed.keepPreviousDays = keepPreviousDays
            if movesBackup { changed.lastRun = nil }
            if changed.encrypted, !passphrase.isEmpty { model.setPassphrase(passphrase, for: changed.id) }
            model.update(changed)
        } else {
            model.addPlan(name: sourceName, source: kind == .photos ? Data() : (sourceBookmark ?? Data()),
                          destination: destinationBookmark, destinationName: destinationName,
                          mode: mode, keepReplaced: keepReplaced, selection: kind == .photos ? [] : Self.minimal(selection),
                          kind: kind, excludes: kind == .photos ? [] : patterns,
                          keepSnapshots: keepSnapshots, keepPreviousDays: keepPreviousDays,
                          passphrase: isEncrypted ? passphrase : nil)
        }
        dismiss()
    }

    /// Drops anything already covered by a selected parent folder.
    static func minimal(_ selection: Set<String>) -> [String] {
        selection.filter { path in !selection.contains { $0 != path && path.hasPrefix($0 + "/") } }.sorted()
    }
}

/// Browses the source one folder at a time so even a very large drive opens instantly.
struct SelectionBrowser: View {
    let bookmark: Data
    let name: String
    @Binding var selection: Set<String>

    var body: some View {
        SelectionFolder(bookmark: bookmark, relative: "", title: name, selection: $selection)
    }
}

private struct SelectionFolder: View {
    let bookmark: Data
    let relative: String
    let title: String
    @Binding var selection: Set<String>
    @State private var rows: [Listing] = []
    @State private var loading = true
    @State private var problem: String?

    /// A selected parent folder already covers everything inside it.
    private var covered: Bool { selection.contains { relative == $0 || relative.hasPrefix($0 + "/") } }

    var body: some View {
        List {
            if relative.isEmpty {
                Section {} footer: { Text(selection.isEmpty ? "Nothing ticked means everything is backed up. Tick items to back up only those." : "Only the ticked items are backed up.") }
            }
            if let problem { Text(problem).foregroundStyle(.secondary) }
            ForEach(rows) { row in
                HStack(spacing: 12) {
                    Button { toggle(row.path) } label: {
                        Image(systemName: covered || selection.contains(row.path) ? "checkmark.circle.fill" : "circle").font(.title3)
                    }
                    .buttonStyle(.borderless).disabled(covered)
                    .accessibilityLabel(selection.contains(row.path) ? "Remove \(row.name)" : "Include \(row.name)")
                    if row.isDirectory {
                        NavigationLink {
                            SelectionFolder(bookmark: bookmark, relative: row.path, title: row.name, selection: $selection)
                        } label: { Label(row.name, systemImage: "folder") }
                    } else {
                        Label(row.name, systemImage: "doc")
                        Spacer()
                        Text(Format.bytes(row.size)).font(.caption).foregroundStyle(.secondary)
                    }
                }
            }
        }
        .overlay { if loading { ProgressView() } else if rows.isEmpty && problem == nil { ContentUnavailableView("Empty folder", systemImage: "folder") } }
        .navigationTitle(title)
        .navigationBarTitleDisplayMode(.inline)
        .toolbar {
            if !selection.isEmpty { ToolbarItem(placement: .topBarTrailing) { Button("Clear") { selection.removeAll() } } }
        }
        .task { await load() }
    }

    private func toggle(_ path: String) {
        if selection.contains(path) { selection.remove(path) } else {
            // Ticking a folder replaces any ticks inside it.
            selection = selection.filter { !$0.hasPrefix(path + "/") }
            selection.insert(path)
        }
    }

    private func load() async {
        let bookmark = bookmark, relative = relative, title = title
        let result: Result<[Listing], Error> = await FileIO.blocking {
            Result {
                let scoped = try Bookmarks.open(bookmark, name: title)
                defer { scoped.close() }
                return try FileScanner.list(root: scoped.url, relative: relative)
            }
        }
        loading = false
        switch result {
        case .success(let listings): rows = listings
        case .failure(let error): problem = error.localizedDescription
        }
    }
}
