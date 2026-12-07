# iFetch for iPhone and iPad

A second copy of your files, somewhere you choose. Pick a folder in the Files app (iCloud Drive included), pick where its copy goes (a USB drive, a network share, another cloud, or the phone itself), and iFetch copies it — then copies only what changed next time.

No account, no iFetch server, no analytics. Originals are only ever read. Nothing is removed from a backup except older versions past a limit you choose.

**Status:** builds and passes 83 unit tests and 19 UI tests in the iOS Simulator. The UI tests drive the real app, including the system folder picker. Not yet run on a physical device, signed, or submitted. See [RELEASE.md](RELEASE.md) for what stands between this and TestFlight.

## What it does

- **Plain copy** (default): ordinary folders and files at the destination, readable on any computer without iFetch. A changed file's previous copy is moved to `_iFetch Previous Versions/<date>/` rather than overwritten (optional).
- **Snapshots**: every run is a point-in-time snapshot in a deduplicated `iFetchRepository`. Restore any snapshot to a new folder, check it for damage, or delete it and reclaim the space — in the app, or on a computer with `shared/repository.py`.
- **Photo library**: every photo and video as the original file, in folders by year and month, with Live Photo videos and edited versions.
- **Encrypted snapshots** (optional): a passphrase makes file names and contents unreadable at the destination. AES-256-GCM; the format is documented in `shared/repository.py`, which can read it on a computer (`pip install cryptography`). File sizes and counts remain visible. This code has not had an independent security review.
- **Older versions on your terms**: keep the newest N snapshots, or replaced files for N days, and the rest is cleaned up after each successful backup. The default keeps everything.
- **Getting files back**: restore a snapshot, a plain copy, or the files replaced on a given date into a new folder. Nothing is overwritten.
- **Incremental and resumable**: unchanged files are skipped by size and modification time. A paused, interrupted or failed run continues where it stopped.
- **Check for damage**: every copied file's SHA-256 is recorded; verification re-reads the backup and reports anything missing or altered (a failing drive, typically).
- **Problems are per file, not per run**: an unreadable file is listed and the rest still backs up. A full or unplugged destination stops the run with a plain explanation.
- **Choose what to include and leave out**: browse the source and tick folders or files; nothing ticked means everything. Leave things out by pattern (`*.tmp`, `node_modules`, `Old/Drafts`). Name, destination, mode and limits are editable later.
- **Storage at a glance**: what each backup occupies, what its older versions occupy, what deduplication saved, and free space at the destination.
- **Several backups, one tap**: "Back Up All" runs them one after another.
- **Background**: on iOS 26+ a started backup asks the system to keep running after you leave the app (`BGContinuedProcessingTask`). On iOS 17–18 it pauses cleanly and resumes when you return.
- **Automation**: a "Run iFetch Backups" Shortcuts action, for all backups or one, for time-of-day or on-charger automations. Optional "only on Wi-Fi" and "only while charging".
- **Diagnostics**: a local log of runs and failures, exportable from Settings for bug reports. Never sent anywhere by the app.
- **Computer tab**: a remote control for [`ifetch serve`](../docs/webui.md) on your Mac, PC or NAS. Run `ifetch serve --phone` there and scan the code it prints (or paste the link) — then sign in (including typing the 2FA code your phone just received), browse iCloud Drive, start and stop downloads, watch progress, and run the server's two checks (files that exist only in iCloud; backed-up files since deleted from iCloud). The Apple ID password is never typed into or sent from the phone.

## Build and run

Requires macOS with Xcode 26 or later (the iOS 26 SDK) and [XcodeGen](https://github.com/yonaskolb/XcodeGen).

```sh
brew install xcodegen
cd ios
xcodegen generate
open iFetch.xcodeproj
```

Set your own bundle identifier in `ios/project.yml` (`PRODUCT_BUNDLE_IDENTIFIER`) and choose a signing team to run on a device.

Tests:

```sh
cd ios
xcodebuild -project iFetch.xcodeproj -scheme iFetch \
  -destination 'platform=iOS Simulator,name=iPhone 17 Pro' CODE_SIGNING_ALLOWED=NO test
python3 -m pytest ../shared/test_repository.py
```

To try it in the simulator without a file picker, launch with `-demo` (seeds sample folders and two backups) and optionally `-demo-run` (starts them). `-reset` wipes the app's data first; `-slow` delays each file so a run can be paused. Debug builds only.

The photo-library UI test needs photo access granted once: `xcrun simctl privacy booted grant photos com.ifetch.mobile`.

## Layout

```
ios/project.yml                 XcodeGen project (app + unit tests)
ios/iFetch/Core/                Engine: scanning, copying, snapshots, verify, restore, persistence
ios/iFetch/Remote/              Client for `ifetch serve` (docs/webui-api.md in the main repo)
ios/iFetch/UI/                  SwiftUI screens
ios/iFetchTests/                83 unit tests (engine, safety, encryption, review findings, model, remote client)
ios/iFetchUITests/              19 UI tests that drive the app in the simulator
shared/repository.py            Read/verify/restore/prune a snapshot repository on any computer
shared/test_repository.py       Its tests
PRODUCT-SPEC.md                 Product direction and what is and is not built
RELEASE.md                      Path to TestFlight and the App Store
store/                          Privacy policy, help page and App Store listing drafts
```

## Where backups live

| Mode | At the destination |
|---|---|
| Plain copy | `<destination>/<folder name>/…` plus a hidden `.ifetch/manifest.json` (sizes, dates, SHA-256) |
| Snapshots | `<destination>/iFetchRepository/objects/<sha256>` and `snapshots/<uuid>.json` |

"On this iPhone" is the app's Documents folder, visible in Files under On My iPhone › iFetch.

On a computer:

```sh
python shared/repository.py /path/to/iFetchRepository list
python shared/repository.py /path/to/iFetchRepository verify
python shared/repository.py /path/to/iFetchRepository restore --id UUID --output /new/folder
python shared/repository.py /path/to/iFetchRepository prune --id UUID          # dry run
python shared/repository.py /path/to/iFetchRepository prune --id UUID --apply
```

## Known limits

- Not tested on a physical device. Real iCloud placeholders, USB drives, SMB shares and third-party cloud providers each behave differently through the Files app and need to be exercised; see RELEASE.md.
- One device should write to a given backup at a time.
- iOS decides how long background work may run. Very large first backups are best started with the phone on a charger and the app open.
- Files whose names differ only by upper/lower case can collide on a case-insensitive destination.
- English only so far.
- The Computer tab needs the phone and computer on the same network (`ifetch serve --phone`). Scanning needs a real device; the simulator has no camera, so paste or type the link there. That connection is plain HTTP unless you put it behind HTTPS or a VPN; the main project's docs explain the exposure.
