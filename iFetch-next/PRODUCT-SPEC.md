# iFetch Mobile — product, architecture and implementation guide

**Status (1 Dec 2026):** simulator-verified; not yet device-tested, signed or released. The section immediately below records what is built. Sections 1–7 describe the product direction and are unchanged except where marked; where they say "planned" and the status section says "built", the status section is right.

## 0. What is built

| Area | State |
|---|---|
| One backup engine (replaces the two earlier ones) | Built; see README for current test counts |
| Plain-copy mode: ordinary files, incremental, optional kept versions with an optional age limit, restore to a folder | Built |
| Snapshot mode: portable `iFetchRepository`, dedup, restore, verify, delete with reclaim | Built, in-app and in `shared/repository.py`; round-tripped both ways |
| Resume after pause, interruption or failure; per-file issues instead of aborting | Built |
| Queue with automatic advance ("Back Up All") | Built |
| Progress with bytes, speed and time remaining | Built |
| Free-space check, destination-lost and disk-full handling | Built |
| File names the destination cannot store | Built (substitution); untested on real exFAT/SMB |
| Background continuation (iOS 26+), pause/resume fallback (iOS 17–18) | Built; needs a device to confirm |
| Shortcuts action for automation, for all backups or one | Built |
| Keep-limits (newest N snapshots; replaced versions for N days) | Built |
| Exclusion patterns; "only on Wi-Fi" and "only while charging" | Built |
| Editing a backup's name, destination, mode and limits | Built |
| Storage figures per backup, including what deduplication saved | Built |
| Saved backups survive app updates (tolerant decoding, unreadable files kept aside) | Built |
| A run cut off by the app closing is reported and resumable | Built |
| Diagnostics log with export | Built |
| Computer tab speaking the real `ifetch serve` API, including 2FA entry | Built; verified against a local server, not signed in to Apple |
| Onboarding, history, issue lists, settings, icon, privacy manifest | Built |
| Standalone FastAPI server adapter (`server/`) | **Removed.** It duplicated `ifetch serve` with a second, incompatible API |
| Direct Google Drive OAuth upload (section 3) | Not built. Google Drive works only if its Files provider allows folder writes |
| QR pairing with `ifetch serve --phone` | Built (scanner needs a real device to test) |
| Phone-to-computer streaming, pinned TLS (section 4) | Not built. The Computer tab link is plain HTTP on the local network |
| Server reports in the Computer tab (only-in-iCloud, deleted-from-iCloud) | Built against the documented API; not exercised against a signed-in server |
| Client-side encryption | Built for snapshot backups (AES-256-GCM, passphrase); readable by `shared/repository.py`. Not independently reviewed |
| Photos library backup | Built: originals by year and month, Live Photo videos, edits. Tested in the simulator only |
| Localisation | Not built (English only) |
| Physical-device testing, TestFlight, App Store | Not done; see RELEASE.md |


## 1. Product vision

A privacy-first, open-source backup and migration application for iCloud Drive, local computers, external storage and Google Drive. No mandatory iFetch account or centralized service. A minimal Bear-inspired interface uses restrained typography, native navigation, muted red accents, light/dark appearance, accessible labels and clear transfer states. The goal is simple setup for ordinary users and powerful automation for CLI users.

## 2. User experience

On first launch, explain folder permissions and offer New Backup. Select a source using the Apple Files folder picker; browse, search and select files/folders. Select a destination, choose standard or versioned backup (planned choice), review estimated size/free space, then enqueue. Transfers show progress, pause/resume, retry and errors. History shows snapshots and restoration; settings manages destinations, paired devices and retention. Never delete original files as a side effect of backup.

### Destination flows

| Destination | User setup | Execution | Current status |
|---|---|---|---|
| On My iPhone | Choose folder or app storage | Phone reads and writes files | Implemented, device untested |
| USB SSD | Connect drive and select writable folder | Phone copies via Files | Provider-dependent, untested |
| NAS / SMB | Connect in Files and select share folder | Phone copies via Files | Provider-dependent, untested |
| Google Drive | Sign in with Google and grant access | Phone stages and uploads batches | Direct OAuth/API planned; Files provider possible, untested |
| My Computer | Start receiver CLI, scan QR or enter pairing code | Phone streams selected files over encrypted LAN | Planned |
| Remote iFetch server | Authenticate upstream CLI, configure HTTPS and token | Computer fetches iCloud directly | Manual server adapter implemented; upstream compatibility unverified |

## 3. Google Drive (proposed)

Choose Google Drive, authorize through Google's official native OAuth flow (authorization code with PKCE; system browser or Google Sign-In SDK), use a narrowly scoped `drive.file` grant for app-created or explicitly authorized files, and create/select a backup folder. No embedded client secret. Store credentials securely in Keychain, handle expiry, revocation and account switching. Use Drive resumable uploads, persist upload session and acknowledged offset, check server offset after reconnect, retry transient errors with exponential backoff, and verify size/hash where available. Stage bounded batches of iCloud files locally; do not assume iCloud provides public HTTP URLs or byte-range access. Respect iOS suspension and available disk. Standard backup preserves folder names and filenames; versioned mode uses the portable repository. No separate laptop is required. OAuth setup, consent screen and real uploads are not present in the supplied app.

References for implementation: https://developers.google.com/identity/protocols/oauth2/native-app ; https://developers.google.com/workspace/drive/api/guides/manage-uploads ; https://developers.google.com/workspace/drive/api/guides/api-specific-auth

## 4. Computer pairing and transfer (proposed)

Desired CLI: `ifetch serve --destination ~/Backups` (not an existing command in this preview). The CLI starts a local HTTPS receiver, displays a QR code and optional manual pairing flow, and waits for approval. QR payload includes protocol version, endpoint, server public-key fingerprint and short-lived random single-use pairing secret. Use trusted TLS or explicit certificate/public-key pinning; do not disable certificate validation. Manual pairing must authenticate server identity too, e.g. through an out-of-band verified fingerprint. Require explicit approval on computer; exchange secret for a revocable device credential, save in Keychain, and never log credentials. Expire pairing secrets, rate-limit attempts, and let users revoke devices. Bonjour discovery is optional; ask for local network and camera permissions when needed. Same LAN or a private VPN is required by default; no public relay.

Two separate modes:

1. **Phone-to-computer:** iPhone reads selected iCloud folders with native permissions, sends file manifest and chunks to computer. Computer writes to configured destination. No Apple login on laptop needed. Phone must remain available; iOS background execution is restricted.
2. **Computer-managed:** computer authenticates to upstream iFetch separately, downloads directly from iCloud and writes to disk/NAS/cloud. Phone acts as controller. Backup continues when phone closes, as long as computer/service remains running and authenticated. Do not transfer Apple passwords or cookies from phone.

Proposed API (not implemented): `POST /pair`, `GET /capabilities`, `POST /transfers`, `GET /transfers/{id}`, `PUT /transfers/{id}/files/{fileID}/chunks`, `POST /transfers/{id}/commit`, `POST /transfers/{id}/cancel`, `DELETE /devices/{id}`. Server validates authorization, sizes, hashes, offsets, paths and quotas. Acknowledge chunks only after durable writes; use idempotent retries and atomic commit; reject traversal, symlinks escaping root and unsafe overwrites. QR pairing, receiver endpoints and streaming must still be implemented. The current remote API is only GET/POST `/jobs` with bearer-token auth and a fixed server-side source/destination.

## 5. Transfer engine and background execution

Existing Files/Transfers workflow supports search/multi-selection, persisted queue, up to four parallel file reads, chunked reading, completed-file checkpoints, pause and resume. Interrupted individual files restart from zero; automatic queue advancement is missing. A source that changes during a resumed job can produce a mixed-version snapshot. Keep source unchanged for now.

Next: unified job state machine (queued, preparing, running, paused, retrying, failed, completed, cancelled), bounded parallelism and disk staging, per-file byte checkpoints, resumable upload transport, retry/backoff, cancellation cleanup, capacity checks, progress/speed/ETA, and durable atomic journals. Verify source identity/version on resume. Native Files providers may require NSFileCoordinator and may not expose network-level resume. Background URLSession can support HTTP transfers but arbitrary file-provider reads and precise schedules are not guaranteed by iOS. Server-side scheduling is the reliable alternative when the server stays available.

## 6. Shared backup format

Current portable repository layout:

```
iFetchRepository/
  objects/<lowercase SHA-256>
  snapshots/<UUID>.json
```

Objects are raw file bytes, deduplicated by SHA-256. Version 1 manifests contain `version`, `id`, `createdAt` (ISO 8601), `source`, `directories` (relative paths), and `files` (entries with `path`, `sha256`, `bytes`). Publish manifests only after objects. Python tool works across macOS/Linux/Windows; Swift queue produces the new format. Existing upstream CLI format and original iOS Home/History format are separate and not automatically migrated. Native portable restore/management UI is unfinished. Use one writer at a time; do not prune during backups.

Future standard mode should preserve a normal directory tree readable without iFetch, with safe conflict handling and no implicit deletion. Versioned mode offers historical snapshots, deduplication, verification and point-in-time restore. Define schema compatibility, filename normalization, case conflicts, package handling, metadata preservation, locking, transactional commits and cross-platform test fixtures before declaring the format stable. Optional authenticated client-side encryption is planned, not implemented; it needs a documented key recovery and format strategy.

## 7. Storage management and scheduling

Python CLI currently supports usage, list, verify, restore and snapshot pruning. Prune defaults to dry run; apply removes selected manifest and unreferenced objects. It does not reclaim abandoned partial files. Future iOS Storage screen should show logical vs physical bytes, dedup savings, available space, retention preview, verification and restore. Require confirmation for destructive actions and preserve at least a user-selected recovery policy.

Unattended scheduling belongs on the computer: the main iFetch CLI under cron, launchd or Docker (see docs/scheduling.md in the main repository). On the phone, a Shortcuts automation running the "Run iFetch Backups" action is the supported way to schedule. Future backup plans should save source, destination, execution mode, retention, schedule, Wi-Fi/power preferences, last run and failure status; use server scheduling for unattended operations. iOS-only plans should be manual or opportunistic, not promise nightly execution.

## 8. Run the current source

See README.md. In short: `brew install xcodegen`, then in `ios/` run `xcodegen generate` and open `iFetch.xcodeproj`. For the computer side, install the main iFetch package and run `ifetch serve`; there is no separate server in this folder any more.

## 9. Source tree

```
ios/project.yml               XcodeGen configuration (app and tests)
ios/iFetch/Core/              Engine, repository, persistence, background handling
ios/iFetch/Remote/            Client for `ifetch serve`
ios/iFetch/UI/                SwiftUI screens
ios/iFetchTests/              Unit tests
ios/iFetchUITests/            UI tests
shared/repository.py          Portable repository CLI
shared/test_repository.py     Its tests
README.md                     Setup, behaviour and limits
RELEASE.md                    Device test plan and release checklist
PRODUCT-SPEC.md               This document
```

## 10. Implementation priorities and acceptance criteria

1. Device feasibility: real iCloud placeholders, security-scoped bookmarks, USB and SMB writes, disk-full/disconnect tests; no unsupported destination advertised.
2. Unified backup engine and polished UI: standard/versioned option, multi-selection, accessible navigation, automatic queue advancement, retry, native history/restore/storage management; no duplicate legacy workflow.
3. Secure computer receiver: QR/manual pairing, identity pinning, device revocation, phone-to-computer streaming, resumable chunks and CLI integration; test replay, tampering, network interruption and path traversal.
4. Google Drive: OAuth, least-privilege scope, upload session recovery, quota/error handling, account removal, provider test; files verifiably restored.
5. Cross-platform format: Swift/Python fixture round trips, compatibility with upstream or explicit migration, retention safeguards, concurrency and crash tests.
6. Release: build, device test, accessibility, privacy/security review, icon/screenshots, App Store Connect metadata, privacy disclosures, TestFlight internal then external beta, fix issues and submit for App Review.

## 11. Validation performed

Built with Xcode 27 for the iOS Simulator with no warnings. 39 XCTest cases pass, covering both backup modes, incremental runs, pause and resume, unreadable files, links, selection, overlap and missing-destination refusal, verify, restore, snapshot deletion, hostile manifest paths, plan persistence, queueing and the remote client. 13 pytest cases cover the Python tool. A repository written by the app was verified, restored and prune-checked by the Python tool, and one written by the Python tool was verified and restored by the app. 11 XCUITest cases drive the running app: first launch, backing up, re-running, damage checks, snapshot delete, editing what is included, removal, Computer-tab errors, and creating a backup, the overlap refusal and a snapshot restore through the system folder picker. The remote client's requests were replayed against a locally running `ifetch serve` (signed out; no Apple account was used).

Not validated: anything requiring a physical device, real iCloud Drive, external storage, a network share, a third-party file provider, background execution, signing or distribution.

## 12. What would make this matter to far more people

In order of expected reach:

1. **Photos.** Backing up the photo library to a drive or NAS without paying for more iCloud storage is the request with the largest audience by a wide margin, and PhotoKit gives an app direct, permissioned access with no Apple ID password. It reuses this engine's destination, incremental, verify and background machinery.
2. **Device proof.** A short, honest compatibility table (which drives and providers work) is worth more than any feature, because it is what people search for before installing.
3. **Localisation.** The strings are already SwiftUI localisation keys; a String Catalog and a handful of languages is mostly translation work.
4. **Encryption for untrusted destinations** (someone else's NAS, a cloud provider), with a recovery story designed before the format is.
5. **Safer pairing for the Computer tab** (section 4) so it does not depend on a plain-HTTP token on the LAN. This needs changes in the main iFetch package and deserves its own review.
