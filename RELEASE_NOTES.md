# iFetch 1.2.0

Setup is now one command, and iFetch has an iPhone and iPad app in the same
repository. Everything here is backward-compatible with 1.1.0.

## The headline changes

- **`ifetch setup`.** One guided command for a first run: it asks for your
  Apple Account, stores the password in the system keyring, signs in with the
  six-digit code and remembers the account. After it, no command needs
  `--email` or `ICLOUD_EMAIL`.
- **`ifetch serve --phone`.** Makes the web UI reachable on your own network
  and prints a QR code, so the iFetch iPhone app links with one scan.
- **No more certificate errors on python.org macOS installs.** When Python
  ships without a trust store, iFetch falls back to the `certifi` bundle that
  is already installed.
- **`ifetch-adpcheck`.** Validates Advanced Data Protection against a live
  account in one command.
- **iFetch for iPhone and iPad** (source in `iFetch-next/`, not yet on the App
  Store). Backs up a Files folder or the photo library to a drive, a network
  share or another cloud: incremental, resumable, with snapshots, optional
  encryption, verify and restore. See `iFetch-next/README.md`.

See `CHANGELOG.md` for the complete list.

---

# iFetch 1.1.0

iFetch grows from a focused downloader into a full iCloud Drive backup and
recovery toolkit. Everything here is backward-compatible with 1.0.0 — same
commands, same defaults — with one thing worth knowing before you upgrade.

**Heads-up (upgrading from 1.0.0):** Apple package bundles (`.key`, `.pages`,
`.numbers`, `.xcodeproj`, …) now come back as real, usable folders by default
instead of the raw ZIP archive Apple serves. Pass `--no-expand-packages` if you
want the old ZIP behavior.

## The headline changes

- **Crash-safe resume and repair.** A download cut off by a closed laptop, a
  dropped connection or a power cut can be finished without starting over.
  `ifetch resume` fetches only the unfinished files, without re-listing your
  whole drive; `ifetch repair` reports what was left behind and, with
  `--check-digests`, files that no longer match the checksum recorded when they
  were downloaded.
- **A recovery toolkit, not just a downloader.** `ifetch plan` dry-runs a sync
  before it touches anything, `ifetch audit` reconciles iCloud against your
  disk, `ifetch recover` finds what is missing or evicted, `ifetch snapshot`
  keeps dated states you can diff and restore, and `ifetch conflicts` spots
  renamed, moved or duplicated files instead of downloading them again.
- **Advanced Data Protection and shared folders.** ADP is replay-proven / not
  live-validated; shared folders are pinned by a contract-test harness, not a
  live cross-account run. #31 and #32 are still open.

- **Sturdier on long, unattended runs.** If Apple's session expires partway
  through a run, iFetch now renews it once, for every worker at the same
  time, instead of failing every remaining file. When Apple throttles,
  retries wait a random, growing delay, and wait exactly as long as Apple
  asks when it says so. A few large files now download over several
  connections at once. Total requests still never exceed `--max-workers`,
  and `--range-concurrency` tunes this per file.

## Also new

- **Web UI** — `ifetch serve`, for sign-in, browsing and downloading without a terminal.
- **Backup safety** — `ifetch guard` finds files that exist only on Apple's servers and are missing from every backup of your Mac; `ifetch vanish` flags files deleted from iCloud.
- **Uploads** — `ifetch uplink` restores files iCloud is missing, and never overwrites, renames or deletes anything.
- **Ops** — `--bwlimit` (rclone-style bandwidth timetables), run-outcome notifications (Healthchecks.io / ntfy / webhooks), and an official Docker image.
- **Faster on large drives** — big folders no longer slow down as the run goes on.
- **From the community** — `--skip-existing` and `--retry-failed`, with thanks to external contributors.
- **Demo GIF and Try it CTA** — first successful run (auth → package expand → fast-path re-run) in the README, plus an above-fold Try it CTA.

Full details are in the [CHANGELOG](https://github.com/roshanlam/iFetch/blob/main/CHANGELOG.md).
