# Path to release

Done in this tree: the app builds with no warnings, 39 unit tests and 11 UI tests pass in the simulator (the UI tests create a backup, restore a snapshot and hit the overlap refusal through the real folder picker), backups made by the app verify and restore with the Python tool and the reverse, the remote client was checked against a running `ifetch serve`, and the bundle carries an icon, accent colour and privacy manifest.

Nothing below has been done. Each needs hardware or accounts that were not available.

## 1. On a real device (the gate for everything else)

Run each of these and write down what happened; do not advertise a destination that fails.

- [ ] Source: whole iCloud Drive, with files not downloaded to the phone. Confirm they download, copy, and that the phone's free space recovers afterwards.
- [ ] Source: a folder with 50,000+ files. Watch memory and how long the scan takes.
- [ ] Destination: USB-C SSD (APFS and exFAT). Unplug mid-run; confirm the run stops with the "destination disappeared" message and resumes after re-plugging.
- [ ] Destination: SMB share via Files › Connect to Server. Drop Wi-Fi mid-run.
- [ ] Destination: a third-party provider (Google Drive, Dropbox, OneDrive). Many do not allow writing folders through the picker; note which work.
- [ ] Destination full: confirm the up-front warning and the mid-run stop.
- [ ] Names with `: * ? " < > |` to an exFAT drive: confirm they are written with `_` substitutions.
- [ ] Lock the phone mid-backup on iOS 26+: confirm the system progress UI appears and the run continues. On iOS 17/18: confirm it pauses and resumes on return.
- [ ] Reboot the phone, reopen the app: bookmarks to source and destination still resolve.
- [ ] Shortcuts automation with "Run iFetch Backups", for all backups and for one chosen backup; with "Only while charging" on and the phone unplugged, confirm it declines.
- [ ] Photo library: a real library with iCloud Photos "Optimise Storage" on, Live Photos, edited photos, videos over 1 GB. Confirm originals download and a second run copies nothing. Try "Limited Access".
- [ ] Encrypted snapshots to a NAS: back up, restore on the phone, then verify and restore the same folder on a computer with `shared/repository.py`.
- [ ] Kill the app mid-backup (swipe away); reopen and confirm "Interrupted" is shown and Resume finishes the run. _(Passes in the simulator via `testARunCutOffByClosingTheAppIsReportedAndResumes`; still worth one try on a phone.)_
- [x] Install a build over the previous one with backups set up; confirm they are all still listed. _(Simulator, 2026-12-28.)_
- [ ] VoiceOver through New Backup → run → detail. _(Simulator, 2026-12-28: dark mode and the largest accessibility text size checked on every tab, text wraps without clipping; the full UI suite incl. the accessibility audit passes on iPad Pro 13" too. VoiceOver itself still needs a device.)_ Largest Dynamic Type size on every screen (the automated audit covers labels, traits and hit areas, not contrast or clipping). Dark mode. iPad.
- [ ] Computer tab: `ifetch serve --phone` on another machine, link by scanning the code with the camera, then a real 2FA sign-in.

## 2. Before TestFlight

- [x] Your own bundle identifier and team in `ios/project.yml` (com.roshanlam.ifetch, J48V44VU78).
- [ ] Confirm the `processing` background mode and `BGTaskSchedulerPermittedIdentifiers` entry are what `BGContinuedProcessingTask` needs on device; remove the mode if it is not.
- [ ] Review the app icon (current one is generated placeholder art).
- [x] Host `store/privacy-policy.md` and `store/support.md` (GitHub Pages is enough) and use their URLs. Listing text is drafted in `store/listing.md`.
- [x] App Store screenshots in the required sizes.
- [x] App Privacy answers: Data Not Collected (published).
- [ ] Export compliance: `ITSAppUsesNonExemptEncryption` is set to false. The app now encrypts user files, but only with Apple's own CryptoKit (AES-GCM) and CommonCrypto (PBKDF2), which normally still qualifies for the exemption. Re-read Apple's current export-compliance questions before submitting and change the key if the answer differs.
- [ ] Have the encryption code (`ios/iFetch/Core/Cipher.swift`) reviewed by someone who does this for a living before advertising it.

- [x] EU Digital Services Act: declared non-trader.
- [x] App Store Connect listing for 1.0.0 filled in (manual release; China mainland excluded).

## 3. App Review notes worth preparing

- Local network permission is used only for the Computer tab, to reach the user's own server.
- `UIFileSharingEnabled` exposes the app's Documents folder so on-device backups are visible in Files.
- Photo library access is used only to copy originals to the user's chosen destination; say so, and that nothing is uploaded by the app.
- Camera access is used only to scan a QR code shown by the user's own computer.
- `UIBackgroundModes: processing` plus the `<bundle id>.backup` task identifier exist only so a backup the user started can keep running as a `BGContinuedProcessingTask` on iOS 26+, with system progress UI. The app never schedules work on its own.
- The app does not sign in to Apple accounts. The Computer tab relays a 2FA code to software the user runs on their own computer.

## 4. Then

Internal TestFlight → fix → external beta → App Store submission.
