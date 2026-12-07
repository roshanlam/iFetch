# iFetch help

## Getting started

1. Tap **New Backup**.
2. Choose what to back up: a folder from the Files app (iCloud Drive included) or your photo library.
3. Choose where the copy goes: a USB drive, a network share, another cloud app, or this iPhone.
4. Tap **Save**, then **Back Up Now**. Next time, only what changed is copied.

To back up all of iCloud Drive: when choosing the folder, tap **Browse**, choose **iCloud Drive**, then tap **Open** without going into a folder.

## Common questions

**The backup stopped when I locked my phone.** On iOS 26 and later a backup you start keeps going and shows progress on the Lock Screen. On earlier versions iOS pauses it; open iFetch and it carries on from where it stopped without recopying.

**"iFetch no longer has access to…"** The drive was renamed or reformatted, or the folder moved. Open the backup, tap **Edit**, and choose the destination again.

**Some files were not backed up.** Open the backup and tap the warning under *Last backup* to see each file and the reason. Files still downloading from iCloud, or open in another app, usually succeed on the next run.

**How do I get my files back?** *Plain copy* backups are ordinary folders: open them in the Files app, or use **Restore to a Folder…** in the backup's screen. *Snapshots* are restored from the same screen: tap a snapshot, then **Restore to a Folder…**. Restoring always creates a new folder and never overwrites anything.

**The backup keeps growing.** Open the backup, tap **Edit**, and under *Older versions* choose how many snapshots, or how many days of replaced files, to keep.

**Can it run by itself?** Yes, with the Shortcuts app: Automation › New Automation › pick a time or *When charger connects* › add the action **Run iFetch Backups**. Settings › *When to back up* can hold automations back until the phone is on Wi-Fi or charging.

**My drive does not appear.** It has to show up in the Files app first. Drives must be formatted APFS, exFAT or FAT32; some need more power than an iPhone provides and work only through a powered hub.

## Reporting a problem

In iFetch, open **Settings › Export Diagnostics**, and attach the file to a report at <https://github.com/roshanlam/iFetch/issues>. The file lists backup runs and the names of files that failed. It contains no file contents.
