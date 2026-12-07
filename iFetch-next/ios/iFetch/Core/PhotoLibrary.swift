import Foundation
import Photos

/// Identifies one stored resource of one photo-library item (a Live Photo has
/// a still and a video; an edited photo also has the edited rendering).
struct PhotoRef: Sendable, Equatable {
    let assetID: String
    let type: Int
    let filename: String
}

/// Reads the photo library as if it were a folder tree: `2026/2026-12/IMG_0001.HEIC`.
/// Originals are exported untouched, with their Live Photo video and RAW
/// companion; an edited photo also gets its edited version beside it.
enum PhotoLibrary {
    static var status: PHAuthorizationStatus { PHPhotoLibrary.authorizationStatus(for: .readWrite) }
    static var isAllowed: Bool { status == .authorized || status == .limited }

    @discardableResult
    static func requestAccess() async -> Bool {
        let status = await PHPhotoLibrary.requestAuthorization(for: .readWrite)
        return status == .authorized || status == .limited
    }

    private static let wanted: [PHAssetResourceType: String] = [
        .photo: "", .video: "", .audio: "", .alternatePhoto: "", .pairedVideo: "",
        .fullSizePhoto: " (edited)", .fullSizeVideo: " (edited)", .fullSizePairedVideo: " (edited)",
    ]

    /// Folder for an item, from the date it was taken.
    static func folder(for date: Date?, calendar: Calendar = .current) -> String {
        guard let date else { return "Undated" }
        let parts = calendar.dateComponents([.year, .month], from: date)
        guard let year = parts.year, let month = parts.month else { return "Undated" }
        return String(format: "%04d/%04d-%02d", year, year, month)
    }

    /// The file name a resource is stored under. Edited renderings are all
    /// called "FullSizeRender" by Photos, so they take the original's name.
    static func fileName(original: String, resource: String, suffix: String) -> String {
        guard !suffix.isEmpty else { return PathSafety.sanitizedComponent(resource) }
        let stem = (original as NSString).deletingPathExtension
        let ext = (resource as NSString).pathExtension
        return PathSafety.sanitizedComponent(stem + suffix + (ext.isEmpty ? "" : "." + ext))
    }

    /// Two different items can share a name (two cameras, both "IMG_0001").
    /// Every item in such a clash gets part of its library ID in the name, so
    /// which one "wins" never depends on the order the library lists them in.
    static func resolveClashes(_ items: [(path: String, id: String)]) -> [String] {
        var counts: [String: Int] = [:]
        for item in items { counts[item.path.lowercased(), default: 0] += 1 }
        return items.map { item in
            guard counts[item.path.lowercased(), default: 0] > 1 else { return item.path }
            let tag = String(item.id.prefix(8)).replacingOccurrences(of: "/", with: "_")
            let ext = (item.path as NSString).pathExtension
            let stem = (item.path as NSString).deletingPathExtension
            return "\(stem) (\(tag))" + (ext.isEmpty ? "" : "." + ext)
        }
    }

    static func scan(cancel: CancelToken, onProgress: (Int) -> Void = { _ in }) throws -> ScanResult {
        guard isAllowed else { throw BackupError.photosDenied }
        let options = PHFetchOptions()
        options.includeHiddenAssets = true
        options.sortDescriptors = [NSSortDescriptor(key: "creationDate", ascending: true)]
        let assets = PHAsset.fetchAssets(with: options)
        var found: [(path: String, id: String, ref: PhotoRef, mtime: Double)] = []
        for index in 0..<assets.count {
            try cancel.check()
            let asset = assets.object(at: index)
            let resources = PHAssetResource.assetResources(for: asset)
            let original = resources.first { $0.type == .photo || $0.type == .video }?.originalFilename ?? resources.first?.originalFilename ?? "Item"
            let folder = folder(for: asset.creationDate)
            let changed = (asset.modificationDate ?? asset.creationDate ?? .distantPast).timeIntervalSince1970
            for resource in resources {
                guard let suffix = wanted[resource.type] else { continue }
                let name = fileName(original: original, resource: resource.originalFilename, suffix: suffix)
                found.append((folder + "/" + name, asset.localIdentifier,
                              PhotoRef(assetID: asset.localIdentifier, type: resource.type.rawValue, filename: resource.originalFilename), changed))
            }
            if index % 200 == 0 { onProgress(found.count) }
        }
        let paths = resolveClashes(found.map { ($0.path, $0.id) })
        var result = ScanResult()
        var seen = Set<String>()
        for (item, path) in zip(found, paths) where PathSafety.isSafeRelative(path) && seen.insert(path.lowercased()).inserted {
            result.files.append(ScannedFile(path: path, url: URL(fileURLWithPath: "/dev/null"), size: -1, mtime: item.mtime, dataless: false, photo: item.ref))
        }
        result.files.sort { $0.path < $1.path }
        result.directories = Array(Set(result.files.flatMap { file -> [String] in
            let month = (file.path as NSString).deletingLastPathComponent
            let year = (month as NSString).deletingLastPathComponent
            return year.isEmpty ? [month] : [year, month]
        })).sorted()
        onProgress(result.files.count)
        return result
    }

    /// Writes one resource to `url`, waiting for it (and for iCloud, if the
    /// original is not on the device).
    static func export(_ ref: PhotoRef, to url: URL) throws {
        guard let asset = PHAsset.fetchAssets(withLocalIdentifiers: [ref.assetID], options: nil).firstObject,
              let resource = PHAssetResource.assetResources(for: asset).first(where: { $0.type.rawValue == ref.type && $0.originalFilename == ref.filename })
        else { throw BackupError.notFound("The photo") }
        let options = PHAssetResourceRequestOptions()
        options.isNetworkAccessAllowed = true
        let done = DispatchSemaphore(value: 0)
        var failure: Error?
        PHAssetResourceManager.default().writeData(for: resource, toFile: url, options: options) { error in
            failure = error
            done.signal()
        }
        done.wait()
        if let failure { throw failure }
    }
}
