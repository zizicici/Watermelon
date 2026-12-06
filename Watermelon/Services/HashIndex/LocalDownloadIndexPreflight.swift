import Foundation

struct LocalIndexIncompleteError: LocalizedError {
    let result: LocalHashIndexBuildResult
    let iCloudPhotoBackupMode: ICloudPhotoBackupMode

    var errorDescription: String? {
        var parts: [String] = []
        if !result.unavailableAssetIDs.isEmpty {
            parts.append(String.localizedStringWithFormat(String(localized: "home.execution.log.unavailableItems"), result.unavailableAssetIDs.count))
        }
        if !result.failedAssetIDs.isEmpty {
            parts.append(String.localizedStringWithFormat(String(localized: "home.execution.log.failedItems"), result.failedAssetIDs.count))
        }
        let detail = parts.joined(separator: ", ")
        if !result.unavailableAssetIDs.isEmpty, iCloudPhotoBackupMode == .disable {
            return String(format: String(localized: "home.execution.log.indexIncompleteICloud"), detail)
        }
        return String(format: String(localized: "home.execution.log.indexIncomplete"), detail)
    }
}

enum LocalDownloadIndexPreflight {
    @MainActor
    static func run(
        assetIDs: Set<String>,
        buildService: any LocalHashIndexBuilding,
        iCloudPhotoBackupMode: ICloudPhotoBackupMode,
        iCloudAttempts: Int = 1
    ) async throws {
        try Task.checkCancellation()
        let staleAssetIDs = try await buildService.assetIDsRequiringBuild(from: assetIDs)
        try Task.checkCancellation()
        guard !staleAssetIDs.isEmpty else { return }
        let initial = try await buildService.buildIndex(
            for: staleAssetIDs, workerCount: 2, allowNetworkAccess: false,
            progressHandler: nil, tickHandler: nil
        )
        try Task.checkCancellation()
        var result = initial
        if iCloudPhotoBackupMode == .enable {
            for attempt in 0..<iCloudAttempts {
                guard !result.unavailableAssetIDs.isEmpty else { break }
                if attempt > 0 { try await Task.sleep(for: .seconds(3)) }
                let recovery = try await buildService.buildIndex(
                    for: result.unavailableAssetIDs, workerCount: 1, allowNetworkAccess: true,
                    progressHandler: nil, tickHandler: nil
                )
                try Task.checkCancellation()
                result = LocalHashIndexBuildResult(
                    requestedAssetIDs: result.requestedAssetIDs,
                    readyAssetIDs: result.readyAssetIDs.union(recovery.readyAssetIDs),
                    unavailableAssetIDs: recovery.unavailableAssetIDs,
                    failedAssetIDs: result.failedAssetIDs.union(recovery.failedAssetIDs),
                    missingAssetIDs: result.missingAssetIDs.union(recovery.missingAssetIDs)
                )
            }
        }
        guard result.incompleteAssetIDs.isEmpty else {
            throw LocalIndexIncompleteError(result: result, iCloudPhotoBackupMode: iCloudPhotoBackupMode)
        }
    }
}
