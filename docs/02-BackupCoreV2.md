# 备份核心流程（当前实现）

## 1. 两条执行主线

当前代码里有两层执行链路：

1. **通用上传链路**
   `BackupSessionController` / `BackupCoordinator` / `AssetProcessor`
   控制器 + 准备 + 并行执行 + 单 asset 处理
2. **首页执行链路**
   `HomeExecutionCoordinator` 在通用上传链路外，再拼上本地索引预检查、同步月份内联下载和纯下载月份执行

通用上传链路同时被 `BackgroundBackupRunner`（后台备份）使用——它通过 `DependencyContainer.makeForBackgroundTask()` 拉起独立依赖；符合后台调度条件的远端节点写前走 `RemoteLiteRepoGateway.prepareBackgroundWrite(...)`，然后复用 `BackupCoordinator.runBackup(...)`。External Storage 不进入后台备份候选集；若内部误传为后台运行，也会安全 skip。

后台自动备份逐节点读取备份模式的默认数据源（节点覆盖值优先，否则沿用 App 默认值；全部照片和视频、仅照片、仅视频、特定相册），与当前及上一个自然月取交集。设备资源清单在同一次唤醒内按媒体类型分别懒加载、缓存；相册复用备份准备阶段的多相册去重与前后校验，且按月份范围的 cutoff 下推 `creationDate` 谓词，不把整个相册读进内存（选“全部时间”的快捷指令没有 cutoff，仍是完整枚举）。相册失效、权限不足或已保存的选择损坏时该节点失败并记录错误，不扩大到全图库；其他可运行节点继续执行。快捷指令默认使用运行时节点的备份默认数据源，也可显式选择数据源和独立的相册组合；显式参数优先。

自动备份每轮结束后最多发送一条本地汇总通知，按各节点独立的成功、失败通知开关筛选结果。多个节点时列出成功节点和各失败节点的原因，只有一个需要通知的节点时沿用单节点详细文案；无可通知结果时静默。只有完整完成并释放写锁后才记录成功；成功但没有实际传输任何文件的节点只写冷却标记，不计入通知。整轮任务被系统停止或取消时不发送汇总，已完成结果保留在执行日志中。暂停、仓库占用而安全跳过、冷却或网络条件不满足而未开始执行的节点不计入通知。汇总通知使用固定标识 `background-backup.summary`，靠系统「同标识替换已投递通知」的语义让多轮结果不堆积；静默轮次不发送也不清除，上一条结果会一直留到下一条有内容的通知替换它。后台只检查已有通知授权，不弹权限请求；发送通知失败仅写入诊断日志，不改变备份结果。快捷指令沿用自身执行反馈，不发送这些自动备份通知。

## 2. 首页执行入口

iOS 27 的 `RunBackupIntent` 通过 `BackgroundBackupRunner.runOnDemand` 复用通用上传链路。请求可携带设备媒体类型或一整份 `albumSelection`。相册选择先校验完整权限与所有相册标识，再合并资源并去重，最后与时间范围取交集；不通过显式重试 asset ID 入口传递相册资源，以免绕过月份限制。任一相册失效时整次失败，照片、视频或相册范围成功均不会更新自动备份的全图库成功间隔标记。

`RunBackupIntent` 通过 `ShortcutsAccess` 检查快捷指令备份开关及 Pro 权益。免费用户可成功执行 5 次，失败或取消不扣次数；执行中临时占用一次额度，收尾成功才写入 `UserDefaults`。关闭开关后不再接受新的快捷指令备份；Pro 不消耗试用次数。计数只保存在 App 本机数据中，全新安装重新获得 5 次，不使用 Keychain 或服务端防重装机制。该限制不影响 `SetBackupNodeIntent`，后台自动备份仍单独要求 Pro。

快捷指令在 `perform()` 入口登记 `AppRuntimeFlags` 会话，直到退出才释放，以便首页自动连接等待整个准备与执行过程。`runOnDemand` 通过 `enterExecutionAfterConnecting` 获得执行权：已有连接时登记可取消的等待请求，连接释放后原子交接 claim；等待也计入 `isExecuting`，防止其它执行或连接插入。已有执行或等待请求仍返回任务冲突。

快捷指令入口即启动整项任务的估算进度：检查与等待 0–10%、连接 10–20%、准备仓库 20–30%、远端索引 30–40%、本地照片 40–45%、备份 45–95%、收尾 95–100%。阶段切换由实际执行事件驱动，阶段内结合扫描计数和资源处理进度；实际计数使用阶段内的前 90%，为等待提交与交接保留余量；每秒在当前阶段的前 99% 内缓慢补充估算推进并更新已用时间，不跨越阶段边界，也不回退。重试将新增工作映射到备份阶段的剩余区间。只有整个调用成功返回并完成清理才显示 100%；失败或取消停止更新，超时与取消策略不变。

调用链：

1. `HomeViewController.executeTapped()`
2. `HomeScreenStore.startExecution(backup:download:complement:)`
3. `HomeExecutionCoordinator.enter(...)`
4. `HomeExecutionCoordinator.startExecution()`

执行会话由 `HomeExecutionSession` 管理，按月保存 `MonthPlan`：

- `needsUpload`
- `needsDownload`
- `phase`
- `failedItemCount`
- `failureMessage`

`MonthPlan.Phase` 当前枚举：`pending / uploading / uploadPaused / localUploadDone / uploadDone / downloading / downloadPaused / completed / partiallyFailed / failed`。

进入执行时，`HomeExecutionCoordinator` 还会冻结一份本次执行配置快照：

1. `并发数`（节点覆盖优先，否则使用全局默认值）
2. `允许访问 iCloud 原件`

这份快照会贯穿 preflight / upload / resume，全程不再重新读取设置。

## 3. 执行前的本地索引预检查

图库读取统一使用 `PhotoLibraryService.makeAssetFetchOptions()`，包含全部连拍子帧。全图库、相册范围及计数、后台备份、索引重建、浏览器匹配和导入后的资源校验使用相同范围；媒体类型、日期与照片权限限制继续生效。每张子帧独立计算内容指纹和备份进度，连拍组标识不参与去重。已有索引可通过补齐索引或下载预检纳入原先漏读的子帧，无需数据库迁移。

相册可能只保存连拍代表帧的成员关系，因此按 `burstIdentifier` 展开全部子帧，再逐帧应用日期筛选并按本地 ID 去重。普通图库变更继续按增量更新；连拍成员关系变化时只增删对应组的索引集合，保留无关月份及大小缓存。相册计数使用原始成员数量，加上连拍组中未直接列入相册的子帧数量；连拍成员通过 `burstIdentifier != nil` 查询，避免枚举普通照片。`PhotoLibraryBurstIntegrationTests` 在一次性模拟器中生成三帧连拍，验证查询、相册计数、索引重建、导入校验和相册成员变化；需预先授权照片访问并在应用 Documents 目录创建 `RUN_BURST_INTEGRATION`，测试后移除整个测试模拟器。`PhotoLibraryAlbumIntegrationTests` 使用同一开关验证无关月份缓存、跨月子帧、多相册去重、真实还原与计数开销。

执行一开始，`HomeExecutionCoordinator.prepareLocalIndexIfNeeded()` 只做一步本地 hash 索引预检查：

`LocalHashIndexBuildService.buildIndex(for:assetIDs, workerCount: 2, allowNetworkAccess: false)`

目的：

1. 让本次涉及的本地 asset 尽量都具备资源级 hash
2. 让后续 reconcile、下载去重、同步判定有稳定基线

关键规则：

1. 第一轮始终离线执行，因此未命中缓存的 iCloud-only 资源会被标记为 `unavailable`。cache-hit 资产直接复用缓存指纹，不检查原件是否仍在本机。
2. 如果本次 **只上传**，即使有少量本地索引仍不完整，也允许继续执行。
3. 如果本次包含 **下载或同步**，且第一轮存在 `unavailableAssetIDs`：
   - 启用 `允许访问 iCloud 原件`：只对这些 `unavailableAssetIDs` 再跑一次 `buildIndex(... allowNetworkAccess: true)`，worker 固定为 `1`
   - 未启用：直接停止执行，并提示去设置启用该选项，或先在系统相册把原件下载到本机
4. 如果联网补索引后仍有 `failedAssetIDs / unavailableAssetIDs`，则继续停止执行。

预检查不参与上传并发决策。哪些资产需要联网导出由上传阶段在导出点自行识别（见第 6 节），预检查结果只服务于 hash 索引和下载完整性门禁。

`LocalIndexBuildCoordinator`（位于 `Watermelon/Services/HashIndex/`）是用户主动触发索引重建时使用的另一条入口（在更多页 / 索引页），与执行态预检查互不复用 worker。

浏览器下载入口使用 `LocalDownloadIndexPreflight`：先由 `LocalHashIndexBuildService.assetIDsRequiringBuild(from:)` 筛出没有指纹、或修改时间晚于缓存的资产，只对这些资产执行上述两轮预检查。`LocalIndexBuildCoordinator` 的增量模式使用同一筛选。

## 4. 上传主流程

上传实际通过 `BackupSessionAsyncBridge.runUpload(...)` 进入通用备份链路：

1. `BackupSessionController.startBackupWhenReady(...)`
2. `BackupSessionController.startBackup(...)`
3. `BackupRunDriver`
4. `BackupCoordinator.runBackup(request:eventStream:)`

### `BackupRunPreparationService.prepareRun`（`BackupRunPreparation.swift`）

准备阶段顺序：

1. 校验或申请相册权限
2. 创建并连接远端 client
3. 保证 `basePath` 存在
4. 泛型 `LiteRepoTransitionEngine` 先由 `RepoFormatRouter` 预判格式 → 通过注入的 coordinator 取得写权限 → 权限内重新判定（以第二次结果为准）→ 按需 commit version / V1→Lite 迁移 / 格式 2→3 指纹升级 / 直接沿用 → 运行 `OrphanCleanupLite`。远端走 `RemoteLiteRepoGateway` + `RemoteRepoWriteCoordinator`；主要面向直连外接磁盘的 External Storage 走 `LocalVolumeRepoGateway` + `LocalVolumeRepoWriteCoordinator`
5. `RemoteIndexSyncService.syncIndex(...)` 扫描远端 manifest，写入 `RemoteLibrarySnapshotCache`
6. 当 `digest.totalEntryCount` 不大于 `120_000` 时构建 `MonthSeedLookup`（仅在 manifest 缺失而需要 seed 时使用）
7. 读取待处理资产
   - `full`：全图库，按创建时间升序
   - `retry / scoped`：按指定 ID 获取，再排序
8. 按月份构建 `monthAssetIDsByMonth`
9. 从本地 hash 索引读取 `totalFileSizeBytes`，估算每个月体积
10. 按 “预计字节数 → 数量 → 月份键” 顺序构建 `MonthPlan / MonthWorkItem`
11. 决定 worker 数与连接池大小

如果 `RemoteIndexSyncService.syncIndex` 抛出非 “连接不可用” 类错误，会被降级成 warning 日志，让备份继续，但跳过 `MonthSeedLookup`。

### worker 数

默认规则：

1. 全局设置提供默认模式；节点的 `uploadWorkerCountMode` 非空时覆盖全局默认模式
2. 节点可显式选择按协议自动，或手动指定 `1 / 2 / 3 / 4 / 6 / 8 / 10 / 12 / 16 / 20 / 24`；全局默认仍只提供 `1...4`
3. 自动模式下 `SMB / WebDAV / S3 / SFTP / OneDrive / Dropbox / Google Drive / Browser Link = 2`
4. 自动模式下 `externalVolume = 3`
5. 上述规则只作用于本地趟；iCloud 趟固定 `1`（`BackupParallelExecutor.iCloudPassWorkerCount`），不受节点覆盖影响
6. 最终还会再按月份数裁剪
7. 后台自动备份走独立的时间受限执行策略，固定为 `1`
8. SFTP 的每个 worker 都会起一条独立的 SSH 连接 + SFTP subsystem。多 worker = 多 TCP/握手，受服务端 `MaxStartups` / `MaxSessions` 限制；遇到紧配置的 sshd 需要回落到 worker = 1
9. 高并发会同时增加连接、网络、CPU、磁盘与远端服务压力；设置过高可能触发限流或使吞吐下降，应逐级提高并以实际备份速度为准
10. 同一并发数同时用于上传 worker、备份前的 Lite manifest 下载连接池及格式 2→3 的月份指纹升级；实际 worker 按待处理月份数裁剪，V1 布局迁移仍固定串行

连接池大小 `connectionPoolSize` 由 `BackupMonthScheduler.resolveConnectionPoolSize(...)` 推导：Browser Link、外接存储及显式 worker 覆盖使用最终 worker 数；其他远端在自动模式下不超过 `2`，且所有情况至少为 `1`，不会额外预留 worker 之外的连接。Lite manifest 下载沿用同一推导结果。

## 5. 写锁与租约（单写者）

SMB / WebDAV / S3 / SFTP / OneDrive / Dropbox / Google Drive / BrowserLink 走 `RemoteLiteRepoGateway`，由 remote coordinator 校验 writer ID、取得 `.watermelon/locks/<writerID>.lock` 并允许回收远端锁残留。Google Drive 在客户端内部把该逻辑锁路径映射为固定 ID 的追加式 slot chain；上层仍复用同一 `WriteLockService`。主要面向直连外接磁盘的 `LocalVolumeClient` 走独立的 `LocalVolumeRepoGateway`，依赖 App 已有的 execution mutex 和 process-local session；它不要求 writer ID，不创建也不清理远端 lock。仓库状态转换只在泛型 `LiteRepoTransitionEngine` 实现一次；engine 直接返回 coordinator 的具体 session，直到共享执行层才擦除为 `AnyRepoWriteSession`。

`acquire` 流程：

1. LIST `locks/` 目录
2. 存在「新鲜 / 未来时间戳 / 确认期间被改动」的外部锁 → 直接 fail closed（前台 `.blocked`，后台 `.skipped`）
3. `clearForeignTakeoverCandidates`：对已过期 / 无效的外部锁，连读两次 body 二次确认未变后删除
4. 若自身遗留 stale 锁：二次确认后先删再写
5. 以 `.createIfAbsent` 条件写入自身锁；后端支持该条件时原子，OSS 开启或暂停版本控制时不保证同一 `writerID` 并发写会话
6. 再 LIST 确认，无外部锁后 `proveOwnLock` 校验 body 确属本会话

「无效锁」= mtime 为空且 body 无 `writtenAt`（无法解码 / 旧版 / 半写），视为可回收。前台 / 后台对「过期 / 无效外部锁」统一接管；仅对「新鲜 / 未来时间戳 / 确认期间变化」的锁 fail closed。

锁 body 写入显式区分 `RemoteUploadMode`：`acquire` 用 `.createIfAbsent`，`refresh` 用 `.replace`。遇同名冲突（EEXIST）时重读 body 证明所有权（幂等重试），证明不通过则 fail closed。

共享执行层仅在不可变资源的 `.createIfAbsent` 上传前后调用 `RepoWriteSession.assertOrdinaryWriteAllowed`；Google Drive、OneDrive 和 Dropbox 的后台任务可在有界租约置信窗口内省略重复远程证明，失效后回落完整 body 证明。manifest、version 和其他控制写仍调用 `assertWriteAllowed`，后台始终检查外部锁；删除等破坏性写入调用 `assertDestructiveWriteAllowed`，默认走只读 ownership proof，只有明确选择的前台后端可复用置信。`LocalVolumeWriteSession` 只验证 process-local session 仍活跃。租约/所有权丢失不可重试恢复，直接上抛。

迁移 / 重载会回传进度：`V1ToLiteMigration` 逐月通过 `onProgress` 上报拷贝（`copying`）与校验（`validating`），提交前上报一次 `finalizing`；`LiteRepoTransitionEngine` 在迁移返回后上报清理（`cleaning`）。准备链路把进度封成带 `kind` 的 `RemoteSyncProgress`（`scanningRemoteIndex` / `remoteIndex` / `repoUpgrade(RepoUpgradePhase)`）。

## 6. 并行执行面

`BackupParallelExecutor.execute(...)` 的核心步骤：

1. 创建 `StorageClientPool`（`Shared/Services/Backup/`）
2. 用初始已连接 client 预热连接池
3. 顺序跑两趟 `runPass(...)`，两趟共用同一个 aggregator 和连接池；租约释放与连接池关闭只在最后做一次
4. 每趟用一个新的 `MonthWorkQueue`（actor，定义在 `Watermelon/Services/Backup/BackupMonthScheduler.swift`）动态分发月份
5. 每个 worker：
   - 领取一个月份
   - `MonthManifestStore.loadOrCreate(...)` 装载或基于 seed 初始化月级 manifest，并统一发布加载中已提交的修正
   - 以 `500` 个 asset 为一批处理
   - 批量读取本地 hash cache
   - 逐 asset 调 `AssetProcessor.process(...)`
6. 月份检查点与结束时通过 `MonthManifestStore.flushToRemote(...)` 提交 manifest，读回确认后由 store 统一发布整月快照；不同月份的网络操作保持并行，提交不等待索引扫描
7. flush 成功后发出 `.monthChanged(.completed)`
8. 若提供了 `onMonthUploaded`，则在该月份 flush 完成后执行月级收尾

### 本地趟与 iCloud 趟

上传按「资产导出时是否需要联网」分两趟，而不是按月份切分（iCloud-only 资产通常分布在每个月份）：

1. **本地趟**：所有月份，worker 数按上面的规则推导。导出强制 `allowNetworkAccess: false`。碰到 `networkAccessRequired` 时：
   - 未启用 `允许访问 iCloud 原件` → 维持原有的 `icloud_photo_backup_disabled` 跳过（没有第二趟）
   - 已启用 → 记为 `AssetProcessor.iCloudDeferredReason`，交给第二趟
2. **iCloud 趟**：仅当本地趟产出了延后资产、且本地趟不是以 paused / stopped / fatal 收束时才跑。每个月份先用全局 deferred ID 集合收窄资产列表；空月份在装载 manifest 之前跳过，非空月份也只 fetch / 导出这批 deferred 资产。worker 固定 `1`，导出按 `iCloudPhotoBackupMode` 决定。第二趟不复用执行开始时冻结的 `MonthSeedLookup`，而是重新下载本地趟刚通过读回校验的 canonical manifest，避免旧 seed 覆盖第一趟的新行

计数保证每个资产只被记一次，`total` 不会变成 `2N`：

1. 本地趟对延后的资产既不 `aggregator.record(...)` 也不发 item event——发 item event 会把它标记成 resume-complete，若 run 在 iCloud 趟处理到它之前因 pause / stop 结束，恢复时它会被排除在新 scope 之外
2. iCloud 趟通过 `assetIDsForPass(monthAssetIDs:includedAssetIDs:)` 在调度入口只保留本地趟延后的资产；缺失、空资源、处理错误与整月短路因此都只可能作用于这批资产
3. deferred 资产在本地趟分配的 dispatch slot 会按 asset ID 暂存并由 iCloud 趟复用，因此 `assetPosition` 不会因双趟处理超过 `totalAssets`

月份完成态：本地趟结束某月时若该月有延后资产，只有该月 manifest flush 与读回校验完成后才把这些 ID 提交给 iCloud 趟，并发 `.monthChanged(.localUploadCompleted)`（月份进入 `localUploadDone`）同时 **跳过 `onMonthUploaded`**——complement 月的内联下载必须等它的 iCloud 部分也传完。iCloud worker 领取该月后发送独立的 `.iCloudUploadStarted`，使月份重新进入 `uploading`；独立事件避免同一次 run 内累计式 `startedMonths` 吞掉第二次开始。若读回失败，该月本地写入与 deferred 资产一起记失败、解除 resume-complete，且 deferred ID 不进入第二趟；没有延后资产时维持原有的 `.completed` + finalizer 行为。

## 7. 单 asset 处理

`AssetProcessor`（核心类在 `AssetProcessor.swift`，命名细节在 `+Naming`，上传策略在 `+Upload`）的关键规则：

1. 先基于 `LocalHashIndexBuildService` / `ContentHashIndexRepository` 的结果尝试本地 cache 快速命中（`processWithLocalCache`）。`assetFingerprint` 命中目标月份完整资产后，仍比较资产拍摄日期和 `adjustmentData` 的 `role/slot/原始哈希`；整月跳过使用相同规则。日期不同只更新资产记录。描述不同则复用远端已有哈希，仅导出上传缺少的描述文件，全部成功后事务替换描述关联、更新数量和大小，记为 `asset_resources_updated` 成功并参与月份 flush 和检查点；未提交状态不会进入共享远端快照。媒体关联与资产指纹保持不变，原描述文件和资源行保留；本地没有描述时保留远端描述，不自动删除。缓存与导出哈希不符会清除该资产缓存并退回完整校验；上传期间 Photos 修改了资产则中止关联更新。
2. 未命中时，按 `BackupAssetResourcePlanner`（`Shared/Services/Backup/`）选择资源并分配 `role/slot`
3. 将资源导出到临时文件并计算 `SHA-256`
4. 生成 `assetFingerprint`（`role|slot|hashHex` token 排序、`\n` 连接、再 SHA-256）
5. 对每个资源执行上传或跳过：
   - 导出遇到 `networkAccessRequired`：未启用 `允许访问 iCloud 原件` 时整条 asset 记为 `skipped`；启用时在本地趟记为延后，交给 iCloud 趟
   - manifest 中已有同 hash：直接跳过
   - 同名冲突：
     - 小于 `5 MiB`（`smallFileThresholdBytes = 5 * 1024 * 1024`）：优先下载远端文件比 hash
     - 其他情况：走尺寸/重命名策略
   - 上传重试：默认上限 `3` 次；当 `client.shouldLimitUploadRetries(for:)` 命中（如 WebDAV 永久错误）会被压到 `2`
6. 所有资源成功后才写：
   - 月 manifest 的 `assets / asset_resources / resources`
   - 本地 `local_assets / local_asset_resources`
   - 月份工作状态；共享远端快照只在 manifest 提交确认后更新

## 8. 同步月份的内联下载

这是当前实现最容易被旧文档误导的地方。

同步月份不是统一等到上传阶段结束后再下载，而是：

1. `HomeExecutionCoordinator.makeUploadMonthFinalizer()` 把回调传给 `BackupCoordinator`
2. 某个 sync 月份 flush 完成后，worker 会调用 `onMonthUploaded(month)`
3. 回调内部执行：
   - 标记该月上传已完成（`uploadDone`）
   - 进入 `DownloadMonthGate` 的 FIFO 队列，一次只允许一个月份进入下载流程；入队顺序由上传完成顺序决定
   - 获得许可后执行 `syncRemoteDataAndWait()`，让 Home 的索引追上已确认的共享快照
   - 刷新该月相关本地索引
   - 校验远端月份 manifest
   - 取出该月 `remoteOnlyItems`
   - 交给 `DownloadWorkflowHelper.downloadItems(...)`
4. 下载成功后再把该月标记为 `completed`

效果：

1. sync 月份能更早完成闭环
2. 恢复执行时，已经做完上传但下载被暂停的 sync 月份可以继续补完

## 9. 剩余下载阶段

上传阶段结束后，`HomeExecutionCoordinator.runDownloadPhase()` 只处理仍未终态的下载月份：

1. 先让 Home 的索引追上已确认的共享快照
2. 如该月存在本地 asset，则刷新本地索引
3. 校验远端月份 manifest，再读取 `remoteOnlyItems(month)`
4. `DownloadWorkflowHelper.downloadItems(...)`
5. 成功还原的资产经校验写入本地索引，Home 通过数据库事务通知更新月份统计

纯下载和同步补下载统一使用月内预取流水线：

1. `DownloadWorkflowHelper` 启用 2 个下载 worker；每个 worker 复用独立客户端，Browser Link 复用其共享客户端及内部下载限制。下载连接独立于上传连接池。
2. `OrderedRestorePipeline` 的下载生产端独立于导入消费端；普通资产下载及校验完成就释放 worker，在字节预算内继续预取，不设固定项数上限；数量和字节总量增量维护，最大资产大小使用索引堆，准入快照不扫描整个队列；上一张的读回校验和索引写入可与下一张 Photos 导入重叠。导入和校验各自保持串行，最多 2 张进入导入但尚未完成收尾；结果与完成回调保持输入顺序。
3. 每个资产先下载并校验全部资源；任务允许乱序完成，结果和单项错误按输入顺序交付。已有失败结果时停止继续预取。
4. 普通资产预取预算为下载阶段首次采样可用空间的 10%，同一下载上下文跨月份沿用，开始新的下载阶段或继续执行时重新采样；浏览器每次恢复调用单独采样。无法获取容量时回退到 256 MiB。该预算同时作为超大资产判定阈值，运行中不因 2 s 容量刷新而改变。普通资产完整预留字节额度，读回校验结束前继续保留，首页不设未导入资产项数上限。超出阈值的资产不计入普通资产字节额度，但从开始下载到导入完成、临时文件删除前一直占用一个 worker，其他空闲 worker 可继续下载；实际大小超出阈值时同样保留 worker。所有资产（含超大资产）仍计入可用磁盘空间检查，额外预留两份最大资产预计空间及 64 MiB。下载启动前按新资产三份预计大小扣减容量缓存预算，实际更大时补扣，完成后不返还缓存额度；缓存最多保留 2 s，容量无法准入时立即重新查询。大小未知或需要远端大小回退的资产仍单独处理，回退路径在探测后和实际下载后强制复查。清单大小只是估计，这些准入预算不是下载过程中的硬字节上限。
5. `RestoreStagingStore` 使用 `tmp/Restore/<运行 UUID>/<资产序号>/`。Photos 导入返回后删除该项暂存文件；失败或取消时等待下载退出以及所有已导入项的校验、索引和完成回调，再清理运行目录并断开连接。启动时回收前次运行目录。
6. 直接调用 `RestoreService` 默认保持单下载 worker、1 个未导入普通资产，浏览器下载入口保持此默认；各入口均可重叠导入与上一项校验。首页纯下载和同步补下载显式启用 2 个下载 worker，并按 200 ms 合并本地索引刷新。

清单大小不能直接作为空间不足的硬失败依据：队列为空且估计无法通过容量检查时，使用独立、可取消且限时的连接查询远端实际大小，再判断容量。查询失败或大小未知时仅下载当前资产，按实际落盘大小检查剩余导入空间（两份实际资产及 64 MiB）；这条回退路径不预取其他资产。Browser Link 使用共享连接，直接采用单项回退。SHA 校验仍是有哈希资源的完整性依据，避免旧清单大小错误阻断原本可恢复的文件。

月份按既有调度依次进入下载，月内保留输入顺序；不要求同步月份全局按拍摄时间排序。月份只有在导入和索引收尾完成后才进入完成态。

## 10. 进度与 UI 映射

### 上传阶段

1. `BackupSessionAsyncBridge` 把 started/completed months 和 `processedCountByMonth` 回传给 `HomeExecutionSession`
2. `HomeRefreshScheduler` 按 1 秒窗口合并普通存储的远端提交和上传预览变更。可写 manifest 的预览摘要用于右栏数量和体积，已确认 manifest 进入共享快照。设备节点按图库变化发出目录失效通知，客户端按 1 秒窗口合并自动拉取。
3. 首页月份箭头从已确认月份行读取资产数和 `backedUpCount` 计算基线，再结合本次任务的已处理数量。普通上传进行中取基线和本次处理比例中的较大值，设备上传可用本次传输进度。
4. 底部操作栏使用本次任务的阶段和状态文字，速度和预计时间由执行详情读取传输统计。

### 下载阶段

1. 纯下载和 sync 月份的下载箭头使用已确认月份行的 `backedUpCount` 作为基线，并读取执行会话已记录的本次进度。
2. 恢复服务逐项持久化已校验的本地索引，执行会话记录已恢复资源。Home 按 200 ms 窗口合并索引事务通知，追赶已提交的变化。

各消费点的读取约定见 [Home 与媒体浏览器的数据源](01-Architecture.md#home-与媒体浏览器的数据源)。

### 还原资源与身份

- `RestoreItemDescriptor` 携带 manifest 资产的拍摄日期；资源日期只用于缺少资产日期的兼容回退。
- 导入组合先通过 `PHAssetCreationRequest.supportsAssetResourceTypes` 验证。缺少原始视频时优先恢复存活的视频；缺少编辑配置导致组合不受支持时恢复可用主资源，避免只保留封面或提交无效组合。
- Photos 导入成功后，`RestoreService` 在完成回调前读取实际资源并持久化哈希。该收尾不受调用者取消影响；校验失败则不写入未经验证的源哈希，后续本地索引预检可从 Photos 实际资源重新计算。
- 首页计数、浏览器匹配和下载去重统一使用排除 AAE 的内容指纹，不依赖还原来源或 `localIdentifier` 稳定。上传仍要求当前目标月份存在完整的对应资产；另一个仓库拥有它不会让空仓库跳过上传。媒体资源缺失或改变、不可访问或已删除的本地资产不满足完整匹配。仅 AAE 改变不影响资产匹配，但下次备份会更新远端描述；包括仅时间戳变化，以本次备份的本地描述为准。
- 文件下载保留完整字节 SHA-256 校验。manifest 链接使用非 AAE 资源的原始哈希验证资产键；AAE 仍记录原始哈希并完整备份、下载、校验和还原。旧远端连接时通过现有升级机制直接读取数据库中的资源哈希重算资产键，不下载 AAE 或重传媒体。

## 11. 暂停 / 恢复 / 停止

### 暂停

1. 上传阶段：
   - `BackupSessionController` 把 pause 写入 `ExecutionTerminationControl`
   - preparation 在下一个安全点退出；worker 不再领取新 asset，但会完成已经开始的 asset、flush manifest，再退出
   - sync 月份的 inline download 完成当前队首 remote asset，取消后续预取；排队等待下载的月份退出队列。整轮上传失败时，这些尚未补下载的月份一并标记失败，已完成月份保持完成态
   - 已完成上传但未完成下载的 sync 月份会在 paused 终态恢复 continuation 之前重新标记待恢复 asset IDs
2. 下载阶段：
   - Home 的下载阶段拥有独立的 `ExecutionTerminationControl`
   - 不取消整个下载 task；`RestoreService` 完成当前队首 remote asset（含其全部 resource、导入和 hash-index 写回），并等待此前已导入项收尾。取消后续预取并等待其退出，再清理临时文件；恢复时重新下载未提交项
   - 预取取消会中止对应 worker 的独占客户端，重连后也跟踪新客户端，避免 SMB / SFTP 的底层请求阻塞收尾；SMB 进度回调读取线程安全取消标记。Browser Link 共享客户端只取消单次传输
   - 如果当前 asset 已因网络错误失去前进进度，drain 会停止后续 backoff / reconnect，而不是为一个已失败的 attempt 再等待完整恢复窗口
   - Home 会结束正在等待的 remote-index sync generation；后续安全点仍以 termination control 决定 paused / stopped，不把 sync waiter cancellation 当成硬取消
   - verification-plan 的连接、maintenance lease 获取和逐月 verify 也读取同一个 control，在各自安全点释放连接/lease 后退出
   - 月份标记为 `downloadPaused`；若 pause 到达时当前 asset 恰好是最后一条且没有剩余月份，整个执行直接收敛为 completed

### 恢复

1. `HomeExecutionSession.resume()` 恢复到对应阶段
2. 已完成的月份不会重新执行
3. 已上传未下载完成的 sync 月份会继续下载收尾
4. resume 会沿用该 run 启动时冻结的 `并发数 / 允许访问 iCloud 原件` 配置
5. 本地趟以 paused / stopped / fatal 收束时不进入 iCloud 趟；resume 会清空上一次 run 的 `localUploadDone / iCloudUploadStarted` 瞬态 reporting，再按两趟顺序重走，已完成的资产靠 manifest 与本地 hash 缓存快速跳过

### 停止

1. 上传阶段：发送 stop intent，按与 pause 相同的 asset 边界 drain，等待运行中的备份链路自行收束后退出执行态
2. 下载阶段：发送 stop intent，完成当前 remote asset 后退出执行态
3. 尚未进入 asset 处理时，Stop 会取消 local-index / verification preflight task；任务句柄保留到 preflight、lease 释放和断连全部返回后，才释放 execution mutex
4. Pause 尚在 drain 时点击 Stop，会升级同一 control；若正在处理 asset 就继续 drain，若仍在 preflight 则转为取消 preflight
5. 当前 asset 的网络 attempt 已失败时，Stop 与 Pause 都不会继续进入 backoff / reconnect；manifest flush 仍不读取 drain，保证已完成资产的 durable 提交
6. App 生命周期退出、连接明确失效等非用户 Pause/Stop 的终止路径会沿 Bridge → Controller hard-cancel；Controller 会先使旧 generation 的 start waiter 失效，并在 settlement 期间拒绝新命令，再同时收割带 identity 的待启动/恢复命令与 `BackupRunDriver` 的 detached task；Home 同时等待自己的 workflow task，全部实际返回后才释放 App execution mutex
7. Stop 会同时封住上传后的下载阶段；`HomeExecutionTerminationBridge` 用同一份单调 intent 处理控制升级和上传结果，即使请求落在 BSC 已完成、Home 尚未消费终态的交接窗口，也不会再启动新的 remote asset
8. Restore 的 client disconnect 属于 workflow 的结构化清理；成功、失败和 hard cancel 都要等断开完成后，外层 settlement 才能释放 execution mutex

## 12. manifest flush 语义

1. `MonthManifestStore` 本地 sqlite 改动先落本地临时文件
2. 月份结束时 `flushToRemote(...)`
3. 如果远端存储已不可用：
   - 记录日志
   - 跳过 flush
   - 将错误向上抛出
4. `loadSeeded(...)` 会额外列出真实远端目录，避免“文件已存在但 manifest 未记账”造成的重名冲突

`MonthManifestStore` 实现拆为三段（均位于 `Shared/Services/Backup/`）：核心入口在 `MonthManifestStore.swift`，初始化 / seed 流程在 `+Loading.swift`，schema / 迁移在 `+Schema.swift`（`month_manifest_v1_initial`）。

格式升级使用 `OrphanCleanupLite.Mode.upgrade`：历史月份可能没有可重传的本地原件，因此包括 OneDrive 在内都先校验和恢复月份清单。正式清单缺失且所有 scratch 都已下载并被证明无效（例如中断上传留下的半截文件）时，与前台清理一样删除这些 scratch，该月不再参与升级，媒体文件不受影响。读取结果不确定、存在有效副本但恢复失败或多份有效副本无法确定先后时保留 scratch，由升级的月份完整性检查阻止提交完成版本。OneDrive 日常备份仍使用原有轻量清理策略，不增加逐份下载 scratch 的开销。

恢复 scratch 时，若后端没有服务端复制（SMB、SFTP 的 `copiesServerSide()` 为 false），或服务端复制因不支持而失败（`isCopyUnsupported`，目前仅 WebDAV `COPY` 返回 405 / 501），改为与非独立 MOVE 后端相同的直接上传：上传的就是校验阶段读到并验证过的字节，不再重新下载。直接上传沿用调用方紧挨着做的写权限证明，`COPY` 被拒后回退上传时再证明一次。

同一月份的多个有效恢复候选若 SHA-256 相同，可直接选一份恢复，不依赖修改时间；不同内容仍按原有临时文件与时间规则选择。任一候选读取结果不确定时保留全部文件，避免采用可能较旧的索引；下载字节数与列表大小不一致的候选在所有清理模式下都只算读取不确定，不作为无效文件删除。恢复并回读成功后，MOVE 独立后端上与所选副本内容相同的其他副本一并删除，非独立后端仍保留。

首页连接通过 task-local 的 `RepoFailureDiagnostics` 收集格式探测、恢复与升级失败，最多保留最近 32 条阶段、完整路径、错误说明及底层错误码；完全相同的记录只保留一条，已被忽略的月份列表故障不记录。核心流程继续抛出原错误，避免影响取消与写权限分类；仅在交给连接失败界面时附上诊断快照。

## 13. 远端维护（用户主动触发）

`RemoteMaintenanceController`（`Watermelon/Services/Backup/`）统一驱动远端验证与残留文件维护：

1. 通过 `BackupCoordinator.verifyAllMonths(...)` 检查所有月份的 manifest 与实际远端文件一致性
2. 残留文件下载计算 SHA-256 时同时读取媒体类型、创建时间及 Live Photo content identifier；只有完整本地 hash 索引和全部远端 manifest 都无相同内容的照片或视频可进入候选
3. Live Photo 仅按相同的非空 content identifier 配对，且必须恰好一张图片和一个视频；缺少 identifier 的媒体按普通照片或视频处理
4. 创建时间优先使用媒体内嵌时间，其次使用远端修改时间；Live Photo 两个资源统一使用静态图时间
5. “加入备份”在新的 Lite 写会话内读取当前 manifest，并重新扫描当前残留文件的 SHA 唯一性；同一 asset 的 resources / asset / links 在 SQLite 单事务写入并按月 flush
6. 暴露 `isVerifying / isBusy / progress / errors` 给 More 页、节点详情与诊断页；维护期间阻塞 Home 选择与执行

它不参与执行链路，但与执行链路互斥。

## 14. 关键常量

1. 本地索引离线预检查 worker：`2`
2. iCloud recovery 预检查 worker：`1`
3. 上传 iCloud 趟 worker：`1`（`BackupParallelExecutor.iCloudPassWorkerCount`）
4. Home 侧远端展示变更合并窗口为 `1s`
5. month seed 内存阈值：`120_000` 条目
6. 并行执行的 PHAsset 批大小：`500`
7. 小文件碰撞校验阈值：`5 * 1024 * 1024`（`smallFileThresholdBytes`）
8. 上传最大重试次数：`3`（`client.shouldLimitUploadRetries(for:)` 命中时降为 `2`）
9. 写锁过期 `expiry`：`5 * 60`（`WriteLockService`）
10. 写锁刷新周期 `refreshInterval`：`2 * 60`
11. 租约置信窗口 `confidenceMaxAge`：`2.5 * 60`
12. 时钟偏移容忍 `clockSkewTolerance`：`60`
13. 锁清理 stale 阈值：`expiry + clockSkewTolerance`（`OrphanCleanupLite`，与写锁接管口径一致）
