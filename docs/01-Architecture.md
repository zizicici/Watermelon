# 架构与关键组件（当前）

## 0. 顶层目录结构

仓库现已拆成多个 target / 共享源码：

1. `Watermelon/`：iOS app target 源码（Home、`BackupCoordinator` 黏合层、PiP、Auth/More/Onboarding 等 iOS 专属代码）
2. `Shared/`：iOS + macOS 共享源码（数据库、Keychain、存储客户端、`MonthManifestStore`、`RemoteIndexSyncService`、`RemoteLibrarySnapshotCache`、`StorageClientPool`、执行日志、`Domain/` 模型、跨端扩展）
3. `WatermelonMac/`：macOS app target，目前以遗留数据迁移工具与 profile 管理 UI 为主，**不**驱动 iOS 备份链路
4. `WatermelonTests/`：XCTest 目标，覆盖 Home 纯逻辑单元

下文除非显式标注路径，默认描述 iOS app 的运行时分层。

## 1. App 入口

1. `SceneDelegate` 创建 `AppCoordinator`
2. `AppCoordinator.start()` 直接把 `HomeViewController` 设为 `window.rootViewController`
3. 当前不是 TabBar，也不是全局 `UINavigationController` 根结构
4. 首次启动通过 `CompletionGate.hasCompleted` 判断后，会以 `.pageSheet` 形式 present `OnboardingViewController`（自包一层 `UINavigationController`）

说明：

1. 首页上的更多页会按当前上下文 `push`，若没有导航栈则自己包一层 `UINavigationController` 再 present。

## 2. DependencyContainer

`DependencyContainer` 当前提供：

1. `databaseManager` (`DatabaseManager`)
2. `keychainService` (`KeychainService`)
3. `appSession` (`AppSession`)
4. `storageClientFactory` (`StorageClientFactory`)
5. `oneDriveCredentialLifecycleService` (`OneDriveCredentialLifecycleService`)
6. `oneDriveProfileSetupCoordinator` (`OneDriveProfileSetupCoordinator`)
7. `dropboxProfileSetupCoordinator` (`DropboxProfileSetupCoordinator`)
8. `googleDriveProfileSetupCoordinator` (`GoogleDriveProfileSetupCoordinator`)
9. `storageProfileConnectionService` (`StorageProfileConnectionService`)
10. `photoLibraryService` (`PhotoLibraryService`)
11. `hashIndexRepository` (`ContentHashIndexRepository`)
12. `localHashIndexBuildService` (`LocalHashIndexBuildService`)
13. `localIndexBuildCoordinator` (`LocalIndexBuildCoordinator`)
14. `backupCoordinator` (`BackupCoordinator`)
15. `restoreService` (`RestoreService`)
16. `appRuntimeFlags` (`AppRuntimeFlags`)
17. `remoteMaintenanceController` (`RemoteMaintenanceController`)
18. `profileReachabilityService` (`ProfileReachabilityService`)

说明：

1. `AppSession` 保存当前激活 profile 和会话内凭据。SMB / WebDAV / S3 需要密码（S3 把 secret access key 落 Keychain）；SFTP 把 `SFTPCredentialBlob` 的 JSON 落 Keychain；OneDrive 把账号身份 JSON 落 Keychain，token 只由 MSAL cache 管理；Dropbox 与 Google Drive 把账号身份 + refresh token JSON 落 Keychain，短期 access token 只在内存缓存。SFTP / OneDrive / Dropbox / Google Drive 的 `supportsPasswordPrompt = false`，凭据缺失只能进编辑页重新认证；外接存储不需要。
2. `LocalHashIndexBuildService` 直接被 `HomeExecutionCoordinator` 用作执行前预检查工具。
3. `LocalIndexBuildCoordinator` 封装更多页 / 索引 UI 触发的非执行态索引构建，并叠加权限检查与进度通知。
4. `DatabaseManager` 按规范化的数据库文件 URL 共享进程内存储，统一拥有 `DatabaseQueue` 与 `localIndexChanges`；前台、后台和快捷指令均使用同一写队列与指纹版本。存储注册表弱持有实例，迁移和观察器安装仅在首次打开时执行。GRDB 观察器只跟踪非空指纹记录的身份；删除或清空指纹仍发布，纯尺寸 INSERT/UPDATE 不发布，事务及保存点回滚不发布。Home 和 Browser 订阅同一源并按版本追赶；有限历史过期时完整重建。
5. `RemoteMaintenanceController` 负责用户主动触发的远端月份校验任务；它在校验期间会把 Home 的 `isSelectable` 拉为 `false`。
6. `ProfileReachabilityService` 在后台周期性探测已保存 profile（SMB / SFTP 走 TCP、WebDAV / S3 / OneDrive / Dropbox / Google Drive 走 HTTP、外接存储走 security-scoped bookmark resolve），结果以 `unknown / reachable / unreachable` 形式暴露给 Home，供右侧菜单标记 “离线”。`DependencyContainer` 在初始化时立刻 `start()` 它，并保留 NWPathMonitor 与前台进入通知触发的 force-sweep 能力。
7. `DependencyContainer.makeForBackgroundTask()` 构造独立依赖，但同文件的数据库存储仍共享。同目标的远端快照实例同步接收已提交的月份结果、删除与失效，普通加载结果只更新当前实例。`RemoteLibrarySnapshotCache.changes` 经 service/coordinator 传给各自的 Home 和 Browser，UI 通过异步合并订阅刷新；后台标记负责触发前台补扫。自动补扫在 App 失活或业务执行开始时取消，待恢复前台且业务结束后继续。

## 3. Home 模块

### `HomeViewController`

职责：

1. 构建 UI：左右两栏 header（背景 + MarqueeLabel + toggle 按钮 + 菜单 overlay）、月份列表（`UICollectionViewCompositionalLayout`）、底部 `SelectionActionPanel`、左右两侧 overlay、右下角更多按钮 (FAB)
2. 配置 diffable data source 和按年 section 的 supplementary views
3. 只做渲染与交互分发，不直接承载首页业务状态
4. 监听 `HomeScreenStore.onChange`，按 `HomeChangeKind` 七种 case 分别走 `renderDataChange / renderFileSizeChange / renderSelectionChange / renderExecutionChange / renderConnectionChange / updateRemoteOverlay / renderStructuralChange`；其中 `.data / .fileSizes / .execution` 都携带 `Set<LibraryMonthKey>`，保证首页在小变动时只重配特定月份
5. 作为首页形态容器：备份 UI 始终保留，首次进入 Drop Mode 时创建常驻的 Drop 内容控制器；两种形态由 Home 直接切换，不创建或 push Drop 导航栈，切回备份也不会清空图片选择、文件暂存与传输 Panel 状态

### `HomeScreenStore`

职责：

1. 聚合 Home 子组件：`HomeIncrementalDataManager`、`HomeConnectionController`、`HomeExecutionCoordinator`、`PiPExecutionBridge`、`HomeScopeController`、`HomeScopeNormalizer`、`HomeSectionBuilder`、`HomePhotoAccessGate`，以及 lazy 构造的 `HomeRefreshScheduler`、`HomeSelectionController`、`HomeAutoConnectCoordinator`
2. 维护首页渲染所需状态：`sections`、`rowLookup`、`selection`、`localPhotoAccessState`、`localLibraryScope`、`isReloadingScope`
3. 对外暴露 `connectionState` 与 `executionState`，以及综合判断 `isSelectable`（要求已连接、已授权相册、不在执行态、不在 scope 重载、不在远端 maintenance）
4. 把内部状态变化统一映射为 `HomeChangeKind`
5. 串行合并 `reloadLocal / reconcileLocal / syncRemote / notifyConnection / notifyStructural` 等刷新任务（由 `HomeRefreshScheduler` 执行）；App 非 active 时保留待处理工作，回到前台时统一追赶再投影，执行所需的显式读取屏障仍然有效。页面被覆盖或导航到其他页面不暂停数据更新。
6. 订阅数据库索引变更并合并为 Home 串行队列上的增量核对；Browser 复用 Home 缓存、下载筛选远端资源前主动追赶提交版本。Photos 决定成员、数据库决定指纹，成员变化同时触发体积重算。变更历史压缩后的完整重建与普通加载共用同一结果和消费路径，保留指纹校验、时区、权限观察与全量尺寸扫描。远端变更由 `RemoteLibrarySnapshotCache` 在释放锁后统一发布。
7. 在 `load / reloadProfiles / connect / disconnect` 等 profile 集合或 active profile 变化处把最新数据推给 `ProfileReachabilityService`；其 `onChange` 回调会被合并成一次 `.notifyConnection` 刷新，让目标菜单重新渲染 `离线` 标记

### `HomeAutoConnectCoordinator`

保存首页初始化后的自动连接请求，区分等待初始化、待处理、尝试中与已完成。监听 App 激活、快捷指令会话结束、执行与连接释放、维护和配置修改结束，条件满足时继续同一请求；同步连接通知不会造成重入，已经开始或被用户操作替代的自动连接不再重试。

### `HomeConnectionController`

职责：

1. 加载已保存远端 profile
2. 从 `sync_state.active_server_profile_id` 和 Keychain 自动恢复连接
3. 处理密码输入、切换 profile、断开连接
4. 调用 `BackupCoordinator.reloadRemoteIndex(...)` 重建共享远端快照
5. 连接失败时，如旧连接仍然有效，则尝试恢复旧连接对应的远端索引
6. `reloadRemoteIndex` 在 task-local 的 `RepoFailureDiagnostics`（`Shared/Services/Repo/`）作用域内执行；失败时把错误与诊断快照包成 `StorageConnectionFailure`，由 `ConnectionFailurePresentation` / `ConnectionFailureDetailsViewController`（`Watermelon/UI/Common/`）生成弹窗说明和可复制的错误详情
7. App 在前台且执行、维护已结束时，核对当前节点的后台备份标记及远端待核对状态；成功刷新后若期间又有变化则继续追赶，失败等待下次激活或变更。已加载的页面在 App 前台期间持续消费数据，不依赖页面是否显示。

等待凭证以内部连接意图保存目标与一次性标识，取消、切换或断开使旧回调失效；提交时复核目标仍有效并重新获取连接门禁。此时保留真实连接及浏览会话，意图变化只刷新交互状态。Peer 接入、替换与最终接管共用门禁，避让等待凭证及 BrowserLink 扫码、握手。

### `HomeIncrementalDataManager`

数据管线门面，把重活分给两位协作者：

1. `HomeDataProcessingWorker`：在串行处理队列上跑索引变更与远端快照同步，持有 `HomeLocalIndexEngine` 与 `HomeRemoteIndexEngine`
2. `HomeFileSizeScanCoordinator`：完整扫描和增量扫描共用一个任务与待处理月份集合；计算和数据库写回离开主线程，写回串行等待；App 进入后台时按月暂停，回到前台后继续

对外提供：

1. `monthRow / allMonthRows / localAssetIDs / remoteOnlyItems / matchedCount`
2. `remoteOnlyItems(for:query:)` 在同一次处理队列调用内读取指定存储目标的月份快照，构建 `RemoteAlbumItem` 并捕获本地 fingerprint 集合。队列外做差集过滤和创建时间排序。
3. 注册为 `PHPhotoLibraryChangeObserver`；App 进入后台时只记录 Photos 失效，回到前台或操作读取时通过同一重建入口追赶。过期 Home seed 不提供给 Browser，由 Browser 自行读取当前资料库。
4. `RemoteLibrarySnapshotState` 增量写入 `HomeRemoteIndexEngine`；`HomeRefreshScheduler` 单独管理完整重建、增量刷新及执行/维护期间的延后请求。

### `HomeLocalIndexEngine` / `HomeRemoteIndexEngine`

旧 `HomeLibraryEngines.swift` 已拆为两个独立文件，由 `HomeDataProcessingWorker` 持有。reconcile 仍然是 **按月聚合 + 按需构建** 的派生数据：

1. `HomeLocalIndexEngine`
   - 不持有 `PHAsset` 或每 asset 的 `LocalState`，只保存：月份分组、`assetID → month / mediaKind` 查表、`assetID → fingerprint` 镜像（与 `local_assets.assetFingerprint` 同步）、每月 `MonthAggregate`（assetCount / photoCount / videoCount / backedUpCount）、每月体积缓存
   - `backedUpCount` 在 `recomputeAggregates` 中按月与 `HomeRemoteIndexEngine` 月级 fingerprint 集对比得出（用 fingerprint 去重，以防多本地指向同一远端）
2. `HomeRemoteIndexEngine`
   - 消费 `RemoteLibrarySnapshotState`，只保留每月的 fingerprint 集合、`HomeMonthSummary`、当前 `snapshotRevision`
   - 普通存储按需从 `BackupCoordinator.remoteMonthSnapshot(for:)` 读取原始月 delta 及其状态。设备节点的下载计划读取 `PeerLibraryCatalog` 的目录和 handle。

月级 `matchedCount` 直接等同于 `HomeLocalIndexEngine` 的 `backedUpCount`；`remoteOnlyItems(for:)` 是一次 `async` 调用，纯 fingerprint-set 差集派生。

`HomeAlbumMatching.swift` 现已收窄为远端资源构造工具（`buildRemoteItems` + 代表资源选择），不再承担本地/远端合并；旧的 `mergeItems / LocalAlbumItem / HomeAlbumItem / ItemSourceTag` 均已移除。

### Home 与媒体浏览器的数据源

Photos 决定设备图库里当前可见的资产、相册成员和资产修改时间。`ContentHashIndexRepository` 提供已提交的指纹和资源哈希，使用前按 Photos 修改时间校验。文件大小读取对应资产版本的尺寸缓存，缺失时保留未知值。Home 月份聚合和 Browser 的 Home seed 都从这些数据派生，复用 seed 要校验图库范围、权限、分月时区和索引版本。

普通存储的远端资产以已确认的月份 manifest 为准。`RemoteIndexSyncService` 的扫描结果和 `MonthManifestStore` 确认的月份变更进入 `RemoteLibrarySnapshotCache`，后者提供按目标隔离、带 revision 的读取视图。上传 worker 的 `BackupUploadMonthSummary` 来自本次运行的可写 manifest，提供提交前即可显示的照片数、视频数和大小。

iPhone / iPad 节点的远端资产以接收端 Photos 为准。`PeerLibraryLocalService` 根据 Photos 和当前索引提供目录，`PeerLibraryCatalog` 保存带 revision 的接收端目录。目录失效时可以保留最后一份完整目录供展示。目录的 handle 用于定位资产，已校验的 fingerprint 用于匹配。目录里尚未索引的资产也计入远端照片和视频数。供 Home 和 presence 使用的 manifest 形状只是目录投影，设备原片、下载和删除走 peer handle。

| 消费位置 | 应读的数据 |
| --- | --- |
| 首页左栏月份与汇总 | `HomeLocalIndexEngine` 派生的月份成员、媒体分类和已知大小。 |
| 首页右栏月份与汇总 | `HomeRemoteIndexEngine` 的远端月份聚合。普通存储上传时，当前运行的 `BackupUploadMonthSummary` 可以覆盖显示数字和大小，月份上传结束、失败或退出上传阶段后回到远端聚合。设备节点直接展示接收端目录刷新后的数字。 |
| 月份选择、同步箭头基线 | 使用处理队列同一轮派生的已确认月份行。选择还要检查远端是否就绪。箭头将同一行的本地数、远端数和 `backedUpCount` 配对使用。 |
| 执行阶段、任务进度和底部状态 | `HomeExecutionSession` 决定任务计划与阶段。箭头可结合本次处理数，设备上传箭头可用会话按传输快照记录的本月发送比例。底部操作栏从 `HomeExecutionState` 读状态文字和控制状态，明细的速度与预计时间从传输统计读取。 |
| 下载候选、实际资源 | 普通存储用执行目标的月份 manifest 数据和当前本地指纹计算差集，并保留下载前的月份校验与资源哈希校验。设备节点用当前目录的 handle 与本地指纹计算计划，读原片和导出走 peer RPC。 |
| 浏览器网格、详情与徽标 | 网格和详情共享 `MediaBrowserSession` 已接受的投影。存在性从当前节点的已确认远端快照派生，设备节点的匹配还要保留同一目录版本的按月指纹。 |
| 上传后确认备份、删除前校验 | 本地核对 Photos 资产和当前字节对应的索引，远端用 `LibraryPresenceIndex` 的实时判定校验节点、源代、revision 和完整性；远端操作按当前 manifest 的存储月份或当前 peer 目录的 handle 寻址。读到未知状态时暂停依赖该判定的操作。 |
| 缩略图 | 以媒体身份和图片来源决定复用或重载。指纹、资源哈希、设备资产修改时间等参与身份校验。备份徽标和体积可以独立重绘。 |

版本随数据读取一并捕获，连接切换还要验证数据属于当前目标。`HomeRemoteSnapshotRouter` 为浏览器绑定源代，`LibraryPresenceIndex` 用源代与原生 revision 核对投影。普通存储的首页远端变更经 `HomeRefreshScheduler` 按 1 秒合并。设备客户端同样按 1 秒合并自动拉取，提供图库的节点随实际变化发失效通知。显式校验直接读取当前源，利用月级 delta、按 handle 查询与现有版本缓存控制成本。可信的空结果可以清除旧展示，读取失败或待核对的结果应保留为未知。

#### 选择和操作的读取边界

1. 月份、年度和全选读取已确认月份行，确认之后按当前连接和选择重新校验。远端暂时失效时保留同一连接的选中意图，等快照恢复后再裁剪。
2. 普通存储的确认预扫、体积估算和实际下载查询都绑定目标。缓存同次捕获单月数据、所有者、revision 和确认状态。只有已分类为可继续的校验失败，才可使用同一目标最后确认的月份记录。设备下载按当前目录生成计划。
3. 设备节点的本地浏览模式从同一目录版本同时读取资产和按月指纹。目录未就绪时对浏览器返回 `.stale`，已有的同作用域投影可继续展示。

### Home 模块的辅助控制器

以下文件都集中在 `Watermelon/Home/`，均为状态管理类小组件，没有 UI：

1. `HomeRefreshScheduler` — 串行合批完整重建、本地增量和远端同步；普通提交逐轮展示已完成结果，作用域重建、连接通知和 App 前后台变化通过展示版本隔离旧轮次，避免持续提交饿死 UI，也避免旧轮次提前结束新一轮前台追赶。
2. `HomeScopeController` — 维护当前本地图库 scope（设备图库的全部 / 照片 / 视频，或指定相册），并标记 scope 重载中
3. `HomeScopeNormalizer` — 校验已选相册 ID 是否仍然存在、是否需要弹提示
4. `HomeSelectionController` — 月份选择状态（toggle、年级、双侧全选、连接变化清空）
5. `HomeFileSizeScanCoordinator` — 文件大小扫描的统一任务与待处理月份管理
6. `HomeDataProcessingWorker` — 串行处理队列 worker，持有两套引擎
7. `HomeSectionBuilder` — 年聚合、构建 `sections` 和 `rowLookup`
8. `HomeMenuFactory` — 构建左右 header 的 UIMenu（相册切换、profile 切换、设置等）；`HomeLocalLibraryMenu` 为备份与投递共用设备图库的媒体类型筛选菜单和标题格式
9. `HomePhotoAccessGate` — 缓存 / 监听 PhotoKit 授权状态
10. `HomeHeaderSummaryFormatter` — 把行集合聚合为 header 文本
11. `HomeLocalLibraryScope` — scope 类型定义
12. `PhotoKitChangeProvider` / `PhotoLibraryAbstraction` — `PHAsset` ↔ `LibraryAssetSnapshot` 转换层和跨 target 的纯类型

辅助 UI：

1. `LocalAlbumPickerViewController` — 多选相册作为 scope
2. `LocalAlbumDetailViewController` / `LocalAlbumGridSupport` — 单相册网格预览
3. `LocalIndexViewController` — 索引状态 / 重建入口
4. `DuplicatesViewController` — fingerprint 重复组浏览
5. `FocusModeViewController` — 执行态全屏遮罩
6. `ExecutionLogHistoryViewController` / `ExecutionLogEntryCell` — 历史日志列表
7. `HomeExecutionLogViewController` — 当前会话日志查看

### `HomeExecutionCoordinator`

`DownloadMonthGate` 串行化纯下载月份与同步月份的补下载，排队期间响应暂停和取消。`DownloadWorkflowHelper` 为两条首页路径启用 2 worker 的 `OrderedRestorePipeline`：资产并发预取、按输入顺序导入，上一张的校验与索引收尾可和下一张导入重叠，完成回调仍有序。临时资源由 `RestoreStagingStore` 按运行和资产管理。`HomeRefreshScheduler` 统一调度完整重建和增量追赶，以 200 ms 窗口合并数据库提交通知；完整重建吸收已排队的增量请求，具体变更由 worker 按源版本读取，无变化时不重建界面；上传 worker 仍等待所属月份完成下载后才报告 completed。

职责：

1. 建立一次执行会话 `HomeExecutionSession`
2. 在执行前按“节点 `并发数` 覆盖 > `默认并发数`”解析并冻结本次并发配置，同时冻结 `允许访问 iCloud 原件`
3. 调用 `LocalHashIndexBuildService.buildIndex(... allowNetworkAccess: false)` 做离线本地索引预检查；cache-hit 资产直接复用缓存指纹
4. 上传阶段通过 `BackupSessionAsyncBridge` 驱动 `BackupSessionController`
5. 同步月份在上传 flush 后通过 `onMonthUploaded` 内联进入下载收尾
6. 纯下载月份在上传阶段结束后顺序执行
7. 处理暂停、恢复、停止、连接丢失和失败告警

设备间任务的预检、暂停与被动重连捕获同一种 `PeerControlOperation`（连接、执行租约、控制代），回调经统一入口验证并收尾。撤销控制同时取消旧重连、清理临时控制态；执行租约继续等待实际提交相关工作，整条连接与 RPC 的关闭单独结算。

### `HomeExecutionSession`

职责：

1. 保存 `monthPlans`
2. 跟踪 `uploadMonths / downloadMonths / syncMonths`
3. 管理执行阶段 `ExecutionPhase`（`uploading / uploadPaused / downloading / downloadPaused / completed / failed(message)`）
4. 汇总 `assetCountByMonth / processedCountByMonth`
5. 记录设备上传的月份发送比例

### 媒体浏览器缓存层（`Home/MediaBrowser/`）

缩略图缓存按内容而不是来源分层：本地与远端只要 fingerprint 相同，就共用 `MediaThumbnailCache` 的同一个 Kingfisher entry；PhotoKit 是本地快速生成该内容的来源，并负责没有 current fingerprint 时的临时预览。`ImageCache.default` 不再承载新数据：

| 层 | 位置 | key | 持久化 | 归属实例 |
|---|---|---|---|---|
| L1 内容寻址缩略图 | `MediaThumbnailCache` | `thumb-<fp>` | 磁盘+内存 | 本地/远端共同读写 `ImageCache(name:"MediaBrowserThumbnails")` |
| 无 current fingerprint 的本地预览 | `PhotoKitImageLoader` | PHAsset + 400px 请求参数 | 系统管理 | 共享 `PHCachingImageManager` |
| L2 远端 sidecar | 远端 `.watermelon/thumbs/<shard>/<fp>.jpg` | fp | 远端 | `RemoteThumbnailService`（+ 备份写 + `ThumbnailOrphanScanner` GC） |
| 原图缓存 | `OriginalPhotoCache`（单例，Caches/） | fp / fp-v | 磁盘（手写 LRU） | 独立 |

- 缩略图尺寸与 PhotoKit 状态处理由 `PhotoKitImageLoader` 统一；相册、重复项、Media Browser 和备份 sidecar 共用 canonical 规格。
- Canonical 缩略图长边固定上限为 400px，小图不放大；不按当前相册封面、重复项或 Browser cell 尺寸拆分规格，也不再使用“原图长边除以二”的规则。UI 后续变化不应直接导致缓存规格分叉。
- `thumb-<fp>` 与来源无关：有 current fingerprint 的本地项先读该 key，miss 后用 PhotoKit 快速渲染，经过 current-bytes 前后校验再写回；远端同 fingerprint 随后直接复用。远端 sidecar、已验证原图派生结果也写同一个 key，反向供本地复用。
- 本地 PHAsset 不建立 app-owned localIdentifier key，也不维护 alias；只有缺少 current fingerprint 或校验失败的本地项停留在 PhotoKit 系统缓存，不得污染旧 fingerprint。
- Photo Library 变化由 Media Browser 的 PHChange observer 重建数据，并用不可被普通 reload 覆盖的 generation latch 刷新可见 cell；刷新保留旧图直到新 PhotoKit 请求完成，不同步清空整屏。PhotoKit 负责本地缩略图缓存及资源变化后的请求结果，app 不再维护 local cache generation 或重渲染循环。
- Grid 与 Viewer 共享当前模式的一份 `MediaBrowserSession` 连续快照；Viewer 固定打开时的页序，从同次提交的未过滤资源索引解析当前状态，不维护操作结果 overlay。Merged 在去重时保留当前本地 ID → fingerprint 关联，重复副本也能解析到远端资源；页面只保留身份引用，全部引用随快照在后台推进，离屏页同样消费编辑、备份和删除变化。刷新期间禁用详情操作，源中消失的资源清除媒体并显示不可用。切换模式会释放旧快照，不预存 Local / All / Remote 三套 sections。item identity 由本地 `localIdentifier` 或远端 `(assetFingerprint, storageMonth)` 构造，不能由调用方拼接字符串。
- `MediaBrowserSession` 持有 `MediaBrowserSelection`，后者统一拥有当前 snapshot、选择模式、选中 ID、增量统计、按显示顺序的惰性缓存和拖选范围。替换 snapshot 同步裁剪选择并重算能力；单项变化只增减统计，拖选只处理范围差集，不复制完整基线。Grid 不直接写 ID 集合，Viewer 继续只读 session 快照。
- `MediaBrowserCollectionSelection` 将业务选择投影到可见 UICollectionView 路径；`MediaBrowserCollectionView` 在 UIKit 完成布局与复用后触发校正。系统双指手势期间保留已访问路径，结束后清理离屏路径。全选不会把整个图库登记成 UIKit 选中项，布局回调不扫描完整业务选择。
- `MediaBrowserSource.load()` 返回 `.loaded(content)` / `.stale` / `.cancelled`；stale 不得折成 empty 覆盖现有 UI。远端投影同时保留 storage month（路径/删除）与按当前时区算出的 display month；Remote/Merged 共用这次计算。Merged 让 Local 只创建 remote presence 中不存在的条目，再按 display month 线性合并，不构建两份子 snapshot，也不维护 fast/fallback 两套规则。最终 snapshot 接管 source 的分段 item buffers 并以 section offsets 分页，不再 flatten 全库复制。

### Drop Mode

- `MediaBrowserGridViewController` 的 transfer presentation 只加载 `TransferLocalMediaSource`，提供顶部图片/文件切换、图片滑选、文件列表以及底部发送/活动 Panel；Panel 复用 Home 的约束切换语义，空选择时移到屏幕外，出现时内容区与 Home FAB 都约束到其顶边。它作为 `HomeViewController` 的常驻子模式运行，而不是模态浏览器。
- `MediaDropFileSelectionController` 独立维护文件列表、导入/移除状态与错误回调，底层 `MediaDropFileStagingStore` 把 document picker 返回的文件复制到会话级临时目录；`InboxTransferItem` 将 PhotoKit local identifier 与暂存文件统一为投递输入，额度按两者合计计算。
- `InboxTransferService` 只复用 storage client 的连接、目录、排他创建与修改时间能力，直接写节点的 `Inbox`；它不进入 Lite repo、manifest、hash index、备份去重或写锁链路。图片导出固定允许访问 iCloud，普通文件不套用图片 Filter。
- `LibraryPresenceIndex` 分别版本化 local facts 与 remote facts；远端提交必须匹配 active profile 和 snapshot revision，旧 flight 不能覆盖新 revision。远端查询返回 `complete / incomplete / absent / unknown`，profile/revision/authority 任一不匹配都 fail-closed 为 unknown，破坏性操作不能把 unknown 当作已完整备份。
- 上游变化只负责 invalidation + 异步合并通知，当前 source 或 action 显式触发重建；Browser 调度器统一处理 App 前后台、执行和批量操作期间的待刷新工作。
- 已移除的 `AlbumThumbnails` 和旧 `browser-local-*` 从引入起均使用 `toDisk: false`，无需新增磁盘迁移；更早可能落在 `ImageCache.default` 的文件继续由 `purgeLegacyDefaultCacheIfNeeded` 一次性清理。
- Media Browser 及远端资源的本地回退不得直接调用 PhotoKit 请求 API：图片、原图数据、视频、PHAsset Live Photo 和资源文件型 Live Photo 都经 `PhotoKitImageLoader`。取消/错误立即结束，正常 degraded 中间结果等待最终帧；本地交互缩略图 15 秒超时，允许网络的缩略图和备份 sidecar 为 180 秒，完整媒体没有固定墙钟超时并由调用任务取消。Share materialization 例外：Viewer 退出时取消，并有独立的 5 分钟 backstop，防止 Share latch 永久占用。
- `LibraryCreationDate` 是 Local、备份月份调度、manifest 和 Remote/Merged 投影共同的 `creationDate` 边界；缺失、非有限或明显越界的值统一回退到 Unix epoch。`LibraryMonthKey.from` 验证 year/month，保证 Lite month filename 可重新扫描。
- 缓存容量/清除由 `MediaThumbnailCache`（走 `ThumbnailCacheSizeLimit`）单点管理；`AppDelegate` 在启动时 `configureIfNeeded` + `enforceLimit`，并一次性 `purgeLegacyDefaultCacheIfNeeded` 回收迁移前遗留在 `.default` 磁盘上的旧缩略图。一次性清理按 migration key single-flight，并只在确认对应磁盘 cache 已清空后落成功标记。

## 4. 备份控制面

### `BackupSessionController`

职责：

1. 管理 `idle / running / paused / stopped / failed / completed`
2. 接收 `start / pause / stop / resume`
3. 通过 `BackupRunDriver` 启动或终止真正的备份任务
4. 汇总月度 started/completed、processed/failed 计数
5. 对外暴露 observer 友好的 `Snapshot`

说明：

1. 首页不会复用旧 controller；每次执行都会新建一份 `BackupSessionController`。
2. `BackupSessionAsyncBridge` 把控制器适配为 `async/await` 接口，给 `HomeExecutionCoordinator` 使用。
3. `BackupSessionReducer` 是控制器内部的状态机推导器。
4. `BackupResumePlanner` 负责从历史 monthPlan / manifest 推导可恢复的执行计划。
5. `ExecutionTerminationControl` 位于通用 Execution 层，只保存单调的 `none → pause → stop` 意图；上传和普通下载分别拥有自己的实例，各执行引擎在 asset 边界解释 drain。每条 start / resume 命令由带 identity 的 pending command 持有自己的 control 和 task，并把同一 control 移交给 `BackupRunDriver`，旧命令不能清理或重置后继命令的状态；hard cancel 会使旧 generation 的等待者失效，并在 settlement 期间拒绝新命令。Home 侧由 `HomeExecutionTerminationBridge` 持有本次执行的 download control，并用同一 intent 解释上传终态，封住 upload → download 交接窗口；只有 Stop 落在 asset 工作开始前的 preflight 时，Home 才取消 workflow task，并继续等待其结构化清理完成。
6. App 级 execution mutex 返回不可伪造的 claim；延迟 settlement 只能释放自己的 claim，不能清掉同一 `AppRuntimeFlags` 上已经开始的后继执行。

## 5. 备份执行面

### `BackupCoordinator`

聚合：

1. `BackupRunPreparationService`（位于 `BackupRunPreparation.swift`）
2. `BackupParallelExecutor`
3. `RemoteIndexSyncService`（位于 `Shared/Services/Backup/`）
4. `RepoFormatRouter` / 泛型 `LiteRepoTransitionEngine`（唯一仓库状态机）以及互不引用的 `RemoteLiteRepoGateway` / `LocalVolumeRepoGateway`

并对外提供 `reloadRemoteIndex(...)`、`remoteMonthSnapshot(for:)` 和 `currentRemoteSnapshotState(since:)`。

### `BackupRunPreparationService`（`BackupRunPreparation.swift`）

`prepareRun` 顺序：

1. 请求/校验相册权限
2. 创建并连接远端 client
3. 保证 `basePath` 存在
4. 远端通过 `RemoteLiteRepoGateway.prepareForegroundWrite(...)` 取得 `RepoLeaseSession`；主要面向直连移动硬盘、U 盘等设备的 External Storage 通过 `LocalVolumeRepoGateway.prepareForegroundWrite(...)` 建立 `LocalVolumeWriteSession`。engine 通过 coordinator 的关联类型直接返回具体 session，不包含 remote/local 枚举或 downcast；进入共享执行层时才擦除为 `AnyRepoWriteSession`
5. `RemoteIndexSyncService.syncIndex(...)` 扫描远端 manifest，写入 `RemoteLibrarySnapshotCache`
6. 按 `full / scoped / retry` 加载资产并分组到 `monthAssetIDsByMonth`
7. 从本地 hash 索引读取每个 asset 的 `totalFileSizeBytes`，估算每月体积
8. 按 “预计字节数 → 数量 → 月份键” 顺序构建 `MonthPlan / MonthWorkItem`
9. 决定 worker 数
10. 决定连接池大小

同一次 run 的 `BackupRunRequest.workerCountOverride` 同时用于远端 manifest 变化月份的预同步下载和后续上传：显式节点值可把两者扩到 `6...24`，最终都按实际月份数裁剪；协议自动模式仍使用各后端默认值。Browser Link 没有持久节点覆盖，上传和 manifest 下载均使用协议自动值或全局 `1...4`。后台自动备份不读取这套前台覆盖，固定使用 `1`。

快照较小时，准备阶段构建 `MonthSeedLookup` 的月份范围索引；并行执行阶段装载 manifest 时才展开对应月份的 seed。

### `WriteLockService`（`Shared/Services/Repo/`）

Lite 仓库的单写者租约。锁文件位于 `.watermelon/locks/<writerID>.lock`，body 记 writer / session token / lock token / generation / 时间戳：

1. `acquire` 用 `.createIfAbsent` 条件占用自己的锁（原子性取决于后端是否兑现条件写）；`refresh` 用 `.replace` 覆盖续租（expiry 5 分钟、续租间隔 2 分钟）
2. 占有权以远端 body 的 session/token 证明（`proveOwnLock`）为准，仅靠文件名存在不算持有
3. 新鲜度取后端 LIST/metadata 修改时间（带时钟偏移容忍），秒级比较；缺失时回退 body 时间戳
4. 抢占（删除过期/无效的他方锁）前台 / 后台统一处理（`clearForeignTakeoverCandidates`）：后台不再保守跳过，过期/无效锁同样接管；新鲜 / 未来 / 确认期内变动的锁一律 fail-closed。互斥由每次写前的自有锁存在性检查保证，而非后台让步

### `BackupParallelExecutor`

职责：

1. 创建 `StorageClientPool`，并用预连接 client 预热
2. 用 `MonthWorkQueue`（定义在 `BackupMonthScheduler.swift` 中的 actor）动态分发月份
3. 每个 worker 逐月 `MonthManifestStore.loadOrCreate(...)`
4. 分批读取 PHAsset（每批 500）
5. 调 `AssetProcessor.process(...)` 执行单 asset 上传
6. 月份结束后 flush manifest
7. flush 完成后执行 `onMonthUploaded` 月级收尾

### `AssetProcessor`（`AssetProcessor.swift` + `+Naming` + `+Upload`）

职责：

1. 规划资产资源（role/slot），通过 `BackupAssetResourcePlanner`
2. 优先复用本地 hash cache
3. 导出到临时文件并计算 SHA-256 digest
4. 检查 hash 已存在 / 文件名碰撞
5. 上传远端资源（最大重试 3 次）
6. 写本地 hash 索引
7. 写月 manifest

远端业务直接操作 `MonthManifestStore`；加载确认、清单提交及读回校验后的结果由 store 的观察回调统一交给 `RemoteLibrarySnapshotCache`。上传、删除与资源收养共享这一持久化边界，校验逻辑位于 `MonthManifestStore+Verification.swift`。清单读取保留取消语义，不能将取消误判为损坏并移除已确认数据。清单加载、提交和校验通过 `@concurrent` 显式离开调用方执行器，避免 UI 发起时把同步解析或数据库工作带到主线程。`RemoteIndexSyncService` 只负责扫描，不再包装或串行化业务操作；扫描之间保留可取消的排队，扫描内部的月份下载仍可并行。

`RemoteLibrarySnapshotCache` 同时维护月份快照与扫描摘要。扫描携带连接上下文和源版本；业务提交过的月份拒绝旧扫描写回和删除，其他月份继续接收，冲突留待前台或执行结束后补扫。补扫待办与远端状态不确定分别记录，确认数据不会仅因扫描冲突而失去可用性。持久化失败保留最后确认的数据并标记待核对。月份内的资源按文件名、资产按指纹、链接按指纹与 role/slot 索引，键不重复保存月份；跨月资产查询不遍历每个资产；数组展开、重计算和全库排序在锁外进行，变更通知在解锁后分发；OneDrive 的磁盘快照由独立 `RemoteManifestSnapshotDiskCache` 管理，业务提交使旧磁盘快照失效。

同目标的跨 Coordinator 提交复用同一份已整理月份数据，分发不包含网络或业务调度。备份 seed 在同一临界区校验目标归属、可信状态与条目上限后捕获，锁外展开且不做全库排序；校验不通过时按月份重新加载。

### 内容身份识别

`AssetContentFingerprint` 计算排除 `adjustmentData` 的 `assetFingerprint`，覆盖 AAE 和 Adjustments.plist 等编辑描述，不按扩展名判断。首页、浏览器、上传和还原以同一个资产键匹配，资源原始 SHA-256 继续用于文件完整性校验。`AssetFingerprintRepoUpgrade` 接入现有 `LiteRepoTransitionEngine`，在写权限内将远端格式 2 升至格式 3（最低客户端 1.11.0），逐月重算资产键与链接。无需本地来源映射或新增数据库表。

### `MonthManifestStore`（`Shared/Services/Backup/`）

文件：`MonthManifestStore.swift` + `+Loading.swift` + `+Verification.swift` + `+Schema.swift`

职责：

1. 管理月级 sqlite：`resources / assets / asset_resources`
2. 支持直接下载现有 manifest 或从 snapshot seed 初始化
3. 记录真实远端目录文件集合，检测“文件已上传但 manifest 未 flush”的孤儿文件
4. 通过临时文件 + move 原子刷新远端 manifest

### `RemoteIndexSyncService` / `RemoteLibrarySnapshotCache`（`Shared/Services/Backup/`）

1. `RemoteIndexSyncService` 扫描远端 `.watermelon/months/YYYY-MM.sqlite`（兼容旧 V1 布局）摘要、对比上次 digest、找出 changed/removed months、仅重新下载变化月份的 manifest，并写入 `RemoteLibrarySnapshotCache`
2. `RemoteLibrarySnapshotCache` 维护内存态完整快照与 `revision`，向 Home 暴露 `state(since:)` / `monthRawData(for:)` 等接口

### `RemoteMaintenanceController`（`Watermelon/Services/Backup/`）

用户主动触发的远端月份校验控制器：

1. 通过 `BackupCoordinator.verifyAllMonths(...)` 跑跨月校验
2. 维护 `isVerifying / progress / errors`
3. 校验运行时通过通知让 Home 把 `isSelectable` 关掉，避免与执行态冲突

### 其他执行辅助

1. `BackupMonthScheduler` — `MonthWorkQueue` 等动态调度结构
2. `BackupRunDriver` — 真正驱动 `runBackup(...)` 的胶水
3. `BackgroundBackupRunner` — 后台备份任务入口（与 `DependencyContainer.makeForBackgroundTask()` 配合）
4. `BackupCancellationController` / `BackupEvent` / `BackupEventStream` / `BackupScopeModels` / `StorageClientPool` / `RemoteFileNaming` 均位于 `Shared/Services/Backup/`

## 6. 存储抽象

统一协议：`RemoteStorageClientProtocol`（声明在 `Shared/Services/SMB/SMBClientProtocol.swift`）

核心接口：

1. `connect / disconnect / verifyWriteAccess`
2. `storageCapacity`
3. `list / metadata / exists`
4. `upload`（两个重载：旧 `upload(...)` 与带 `mode: RemoteUploadMode` 的条件创建重载）/ `download / move / copy / delete / createDirectory`
5. `setModificationDate`

`RemoteUploadMode` 有 `.replace`（覆盖写）与 `.createIfAbsent`（请求仅当远端不存在时创建，后端支持该条件时具备原子性，已存在抛 EEXIST 名字碰撞）两种。

协议扩展默认提供 `verifyWriteAccess`（空实现）、`mode:` 重载（`.replace` 转旧 upload，`.createIfAbsent` 抛 `.unavailable`，需各客户端覆写）、`shouldSetModificationDate / shouldLimitUploadRetries / directReadURL / disconnectSafely`，以及恢复清单用的 `isCopyUnsupported`（默认 false，WebDAV 对 405 / 501 为 true）和 `copiesServerSide`（默认 true，SMB / SFTP 的 `copy` 本身是下载后上传，为 false）。

当前实现：

1. `AMSMB2Client`（`Shared/Services/SMB/`）
2. `WebDAVClient`（`Shared/Services/Storage/`）
3. `LocalVolumeClient`（`Shared/Services/Storage/`）
4. `S3Client`（`Shared/Services/Storage/`）— actor，使用纯 Swift 的 SigV4 签名；支持 multipart upload（默认 8 MiB part、4 路并发、上限 10000 part）、server-side copy；`setModificationDate` 是空实现（对象存储无法修改 mtime），但仍然返回 `shouldSetModificationDate = true` 以便和其他客户端共用上传分支
5. `SFTPClient`（`Shared/Services/Storage/`）— actor，基于 Citadel 0.12.1（其传递依赖 `swift-nio-ssh` 来自 `Wellz26/swift-nio-ssh` fork）。两阶段 TOFU：`captureHostKeyFingerprint` 在 host-key validation 阶段 abort 取指纹，凭证不会经过未确认的连接；`verifyBasePathWritable` 用钉住的指纹做真正的连接 + 写探针。每个 worker 一个独立 SSH 会话；密钥支持 ed25519 / RSA（其它类型抛 `SFTPUnsupportedKeyTypeError`）。`list` 调用满 32 次后整体重连一次以释放 Citadel 0.12.1 的服务端句柄泄漏。SFTP v3 没有原生 server-side copy，`copy()` 走本地 download + upload。
6. `OneDriveClient`（`Shared/Services/Storage/`）— actor，Personal-only，通过 `OneDriveAccessTokenProviding` 获取 MSAL token，工作范围钉在 Graph `approot`；小文件条件创建走 direct PUT + `@microsoft.graph.conflictBehavior=fail`，大文件条件创建走 conflict-fail upload session，manifest 发布等热路径通过 OneDrive-only capability 复用 Graph item ID。COPY 仅保留为兼容/修复能力，不进入备份热路径。完整认证、上传、COPY 与安全边界见 `docs/06-OneDrive.md`。
7. `DropboxClient`（`Shared/Services/Storage/`）— actor，工作范围钉在 Dropbox App Folder；通过 `DropboxAccessTokenProviding` 用 refresh token 换取短期 access token。140 MiB 及以下 direct upload，更大文件使用 8 MiB 顺序 upload session；目录列表完整消费 opaque cursor。完整认证、上传与配置见 `docs/07-Dropbox.md`。
8. `GoogleDriveClient`（`Shared/Services/Storage/`）— actor，使用用户自建 iOS OAuth App 与 `drive.file` scope，profile 钉住账号 subject、app-created root ID 和首个锁 slot ID；大文件使用 resumable upload，严格写锁使用固定 ID 的追加式 slot chain。完整设计见 `docs/08-GoogleDrive.md`。

八个客户端均覆写带 `mode` 的 upload 重载实现 `.createIfAbsent`：SMB 走 `uploadItem(overwrite:)`（依赖已切到 fork `zizicici/AMSMB2`）、标准 S3 / WebDAV 走 `If-None-Match: *`、阿里云OSS走 `x-oss-forbid-overwrite: true`、SFTP 走 `.forceCreate`（O_EXCL）、外接存储走 `O_CREAT | O_EXCL | O_NOFOLLOW`、OneDrive 走 conflict-fail direct PUT / upload session、Dropbox 走 `mode=add + autorename=false + strict_conflict=true`。Google Drive 在严格路径下使用 exact-name preflight + generated ID + winner verification；写租约内共享目录 snapshot、预约名字，成功上传不再逐文件确认，结果未知时由同路径重试或后续权威 LIST 按固定 ID 收敛，未确认文件只作为可清理 orphan，不进 manifest。Google Drive 的逻辑锁不使用普通名字原语，而映射为固定 ID 的追加式 slot chain。OSS Bucket 开启或暂停版本控制时服务端会忽略禁止覆盖头；App 只使用当前版本，不建模同文件历史版本，也不支持同一 `writerID` 的并发写会话。`LocalVolumeClient` 的替换写采用随机同目录 temp、文件 `fsync` 与原子 rename；目录层级在每个 client 首次使用及写会话重证时同步，日常 manifest/version 发布只同步发生 rename 的叶目录。

创建入口：

1. `StorageClientFactory.makeClient(profile:credentialPayload:)`（`Shared/Services/Storage/`）

辅助：

1. `WebDAVErrorClassifier` — WebDAV 错误归一化
2. `SecurityScopedBookmarkStore` — 外接存储 bookmark 持久化
3. `SMBSetupService` — SMB 连接 / 凭据准备
4. `S3SigV4Signer` — 纯 Swift 实现的 AWS SigV4 签名
5. `S3ProfileVerifier` — S3 profile 显式“测试连接”时的 connect + write-probe 校验
6. `S3ErrorClassifier` — S3 / URLError 到用户面文案 + `isConnectionUnavailable` 谓词的归一化
7. `SFTPErrorClassifier` — Citadel `SFTPError` / `SSHClientError` / `AuthenticationFailed` / `NIOConnectionError` / POSIX domain 到用户面文案的归一化；`SFTPHostKeyMismatchError` 与 `SFTPUnsupportedKeyTypeError` 都走 `LocalizedError` 默认通道。`SFTPClient.verifyBasePathWritable` 在添加 / 编辑 SFTP profile 时做 connect + mkdir + write-probe + delete。
8. `OneDriveMSALService` / `OneDriveAppFolderBootstrapService` / `OneDriveProfileSetupCoordinator` — iOS-only MSAL 交互、Graph app-folder 初始化与添加目的地事务；`OneDriveCredentialLifecycleService` 管理 pending lease 和 MSAL account 保留；Shared 不依赖 MSAL。
9. `OneDriveErrorClassifier` — Graph 状态码、服务错误码、`Retry-After`、认证与名字碰撞归一化。
10. `DropboxOAuthService` / `DropboxProfileSetupCoordinator` — iOS-only OAuth 2 authorization code + PKCE、账号读取与添加目的地事务；Shared 不依赖 AuthenticationServices。
11. `DropboxErrorClassifier` — Dropbox 状态码、`error_summary`、`Retry-After`、连接状态与名字碰撞归一化。

## 7. 数据层

### 本地持久化

1. `DatabaseManager` 使用 GRDB；目前注册了三条迁移：
   - `v1_initial`：建 `server_profiles / sync_state / local_assets / local_asset_resources`
   - `v2_ms_timestamps`：把 `local_assets.modificationDateNs` 重命名为 `modificationDateMs` 并把已有值除以 1_000_000
   - `v3_writer_id`：给 `server_profiles` 加 `writerID` 列（写锁标识）

本地主要表：

1. `server_profiles`
2. `sync_state`
3. `local_assets`
4. `local_asset_resources`

### 远端持久化

1. 每个月一个 `.watermelon_manifest.sqlite`
2. `MonthManifestStore` 迁移名：`month_manifest_v1_initial`

### 会话态

1. `AppSession` 保存当前激活 profile 与会话内 credential payload
2. 密码、secret 或结构化凭据身份持久化在 Keychain，不进入 SQLite；OneDrive token 由 MSAL cache 管理；Dropbox refresh token 落 Keychain，access token 仅在内存缓存

## 8. 日志

`Shared/Services/Logging/`：

1. `ExecutionLogEntry` — 单条日志数据结构
2. `ExecutionLogFileStore` — 持久化到磁盘
3. `ExecutionLogSessionInfo` — 一次执行会话的元信息
4. `ExecutionLogSessionWriter` — 写入 / 滚动 session 日志
5. `ExecutionLogPalette` — 渲染颜色

`Watermelon/Home/` 下的 `HomeExecutionLogViewController`、`ExecutionLogHistoryViewController`、`ExecutionLogEntryCell` 是消费端。

网络日志安全策略是全局的：iOS 进程通过 `Info.plist` 关闭 CFNetwork subsystem 日志，避免系统在应用层错误净化之前记录带签名或预授权能力的 URL。该策略同时影响 OneDrive、Dropbox、Google Drive、S3、WebDAV 等所有 URLSession 后端；应用自有日志不得记录查询参数、授权头或预授权 URL，网络问题应通过已净化的错误分类和执行日志诊断。

## 9. 更多页 / 设置

入口：

1. 首页右下角悬浮 `ellipsis` 按钮

自定义段落（`WatermelonMoreDataSource`）：

1. `通用` → 系统语言入口
2. `节点` → `管理节点`；节点详情的 `并发数` 可选择继承全局默认、显式按协议自动，或覆盖为 `1 / 2 / 3 / 4 / 6 / 8 / 10 / 12 / 16 / 20 / 24`
3. `备份` → `默认并发数` / `允许访问 iCloud 原件`；全局默认只提供按协议自动或 `1...4`
4. `备份到电脑` → `传输速度`（默认选择 `标准（1 MB/s）`，包括 Pro 用户；`不限速` 需要 Pro）
5. `后台自动备份` → `后台自动备份`（Pro）/ `自动备份节点`
6. `画中画进度` → `画中画进度`（Pro），开启后再露出 `画中画提示音`
7. `诊断` → `执行日志历史`（DEBUG 构建额外露出 `Test Crash`）

会员入口使用紧凑的 `WatermelonProEntryCell`，进入全屏 `WatermelonPaywallViewController`；其余 `contact / appjun / about` 段落由 MoreKit 提供。

## 10. 自动化测试

`WatermelonTests/` 覆盖纯逻辑单元：

1. `EngineTests` / `RemoteIndexEngineTests` — 本地 / 远端索引引擎
2. `WorkerTests` — `HomeDataProcessingWorker`
3. `RefreshSchedulerTests` — `HomeRefreshScheduler`
4. `ScopeControllerTests` / `ScopeNormalizerTests` — 本地图库 scope
5. `SelectionControllerTests` — 月份选择
6. `SectionBuilderTests` — 年/月分组
7. `HeaderSummaryFormatterTests` — header 汇总格式化
8. `RemoteFileNamingTests` — 远端命名
9. `S3SigV4SignerTests` — 用 AWS 官方测试向量验证 SigV4 canonical request / signature
10. `S3ClientTests` — S3 client 的 request 构造（multipart 分片、key 编码、retry 分类）
11. `SFTPCredentialBlobTests` — `SFTPCredentialBlob` 与 `SFTPConnectionParams` 的 JSON round-trip
12. `SFTPErrorClassifierTests` — `SFTPErrorClassifier.isConnectionUnavailable` 表驱动覆盖（Citadel / NIO 类型未链接到测试 target，POSIX domain 与本地错误类型为主）
13. `DropboxClientTests` — credential / canonical identity、分页 cursor、原子条件创建、401 token refresh 与 refresh-token 表单
14. `GoogleDriveClientTests` — credential / OAuth、分页、路径歧义、resumable upload、控制目录收敛与虚拟锁链
15. `TestSupport.swift` — 共享 fixture（确定性日期、样例记录）

未覆盖：`HomeExecutionCoordinator`、`BackupCoordinator`、`RestoreService`、`ProfileReachabilityService` 等需要相册 / 远端 / 网络的链路，仍以真机回归为主。

## 11. macOS Target（`WatermelonMac/`）

定位：当前主要是 **遗留数据迁移工具 + 远端 profile 管理**，不运行 iOS 备份链路。

入口：

1. `WatermelonMacApp.swift` / `RootView.swift` / `AppDelegate.swift` / `MacDependencyContainer.swift`

主要模块：

1. `Services/Legacy/`：旧库扫描、`DHashComputer`、`PerceptualHashCache`、`LegacyMigrationPlanner` / `Executor`、`MediaTimestampReader` 等遗留导入流水线
2. `UI/Migration/`：遗留导入相关 SwiftUI 视图
3. `UI/Profiles/`：profile 列表、添加 SMB / WebDAV / S3 / 本地、SMB 发现 / share picker（macOS 端目前未提供 SFTP 添加界面，只能在 iOS 端创建后通过共享数据库读取）
4. `UI/Common/`：通用 SwiftUI 组件（密码 prompt、字符串 trim 等）

它共享 `Shared/` 里的存储客户端、Keychain 与领域模型，但不持有 `BackupCoordinator`。
