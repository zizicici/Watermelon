# 数据模型（本地 SQLite + 远端月 manifest + 内存快照）

## 1. 本地数据库（`DatabaseManager`）

`DatabaseManager` 实现位于 `Shared/Data/Database/DatabaseManager.swift`，由 GRDB 管理。当前注册的迁移按顺序：

1. `v1_initial`
2. `v2_ms_timestamps`
3. `v3_writer_id`（给 `server_profiles` 加 `writerID` 列）
4. `v4_background_backup_node_options`
5. `v5_generate_remote_thumbnails`
6. `v6_upload_worker_count_mode`
7. `v7_background_backup_node_settings`（节点数据源与成功、失败通知设置）
8. `v8_local_asset_fingerprint_lookup`（按内容指纹查询去重候选的覆盖索引）

### `server_profiles`

```sql
CREATE TABLE server_profiles (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL,
  storageType TEXT NOT NULL DEFAULT 'smb',
  connectionParams BLOB,
  sortOrder INTEGER NOT NULL DEFAULT 0,
  host TEXT NOT NULL,
  port INTEGER NOT NULL,
  shareName TEXT NOT NULL,
  basePath TEXT NOT NULL,
  username TEXT NOT NULL,
  domain TEXT,
  credentialRef TEXT NOT NULL,
  backgroundBackupEnabled INTEGER NOT NULL DEFAULT 1,
  backgroundBackupMinIntervalMinutes INTEGER DEFAULT 1440,
  backgroundBackupRequiresWiFi BOOLEAN DEFAULT TRUE,
  backgroundBackupDataSourceJSON BLOB,
  backgroundBackupNotifyOnSuccess BOOLEAN NOT NULL DEFAULT TRUE,
  backgroundBackupNotifyOnFailure BOOLEAN NOT NULL DEFAULT TRUE,
  generateRemoteThumbnails BOOLEAN NOT NULL DEFAULT FALSE,
  uploadWorkerCountMode INTEGER,
  createdAt DATETIME NOT NULL,
  updatedAt DATETIME NOT NULL,
  writerID TEXT
);

CREATE UNIQUE INDEX idx_server_profiles_unique_smb
ON server_profiles(host, port, shareName, basePath, username, IFNULL(domain, ''))
WHERE storageType = 'smb';
```

说明：

1. `storageType` 当前取值：`smb` / `webdav` / `s3` / `sftp` / `externalVolume` / `onedrive` / `dropbox` / `googleDrive` / `iosDevice`
2. SMB 唯一性由 host/port/shareName/basePath/username/domain 决定
3. WebDAV / S3 / SFTP / OneDrive / Dropbox / Google Drive / 外接存储 / iOS 设备的类型特定参数放在 `connectionParams`，结构化字段（host / port / shareName / basePath / username）尽量复用通用列；iOS 设备不使用文件仓库地址列
4. SFTP 唯一性由调用方通过 `(host, port, basePath, username)` 在保存时校验（`AddSFTPStorageViewController.findExistingProfile`）；DB 层没有像 SMB 那样的部分唯一索引
5. `writerID` 由 `v3_writer_id` 迁移加入，是机器侧持久身份（小写 UUID，懒生成）；Repo V2 写锁用它标识本写入方，内存值永不覆盖 DB 实际值
6. `uploadWorkerCountMode` 为空时继承全局默认；`0` 表示节点显式使用按协议自动，`1 / 2 / 3 / 4 / 6 / 8 / 10 / 12 / 16 / 20 / 24` 表示节点显式覆盖为对应 worker 数
7. `backgroundBackupDataSourceJSON` 保存 `{version: 1, backup?: LocalDataSource}`，表示节点备份模式的默认数据源；NULL 或未设置时动态继承 App 默认数据源。也兼容直接保存的裸 `LocalDataSource`；未知键读取时忽略，后续保存时移除。`version` 不为 1 或两种格式都解不出时，按空相册处理，使该节点失败而不是扩大到全图库；`version` 为 1 但没有 `backup` 字段时视为未覆盖，继承 App 默认值。相册保存标识和缓存名称，切换媒体类型保留**该节点已保存的**相册选择（尚未覆盖过的节点不继承 App 默认的相册组合），明确清空相册切回全部。修改备份默认值会在同一事务中清除后台成功冷却时间，保留远端刷新标记。连接信息编辑保留实时配置。数据源与通知共用 v7 迁移，无额外数据库迁移
8. `backgroundBackupNotifyOnSuccess` 与 `backgroundBackupNotifyOnFailure` 分别控制各节点的后台自动备份结果通知，默认开启，实际发送仍受系统通知权限约束；与数据源共用同一条 v7 迁移，编辑连接信息保留实时设置

### `sync_state`

```sql
CREATE TABLE sync_state (
  stateKey TEXT PRIMARY KEY NOT NULL,
  stateValue TEXT NOT NULL,
  updatedAt DATETIME NOT NULL
);
```

当前主要用途：

1. 记录 `active_server_profile_id`

### `local_assets`

```sql
-- v1_initial 建表（modificationDate 列名最初是 modificationDateNs）
CREATE TABLE local_assets (
  assetLocalIdentifier TEXT NOT NULL,
  assetFingerprint BLOB,
  resourceCount INTEGER NOT NULL DEFAULT 0,
  totalFileSizeBytes INTEGER NOT NULL DEFAULT 0,
  modificationDateNs INTEGER,
  updatedAt DATETIME NOT NULL,
  PRIMARY KEY(assetLocalIdentifier)
);

-- v2_ms_timestamps 重命名并把已有值除以 1_000_000，对齐为毫秒
ALTER TABLE local_assets RENAME COLUMN modificationDateNs TO modificationDateMs;
UPDATE local_assets
SET modificationDateMs = modificationDateMs / 1000000
WHERE modificationDateMs IS NOT NULL;

CREATE INDEX idx_local_assets_has_fingerprint
ON local_assets(assetLocalIdentifier)
WHERE assetFingerprint IS NOT NULL;

CREATE INDEX idx_local_assets_fingerprint_lookup
ON local_assets(assetFingerprint, updatedAt DESC, assetLocalIdentifier)
WHERE assetFingerprint IS NOT NULL;
```

说明：

1. `assetFingerprint` 可为 `NULL`，表示该资产尚未完成资源级 hash 建索引（比如仅存于 iCloud 的资产）
2. `modificationDateMs` 用来做体积缓存失效判断，上传 / 体积扫描路径都会复用（Int64 毫秒；窗口 ±2.9 亿年，足够覆盖任何 `PHAsset` 时间戳）
3. 从老版本升上来的设备会在第一次启动 `v2_ms_timestamps` 自动完成迁移；不需要重新建索引

### `local_asset_resources`

```sql
CREATE TABLE local_asset_resources (
  assetLocalIdentifier TEXT NOT NULL,
  role INTEGER NOT NULL,
  slot INTEGER NOT NULL,
  contentHash BLOB NOT NULL,
  fileSize INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY(assetLocalIdentifier, role, slot)
);

CREATE INDEX idx_local_asset_resources_hash
ON local_asset_resources(contentHash);
```

### 指纹算法缓存版本

本地数据库当前为 v8；指纹算法升级不新增表。`sync_state.local_asset_fingerprint_version` 标记当前算法版本（1）。首次使用新算法时，在同一事务中使用已缓存的非 AAE 资源哈希重算受影响资产的 `local_assets.assetFingerprint` 并写入版本标记；资产行、全部资源哈希、缓存时间和普通媒体缓存保留。资源哈希记录不完整的资产才清空指纹，等待正常预检补齐。Home 加载时将有资源哈希但指纹为空的可见资产加入离线自动重建队列，不包括仅缓存文件大小的记录。浏览器单项和批量下载会先预检整个可访问图库的索引；第一轮离线，允许 iCloud 原件时再处理云端资源，索引仍不完整则终止下载，避免将未知指纹误判为本地不存在。

`assetFingerprint` 本身就是跨设备、跨仓库的内容身份，不保存还原来源、原始指纹映射或待完成导入记录。

## 2. `connectionParams` 的真实内容

类型定义位于 `Shared/Domain/StorageProfile.swift`：

### WebDAV

```swift
struct WebDAVConnectionParams: Codable {
    let scheme: String
}
```

说明：

1. 当前 WebDAV 的完整 endpoint 是从结构化字段拼出来的（`scheme + host + port + shareName 作 path`）
2. 早期版本曾把整个 `endpointURLString` 落到 `connectionParams` 里；解码器会兜底——遇到老格式时从 `endpointURLString` 反推出 scheme
3. 仅 `scheme` 会被写回，老字段在升级后随首次保存自动消失

### S3

```swift
struct S3ConnectionParams: Codable {
    let scheme: String                // "https" / "http"
    let region: String                // 用户填的或者从 host 推出来的，如 "us-east-1"
    let usePathStyle: Bool            // path-style vs virtual-host-style
    let provider: S3ProviderSelection // automatic / aliyunOSS
}
```

说明：

1. `host` 是 S3 endpoint host（如 `s3.amazonaws.com` / `play.min.io` / 自部署 `minio.lan`）
2. `port` 0 / 80 / 443 都视为默认端口，不会出现在 display URL 里
3. `shareName` 复用为 bucket 名
4. `basePath` 为 bucket 内的 key 前缀（默认 `/`）
5. `username` 是 access key ID；secret access key 落 Keychain
6. 新写入的 `provider` 是必填持久化字段；正式旧版本保存的 S3 profile 缺少该字段时，读取为 `automatic`，保持原有标准 S3 行为并自动识别官方 OSS endpoint
7. `provider = aliyunOSS` 可显式选择 OSS 方言：官方 service endpoint 使用 `scheme://bucket.host[:port]/...`，Bucket 绑定的自定义 CNAME 直接使用 `scheme://host[:port]/...`
8. 非 OSS profile 在 `usePathStyle = true` 时使用 `scheme://host[:port]/bucket/...`，否则使用 `scheme://bucket.host[:port]/...`

### SFTP

```swift
struct SFTPConnectionParams: Codable {
    enum AuthMethod: String, Codable { case password, privateKey }
    let authMethod: AuthMethod
    let hostKeyFingerprintSHA256: String
}
```

说明：

1. `host / port / basePath / username` 走结构化列
2. `authMethod` 仅指示 UI 用哪个分支编辑；真正的凭证 (`SFTPCredentialBlob`，下同) 落 Keychain，不落 DB
3. `hostKeyFingerprintSHA256` 形如 `SHA256:<base64-no-padding>`，由两阶段 TOFU 在保存时钉住；运行期连接以 `.pin` 模式拒绝任何不一致的服务端
4. `port == 0` 解释为 22

#### `SFTPCredentialBlob`（保存到 Keychain，不进 DB）

```swift
enum SFTPCredentialBlob: Codable {
    case password(String)
    case privateKey(pem: String, passphrase: String?)
}
```

1. `encodedJSONString()` / `decode(from:)` 是 JSON round-trip；写入 Keychain 用 `account = "sftp|host:port|username|basePath"`
2. 私钥仅支持 OpenSSH ed25519 / RSA；其它类型在握手时抛 `SFTPUnsupportedKeyTypeError`
3. `passphrase` 为空字符串等价于 `nil`

### 外接存储

```swift
struct ExternalVolumeConnectionParams: Codable {
    let rootBookmarkData: Data
    let displayPath: String
}
```

### Dropbox

```swift
struct DropboxConnectionParams: Codable {
    let schemaVersion: Int
    let appKey: String
    let accountID: String
    let displayRootPath: String
}

struct DropboxCredentialBlob: Codable {
    let schemaVersion: Int
    let accountID: String
    let refreshToken: String
}
```

说明：

1. `connectionParams` 用 app key + account ID 固定发布身份，根目录固定为 App Folder API 根 `/`；`displayRootPath` 只用于 UI。
2. `DropboxCredentialBlob` JSON 落 Keychain，account ID 必须和 profile 一致；refresh token 不进入 SQLite 或日志。
3. 短期 access token 由 `DropboxTokenService` 在内存缓存，401 时强制刷新一次。

### Google Drive

```swift
struct GoogleDriveConnectionParams: Codable {
    let schemaVersion: Int
    let clientID: String
    let accountSubject: String
    let rootFolderID: String
    let lockRootSlotID: String
    let displayRootPath: String
}

struct GoogleDriveCredentialBlob: Codable {
    let schemaVersion: Int
    let accountSubject: String
    let refreshToken: String
}
```

1. `connectionParams` 钉住用户自建 OAuth client ID、Google account subject、app-created root ID 与首个锁 slot ID；`displayRootPath` 只用于 UI。
2. `GoogleDriveCredentialBlob` JSON 落 Keychain，account subject 必须和 profile 一致；refresh token 不进入 SQLite 或日志。
3. 短期 access token 仅在内存缓存，401 时强制刷新一次。目录、上传与锁协议见 `docs/08-GoogleDrive.md`。

### 结构化列映射

1. SMB 主要信息直接落在 `host / port / shareName / basePath / username / domain`
2. WebDAV / S3 用结构化字段 + `connectionParams` 里的 scheme（以及 S3 的 region / usePathStyle / provider）一起拼 URL
3. SFTP 的结构化字段为 `host / port / basePath / username`；`shareName` 不使用，`domain` 为 `nil`
4. 外接存储依赖 security-scoped bookmark，不需要密码

## 3. 本地 hash 索引语义

记录类型在 `Shared/Data/Database/Records.swift`。

### `local_assets`

1. `assetFingerprint`
   - 由 `(role, slot, contentHash)` 组合计算
   - 是首页 reconcile 和下载去重的关键标识
2. `resourceCount`
   - 该 asset 下纳入备份的资源数
3. `totalFileSizeBytes`
   - 该 asset 所有选中资源的总大小
   - 用于月份体积估算、首页文件大小统计

### `local_asset_resources`

1. 主键是 `(assetLocalIdentifier, role, slot)`
2. `contentHash` 是资源级 SHA-256
3. `fileSize` 是资源级文件大小缓存

## 4. 远端月 manifest（`MonthManifestStore`）

实现位于 `Shared/Services/Backup/`：核心入口在 `MonthManifestStore.swift`，初始化 / seed 在 `+Loading.swift`，schema 与迁移在 `+Schema.swift`。

路径（两种布局，schema 相同，仅 manifest 文件位置不同，见 `ManifestLayout`）：

1. `.v1`（当前生产）：`/{YYYY}/{MM}/.watermelon_manifest.sqlite`
2. `.lite`（Repo V2）：`/.watermelon/months/{YYYY-MM}.sqlite`

当前迁移：`month_manifest_v1_initial`

### `resources`

```sql
CREATE TABLE resources (
  fileName TEXT PRIMARY KEY NOT NULL,
  contentHash BLOB NOT NULL,
  fileSize INTEGER NOT NULL,
  resourceType INTEGER NOT NULL,
  creationDateMs INTEGER,
  backedUpAtMs INTEGER NOT NULL
);

CREATE UNIQUE INDEX idx_resources_contentHash
ON resources(contentHash);
```

### `assets`

```sql
CREATE TABLE assets (
  assetFingerprint BLOB PRIMARY KEY NOT NULL,
  creationDateMs INTEGER,
  backedUpAtMs INTEGER NOT NULL,
  resourceCount INTEGER NOT NULL,
  totalFileSizeBytes INTEGER NOT NULL
);
```

### `asset_resources`

```sql
CREATE TABLE asset_resources (
  assetFingerprint BLOB NOT NULL,
  resourceHash BLOB NOT NULL,
  role INTEGER NOT NULL,
  slot INTEGER NOT NULL,
  PRIMARY KEY(assetFingerprint, role, slot)
);

CREATE INDEX idx_asset_resources_asset
ON asset_resources(assetFingerprint);

CREATE INDEX idx_asset_resources_hash
ON asset_resources(resourceHash);
```

## 5. 远端 manifest 字段语义

### `resources`

1. 一行对应远端月目录中的一个真实文件
2. `resourceType` 保存 `PHAssetResourceType.rawValue`
3. `creationDateMs` 尽量保留资源创建时间（Int64 毫秒）
4. `backedUpAtMs` 是备份写入时间（Int64 毫秒）

### `assets`

1. 一行对应一个逻辑资产
2. 通过 `assetFingerprint` 去重
3. `resourceCount` 和 `totalFileSizeBytes` 用于统计、首页汇总和校验

### `asset_resources`

1. 连接逻辑资产与资源 hash
2. 保留 `role / slot`，方便重建资源实例与媒体类型判定
3. `resourceHash` 始终保存文件完整字节 SHA-256，包括 AAE；不增加额外的匹配哈希列。

## 6. `assetFingerprint` 计算规则

当前规则：

1. 排除 `adjustmentData`（role 7 / AAE），对其余资源的原始哈希生成 token：`role|slot|hashHex`
2. token 排序
3. 用 `\n` 连接
4. 对最终字符串做 SHA-256

按 `adjustmentData` 类型排除，覆盖 AAE、Adjustments.plist 等编辑描述，不依赖文件扩展名；这些描述的内容和存在与否不参与资产指纹。AAE 仍作为完整备份资源上传、下载、校验并传入 Photos；如果只有 AAE 变化而媒体资源相同，则视为同一个资产。

### 1.11.0 远端格式升级

`.watermelon/version.json` 使用 `format_version: 3`、`min_app_version: "1.11.0"`。1.10 及更早的 Lite 客户端只接受格式 2，因此拒绝使用格式 3。新客户端将格式 2 或带 `upgrade_pending: true` 的格式 3 路由到现有升级流程。

连接升级取得现有写权限后，先清理并检查 `months/` 结构（月份路径不是目录、每个 scratch 都有对应的正式清单）；检查失败时不写任何版本标记，格式 2 仓库仍可被旧版本使用。检查通过后发布并回读格式 3 的升级中标记和一份恢复副本，同时删除格式 2 及此前尝试遗留的升级中恢复副本，再逐月直接使用数据库中的非 AAE 资源哈希重算资产主键和链接。不下载任何资源文件，不增加数据库列；照片、视频和 AAE 文件及资源哈希不变。月份使用原有临时文件发布和回读校验，成功后将 SQLite `user_version` 设为算法版本 1。全部月份成功后发布完整版本标记。远端快照磁盘缓存版本提升到 2，升级连接同时清空该节点的旧缓存。

指纹升级按节点并发设置（未覆盖时沿用全局设置或协议自动值）并行处理月份，上限裁剪到实际月份数。`RepoUpgradeExecution` 复用主连接，其余 worker 使用独立池连接；每个月完成下载、转换、发布和回读后立即领取下一月，不累积全部月份数据库。进度按完成月份数递增。失败或取消先等待在途任务结束并关闭池连接，再交还升级写权限；已提交月份可在重试时复用。

维护入口（含全量校验、遗留文件扫描及下载前校验）触发指纹升级时也沿用该并发配置，下载前校验使用本次执行冻结的并发数。底层接口直接注入 client 而未提供 `makeClient` 时只使用主连接；待处理月份需要多 worker 时会记录 `RepoUpgrade` 警告。额外 worker 建连失败会中止本次升级，保留升级中标记和已提交月份，可调低并发后重试。

升级检查允许应用已有的 `.watermelon/thumbs` 目录。月份清单提交前，将旧指纹对应的有效 JPEG 缩略图独立上传到新指纹路径并回读校验，保留旧文件和已有的有效新缩略图；合并资产时也保留被合并记录的旧指纹作为缩略图候选。缺失或已损坏的旧缩略图跳过，传输或写权限失败阻止本月提交，下次连接可重试。原本不完整或指纹与旧资源链接不一致的资产保留原记录，不通过重算将其伪装成完整资产；正常资源核对仍由现有 reconcile / 维护流程负责。月份清单读取、发布和回读校验失败会阻止升级完成。

缩略图路径可被多个月份共享，因此缩略图迁移在同一次升级中共享目录缓存并串行执行，月份数据库的下载和提交仍可并行。

V1 仓库先沿用原有逐字节复制、校验和旧 manifest 清理，再执行上述指纹升级。失败不发布完整版本，已转换月份可在下次连接时复用；没有新增本地升级任务表。


## 7. 内存态远端快照

类型都定义在 `Shared/Domain/RemoteLibraryDomain.swift`。Home 当前不直接反复扫远端文件系统，而是消费 `RemoteLibrarySnapshotCache`（`Shared/Services/Backup/`）暴露的状态。

### 全量快照

```swift
struct RemoteLibrarySnapshot {
    let resources: [RemoteManifestResource]
    let assets: [RemoteManifestAsset]
    let assetResourceLinks: [RemoteAssetResourceLink]
}
```

### 增量状态

```swift
struct RemoteLibrarySnapshotState {
    let revision: UInt64
    let isFullSnapshot: Bool
    let monthDeltas: [RemoteLibraryMonthDelta]
}

struct RemoteLibraryMonthDelta {
    let month: LibraryMonthKey
    let resources: [RemoteManifestResource]
    let assets: [RemoteManifestAsset]
    let assetResourceLinks: [RemoteAssetResourceLink]
}
```

### 同步进度

```swift
enum RepoUpgradePhase { case copying, validating, finalizing, cleaning }

struct RemoteSyncProgress {
    enum Kind { case scanningRemoteIndex, remoteIndex, repoUpgrade(RepoUpgradePhase) }
    let current: Int
    let total: Int
    let kind: Kind   // 默认 .remoteIndex
}
```

`kind` 区分进度语义：扫描远端索引 / 远端索引同步 / 仓库升级。`repoUpgrade` 再按 `RepoUpgradePhase` 细分：拷贝月份 / 校验月份 / 提交（indeterminate）/ 清理月份；`finalizing` 与清理收尾用 `total == 0` 表示无计数。

附属 digest（用于轻量摘要日志、不构造 per-asset 数组）：

```swift
struct RemoteIndexSyncDigest: Sendable {
    let resourceCount: Int
    let assetCount: Int
    let linkCount: Int
    var totalEntryCount: Int { resourceCount + assetCount + linkCount }
}
```

说明：

1. `revision` 用来让 Home 只消费“上次之后的变化”
2. `monthDeltas` 是月级增量，不是整库重建
3. `RemoteIndexSyncDigest` 是远端同步的廉价摘要，避免每次都把 per-asset 数组拷一份给只想看总数的调用方
4. 这部分是内存状态，不写回 SQLite
5. `RemoteMonthManifestDigest`（month / manifestSize / manifestModifiedAtMs）是月级 manifest 文件的轻量指纹，用于判断远端 manifest 是否变化
6. `RemoteAssetResourceInstance`（role / slot / resourceHash / fileName / fileSize / remoteRelativePath / creationDateMs）是重建单个远端资源实例的视图，`resourceType` 由 role 推回 `PHAssetResourceType`

## 8. Keychain 与会话密码

1. 密码不写入 SQLite
2. 通过 `KeychainService`（`Shared/Data/Security/KeychainService.swift`）保存
3. keychain service：`com.zizicici.watermelon.credentials`
4. `AppSession`（`Shared/Domain/AppSession.swift`）里保留当前连接的会话密码
5. SMB / WebDAV / S3（secret access key）需要密码；外接存储不需要
6. SFTP 在 Keychain 里存的是 `SFTPCredentialBlob` 序列化后的 JSON（password 模式存明文密码、privateKey 模式存 PEM 与可选 passphrase 的明文），`AppSession` 里同样保留这个 JSON 串作为"密码"传给 `StorageClientFactory`。`StorageProfile.supportsPasswordPrompt = false`：destination menu 在缺凭证时不会弹通用密码框，只能进编辑页重填
7. Dropbox 在 Keychain 里存 `DropboxCredentialBlob` JSON；同样不支持通用密码框，缺失或失效时进入编辑页重新登录
8. Google Drive 在 Keychain 里存 `GoogleDriveCredentialBlob` JSON；同样不支持通用密码框，缺失或失效时进入编辑页重新授权
9. iOS 设备首次通过 Bonjour 连接时使用当次生成的六位配对码。Wi-Fi Aware 使用系统配对。

## 9. Repo V2（Lite）锁与仓库数据结构

### 写锁文件（`Shared/Services/Repo/RepoLockFile.swift`）

路径 `.watermelon/locks/<writerID>.lock`，body 为 JSON：

```swift
struct LockFileBody {
    let writerID: String
    let sessionToken: String
    let lockToken: String
    let generation: Int
    let writtenAt: Date?
}
```

1. `LockFileCodec.decode` 对空 / 无法解码内容返回 nil
2. `RemoteLockReader.Snapshot` = { rawData, body, modificationDate }
3. 新鲜度优先取后端 mtime，缺失时回退 body `writtenAt`；两者皆缺视为无效锁

### 自有锁冲突（`WriteLockService.OwnLockBlock`）

```swift
struct OwnLockBlock {
    enum Reason { case stillFresh, missingTimeEvidence, changedDuringConfirmation, ownershipUnverified }
    let reason: Reason
    let retryAfter: Date?
}
```

由 `Acquisition.blockedByOwnLock` / `.skippedByOwnLock` 与 `LiteRepoError.ownLockConflict(OwnLockBlock?)` 携带。

### V1→Lite 迁移进度

```swift
struct V1ToLiteMigrationProgress { let phase: RepoUpgradePhase; let current: Int; let total: Int }
```

`copying` / `validating` 由 `V1ToLiteMigration.run` 逐月上报，`finalizing` 在 prune-marker + version.json 提交前上报一次；`cleaning` 由 `LiteRepoTransitionEngine`（迁移返回后的 V1 manifest 清理 + orphan cleanup）上报。

## iOS 设备协议与照片传输

`PeerDeviceProtocol.swift` 定义帧与版本，`PeerDeviceSession.swift` 负责身份认证和心跳；`PeerTransferProtocol.swift`、`PeerTransferDiskStore.swift`、`PeerTransferController.swift` 与 `PeerPhotoLibraryBridge.swift` 完成资源导出、合包、运行期间断点续传、Photos 导入和索引写入。Bonjour 与 Wi-Fi Aware 共用 `_wm-device._tcp` 和同一数据协议。`HomePeerConnection` 把已认证设备接入现有首页；`HomeExecutionCoordinator` 复用首页选择、预检、执行状态、控制与日志。`PeerLibraryController` 提供对端图库清单、资源读取、差异预检、导出与删除；图库通过共用远端快照和媒体源接口接入首页与浏览器。Photos 的资源访问与提交由设备适配层实现，文件系统存储继续使用 `RemoteStorageClientProtocol`。

### 开发协议版本

iOS 设备节点沿用 `ServerProfileRecord` 的名称、排序和默认照片范围。`IOSDeviceConnectionParams` 保存连接方式、定位地址和经握手验证的设备身份。Bonjour 在同意连接并完成六位码认证后保存节点。Wi-Fi Aware 在系统配对被用户选中时保存节点，首次连接获准后固定对端身份。只有已固定身份的节点才能自动重连。接收入站连接只保存授权。删除节点时，同一 SQLite 事务也撤销该路由的入站授权。

接收模式使用应用设置的 UserDefaults，键名分别为 `com.zizicici.common.settings.BonjourReceivingMode` 和 `com.zizicici.common.settings.WiFiAwareReceivingMode`。两者默认停用（0），可连接为 1，仅 Bonjour 支持可被发现（2）。Bonjour「可连接」沿用已保存的服务地址，在 TXT 记录中发布 `listed=0` 并省略显示名称。新增节点的浏览器过滤这类记录，已保存节点按原地址查找。接收端独立校验当前入站授权和签名身份。首次 Bonjour 配对使用「可被发现」模式。

本机 Bonjour 服务名和签名身份保存在仅限本机的 Keychain 项中。自定义显示名称保存在本机偏好中，通过 Bonjour TXT 的 `name` 字段广播，已保存的服务地址继续用于重连。两种传输的 Hello 均要求提供 `bonjourName`，自定义显示名称可选。被连接方优先保存自定义名称，未设置时使用服务名，再次连接时更新该授权记录的名称。新身份生成自己的服务名。系统因重名调整注册名后，发现列表用实际注册名排除本机，握手用它向对端提供回连地址。主动连接时若本机未监听，握手使用该身份保存的服务名。

`PeerDeviceNodeService` 负责前台监听、系统配对状态与连接交接，空闲监听不占执行锁。`HomeConnectionController` 负责共用连接门禁、活动节点和启动重连。双方在首次建连阶段同时发起时，按认证身份选定方向。设备已有首页连接时沿用该连接。交接前登记监听所有权，避免重复发布。系统图库通过 Peer 协议访问，`supportsRepositoryStorage` 将其排除于仓库维护、后台备份和任意文件投递。

Wi-Fi Aware 启动自动重连时，较大认证身份先等对端连接 2.5 秒；手动连接立即开始。连接超时、断线或明确的临时网络故障最多重新发布、发现一次，双方重试错开 0.5 / 2.5 秒；已有入站握手时等待其完成。首页任务恢复时保留原角色与认证身份，可重试故障先等待旧通道清理，再延迟 0.5 秒重新发现或发布一次；不重新创建传输任务。取消、认证失败、版本不兼容及协议错误不会进入重试。

空闲监听失败按 1、2、4、8、16、30 秒退避，后续间隔上限为 30 秒；普通状态刷新不能绕过等待。进入后台或不再需要该方式广播时取消重试，旧回调不能重新发布。附近监听在已有系统配对设备后启动，正常拒绝不可信连接仍可立即恢复监听。系统配对设备流异常或正常结束后也按该间隔重新订阅，持续健康 30 秒后重置退避；已取消订阅和旧周期的回调不能覆盖当前配对列表。

当前使用固定开发协议 `0.0.1`，两端在 Hello 中校验相同的 UInt16 版本值，固定版本包含全部业务能力。任务数量上限为 1,000,000 项。

### 帧、扩展与认证

公共头为 20 字节，整数为网络字节序，envelope 版本独立于应用协议版本：

| 偏移 | 长度 | 内容 |
| --- | --- | --- |
| 0 | 4 | magic `WMDV` |
| 4 | 1 | envelope，严格为 1 |
| 5 | 1 | 固定标记，必须为 1 |
| 6 | 2 | Hello=1、Authentication=2、Ping=3、Pong=4、AuthorizationDenied=5、PairingMessage=6、PairingProof=7、TrustedReconnect=8、TransferRequest=10、TransferReply=11、TransferChunk=12、LibraryRequest=13、LibraryReply=14、LibraryChanged=15、TransferReset=16 |
| 8 | 4 | payload 长度，上限 65,536 字节 |
| 12 | 8 | request ID；握手为 0，心跳/传输请求为非零，回复原样回显 |
| 20 | 可变 | payload |

Hello 使用 JSON，Authentication 签名、配对交换消息和确认值使用二进制。解码前限制为 64 KiB，忽略未知可选字段，但拒绝已知字段类型错误、缺少必需字段或非法范围。`Parser` 支持拆包、粘包与非零 Data 索引；先验头部再接正文，单帧缓冲不超过 20+65,536 字节。单次输入最多 131,072 字节、64 帧，会话按 1,024 字节喂入；未知消息类型、非法头部、超额或截断 EOF 均进入不可复用失败态并关闭会话。

首次使用生成 Curve25519.Signing 密钥，保存于 Keychain `peer.device.signingKey.v1`（AfterFirstUnlockThisDeviceOnly），只有条目不存在才生成；读取错误或损坏不会静默轮换。设备身份是公钥 SHA-256。名称仅展示；Bonjour 定位、系统配对 ID 与协议身份分别保存。Keychain 可能跨重装保留。

Bonjour 先建立 TLS 1.2 ECDHE-PSK（ChaCha20-Poly1305）引导通道。该通道使用公开常量，双方校验协商套件并从 TLS exporter 导出 32 字节。首次连接时，接收方同意后随机生成六位配对码，发起方在本机输入。双方使用 BoringSSL SPAKE2 交换消息，通过区分角色的 HMAC-SHA256 确认对方掌握相同的码。认证绑定双方签名身份和当前 TLS 通道。每次请求只允许一次验证，配对码不经网络发送。

认证成功后，发起方将目标节点保存到 server_profiles，接收方在 sync_state 中按方式与地址保存独立的入站授权，包含签名身份和设备名称。接收方不创建反向节点，也不改动当前备份目标。下次连接时，发起方在签名的 Offer 中声明已信任的接收方身份，接收方核对本地对应的信任记录。双方信任匹配时，可直接完成签名握手。旧版已保存的节点继续保留。接收方没有独立的入站授权时需再次同意。

Wi-Fi Aware 使用系统配对加密连接。两种传输均交换包含 32 字节公钥、32 字节随机 nonce 和固定版本的 Offer。签名覆盖固定域、按公钥字典序排列的双方原始 Offer 字节，以及已有的通道绑定，各段带 UInt32 长度。可选 `bonjourDisplayName` / `bonjourName` 同样受签名保护。校验版本、持钥签名和身份 pin，拒绝自身身份、重放及重复握手后才接收传输帧。

Ping 写入完成后间隔 2 秒继续发送心跳，不等待 Pong，最多一个待完成的 Ping 写入任务，避免慢速单向传输等待整窗确认时停止活跃探测。Pong 序号必须单调递增且不超过已分配的 Ping 序号；Ping 拒绝重复或倒退序号，允许 TCP 合并交付多个合法心跳。Bonjour TLS 建连与普通身份握手各限时 10 秒。接收方在签名覆盖的 Offer 中声明 `requiresApproval`，校验对端签名后最多等 60 秒供用户决定。点允许后发送本端签名。Bonjour 再给双方 60 秒完成配对码验证，双方确认成功后开放业务通道。Wi-Fi Aware 在授权及签名验证完成后开放业务通道。发起方要求接收方支持此授权流程，收到拒绝后终止本次连接。认证后按最后有效入站消息判断 10 秒无活动超时，控制消息排队期间的正常业务帧也算活动。传输与心跳共用串行发送队列；Pong 由单个有界任务发送并合并待回复序号，接收循环不等待控制写入，watchdog 独立于写入。停止/重启以 generation 隔离旧回调。

发现任务与已有连接分别结束：浏览、监听或发布失败阻止新发现，不中断健康的已建立会话；显式断开及进入后台仍关闭连接。恢复连接复用健康的被动监听时，清除此前可重试的断线错误并等待新握手，信任或协议错误仍直接上报。两种连接方式均按方向保存定位与认证 pin，再次连接必须校验。Wi-Fi Aware 同时校验系统配对仍有效；保存记录不代表在线。不同方式不会按同名自动合并；身份变化不自动重新信任。envelope、握手骨架或认证规范的不兼容修改需要独立服务迁移。

### 图库清单与资源访问

`PeerLibraryCatalog.View` 统一提供目录时区下的月份资产与同月指纹句柄查询，Home 月下载、浏览器本地资源路由和本地条目的远端操作共同使用。客户端把变化合并到同一目录，按月维护指纹存在性和完整性。Peer 直接提供浏览器徽标与删除保护所需的数据，普通仓库继续使用仓库清单。

图库 RPC 与合包通道独立处理，导出请求等待期间仍可接收数据帧与心跳。导出使用 30 分钟无活动期限，真实接收字节或已提交项目增加会续期，普通心跳不续期；不会因整批传输超过 30 分钟中断。每页至多 64 个资产、256 个资源；游标绑定清单 revision，编辑、增删和索引更新使旧 revision 失效。同一目录 generation 复用不可变快照，并发重建合并成一次；各请求独立取消，尚未发出的请求直接移出发送队列；已发请求的取消与读租约释放按序发送，释放完成不等待后续请求。最后一个等待者离开时取消扫描，关闭或目录失效会及时结束等待，迟到结果不能覆盖新快照。导出和删除只校验目标 handle 的可见性与修改时间，实际操作完成后即释放 mutation 独占，再发送回复。删除的执行排空不等待包含当前 RPC 的整条连接清理。客户端拒绝重复 handle、循环游标和超额清单，并在提交时建立 handle/fingerprint 查询索引。

每个资产以认证设备身份与 Photos handle 定位，包含创建日期、媒体类型、尺寸、资源角色与槽位。只有与 Photos 修改时间一致的完整索引才提供 fingerprint；未建索引的资产仍计入月份照片/视频数量，未知体积为 nil，不生成占位摘要。`PeerLibraryCatalog` 将真实摘要映射为既有远端快照，独立月份汇总保留未建索引的资产。浏览器使用稳定 handle，稍后补齐摘要不会改变项目身份。

首次扫描期间有 PhotoKit 或导入可见性变更时，在提交目录前补读受影响的资产。客户端条目和缩略图使用该资产最后一次出现在目录更新中的版本，目录 RPC 继续校验整库版本。

本地变更立即使目录快照失效；出站通知由单个任务发送，并合并发送期间的新变化。接收端按序等待读租约清理，忙回复也由单个任务发送；取消请求会移除尚未发出的忙回复，实际服务任务仍受并发上限约束并等待排空。

客户端共享一次目录刷新；真实 generation 变化使刷新继续追赶最新状态，同一 generation 下连续三次 stale 后停止，其他错误直接结束。自动失效保留自己的刷新需求，手动调用者取消只释放其等待；关闭连接取消全部刷新，成功收尾期间的新失效仍会触发后续刷新。

首屏返回的 revision 与缓存一致时，客户端直接确认已有目录。如果只改了月份分组时区，就用缓存资产重新分组。上传期间，接收端在一批 Photos 提交、回读和索引处理收尾后发布目录失效，发起端按 1 秒合并拉取并更新月份数字。发起端可在列表请求中携带已有 revision，响应分页返回变更资产和删除句柄。首次连接或增量历史不足时走全量分页。

文件大小扫描成功落库后，在本轮扫描结束时合并通知图库失效，使对端自动补齐体积；仅尺寸变化不触发指纹索引变更，写入失败或没有新尺寸时不发送通知。逐月下载完成后消费已提交的本地索引增量，不重复枚举整库。

Peer 浏览器从远端条目删除时使用选中的 handle。从本地条目查找远端删除目标时，指纹和已知拍摄时间必须唯一匹配一个远端对象。从远端条目删除关联的本机副本时也复核拍摄时间。确认前固定实际 handle。发起端在删除请求期间提示到对方设备确认，接收端使用 Photos 系统弹窗。命令附带每个 handle 的拍摄时间和修改时间，接收端在提交前复核，并单独报告用户取消。

缩略图与原件按 32 KiB 读取，绑定 revision、offset、总长度及 SHA-256；原件落临时文件后验证完整摘要。元数据允许表示超过传输上限的资源，不因此隐藏整个图库；原件读取与合包仍限制为 64 GiB。原件读取以 readID 绑定资产、角色槽位、revision 与顺序 offset，最多 8 个活跃租约；同资产多路读取共享导出结果，最后一块、取消及断连释放，至多额外保留 2 个空闲导出；新导出因空间不足失败时，清理无读取租约的闲置导出并仅重试一次。目录失效只刷新目录和闲置缓存，已打开的原图流继续读取固定资源；目标不再可见、授权撤销或断连时撤销相应读取。客户端原图缓存与消费端临时路径通过硬链接或副本分离，容量回收不会删除正在解码或播放的文件。客户端取消读取释放读流；取消导出/删除需等待实际工作收尾。Photos 删除沿用系统确认，完成后更新索引并通知对端刷新。

下载通过请求对端导出所选 handle，再复用合包、去重与导入路径。导出请求必须携带计划 UUID 与批次偏移。同一计划 ID 的各批次共享冻结设置，同一计划和批次才沿用发送断点，新操作即使选择相同照片也重新建立发送计划。首页按月份执行上传和下载；同步月份在上传确认后进入下载阶段，双向完成才标记 completed。新 Session 和规划新差异时读取当前目录。当前 Session 续传使用已保存的计划。上传后目录独立刷新，互补同步计算下载差异前等待最新目录。Home 仅复用当前节点的快照修订号，切换设备或仓库时重新读取全量快照。浏览器上传、下载、删除使用既有操作入口、确认、进度及执行互斥。

提供图库的节点在首次请求时分批读取所有可见资产，并保留独立于首页相册筛选的 Photos 查询。以后合并 Photos 成员与内容变更、已提交的指纹索引增量及尺寸更新，只读取受影响资产的元数据。权限变化、Photos 无法提供增量或索引历史不足时重建。各批之间释放处理队列，让导入后的照片查找继续执行。失效通知随源变更发出，设备客户端按 1 秒合并自动拉取。目录继续按同一版本分页传输。

原件读取已启动的 PhotoKit 导出在取消后仍占用准备槽，直到实际写入完成并清理临时文件。断开或替换连接时，新图库服务接入需等待旧服务排空，不能通过创建新连接绕过并发上限。

浏览器物化的 Live Photo 文件对按 handle 与实际照片、配对视频资源身份复用；已知摘要时不随无关目录 revision 变化重复下载，摘要未知时仍绑定 revision。高清静态图复用该文件对中的照片，不再次读取原件；图片与缩略图解码在后台执行。旧文件保留到数据源关闭，供 PhotoKit 延迟读取。

### 合包、检查点与导入提交

`PeerTransferImportIdentity` 统一完整资源内容 ID 与归一化可选创建日期，供接收配额与分包使用。日期缺失与 epoch 零点分别计数，同毫秒日期复用配额，跨日期项目不能绕过任务声明总数。Photos 候选匹配尊重已知的源拍摄时间。

发送端使用首页照片/视频/特定相册范围内所选月份的 Photos ID，执行开始时冻结并排序，通过 `HomeDataProcessingWorker` 查询 PHAsset；导出沿用现有资源规划与 SHA-256 计算。iCloud 原件策略读取现有 App 设置并冻结到本轮执行，不提供节点独立开关。发送预检沿用首页的离线优先、按全局设置联网补索引规则。导出前后检查资产修改时间，失败即停止该批，不能静默少传。

Manifest 包含 job UUID、任务选中数量、sourceStart、当前批项目、总字节数与 finalBatch。sourceStart 是该包在冻结源选择中的起点，使内容相同但来源位置不同的包仍有独立身份。每项目包含创建日期和资源列表，资源包含 role、slot、原文件名、大小、SHA-256 与连续 offset。项目 ID 是排序后的全部 `role|slot|hash` 摘要，**包含 AAE**；与现有排除 AAE 的 assetFingerprint 用途不同。Manifest ID 对当前协议字段的规范 JSON 求摘要，嵌套资源字段亦冻结。改变资源解释时提升协议版本。

默认达到 128 MiB 或 128 个资源封包；一个逻辑项目不跨包，单个大项目可超过目标值，总包上限 64 GiB。完整 Offer 请求（含清单、操作及 bundleID）受 64 KiB 限制，过大时在项目边界拆批；单项目仍超限则拒绝。资源直接串接，无 ZIP 路径解压，也不对已压缩照片再压缩。接收方只使用自己生成的磁盘路径，校验文件名、角色槽位唯一性、偏移、尺寸和摘要。

数据帧是 8 字节 offset + 最多 48 KiB 内容，每个检查点窗口固定 16 帧。最多同时发送 8 个窗口（6 MiB），发送、接收与确认重叠。同一窗口的帧使用同一个 request ID，合并发送。接收端只为每个完整窗口或包末尾的短窗口确认一次，回复包含该窗口写完的 offset。输入队列按固定的在途上限有界分配。发送端在一个包内复用已验证的清单和文件句柄，重连或切换包时关闭重开；UI 字节进度最多每 100 ms 发布一次，完成与状态变化立即发布。接收方按清单偏移将帧写入资源文件，每窗口或包末尾在完整写入后更新进程内检查点，再回 ACK。同一 Session 内暂停后按确认过的整包 offset 恢复，截断当前资源未确认的尾部，丢弃之后的未确认资源；临时包不承担跨 App 重启的持久性，因此不逐窗口写 JSON 或 fsync。分块和窗口上限属于固定协议版本。

跨包流水线最多保留 8 个未收到 imported 确认的包。每包 Finish 有两个顺序回复：数据写入资源文件、记录进程内检查点并关闭接收句柄后返回 received，允许发送下一包；Photos 提交、回读校验和索引写入全部完成后才返回 imported。received 不推进项目完成数，也不允许发送端删除该包。发送过程中及时消费已有 imported 确认、更新项目进度并回收临时包；队列满时等待最早一包的 imported，接收端独立限制队列容量。文件接收与 `PeerTransferImportWorker` 使用不同 actor，导入按包串行执行。每个资源文件关闭且末尾进入接收检查点后，接收端按清单偏移后台核验落盘大小和 SHA-256，每条连接同时最多读取一个资源。封包后按原资产顺序使用这些结果。暂停时取消校验并等待读任务退出，继续时按当前 Session 的检查点重新核验。断线结束 Session 后清理其检查点和暂存目录。接收端低空间时等待已有导入队列排空后重新检查，发送端准备包遇到低空间时先等待已发送包提交并回收；仍不足则报空间错误，不在内存累积整个包。

确认暂存数据损坏时，只清除该包的暂存和断点。接收方可在收到全部字节后请求同一 Session 内重传，发送方从已保留的包重发一次。接收方保留后续包，等重传包通过校验再按原顺序导入。重传仍失败时暂停并提示手动继续。

已认证连接的收发复用首页执行互斥与状态；Photos 必须有 readWrite 授权（全量或受限）。差异计算和接收入场共用预检基线，后续只检查有变化的资产。主动下载会为候选中尚未索引的远端源资产请求索引，实际导出直接读取并校验所选资源。授权变化或无法可靠获取变更时重建基线。预检沿用离线优先和全局 iCloud 设置；主动下载复用调用方已完成的预检和执行互斥。完成全部字节后再次核验每个资源，确认 Photos 支持完整资源组合，不允许丢弃 AAE 或降级 Live Photo 等组合。新建资产时保存原文件名、资源类型与创建时间；相册归属、收藏等额外元数据尚未传输。已存在的 fingerprint 候选必须实际离线读取并比较全部 role/slot/hash/size；源创建日期明确时，还需匹配归一化毫秒日期，不能仅凭索引摘要跳过或改写接收端已有日期。Home 月下载和设备图库浏览器按选区、完整资源哈希、大小和已知拍摄时间计算差集。导入桥接在实际写入前再次核对候选。同内容但不同日期的项目分包传输，不在同一包内合并。候选暂时不可读取时可继续寻找其它完整匹配项，但不得直接新建副本；只有明确不存在或资源已验证不同才可跳过。

接收端按发送端封包批量提交 PhotoKit。整包预计需要的空间超出接收端可用空间时，在完整资产之间拆批。每个项目使用独立的 `PHAssetCreationRequest`，实况照片的静态图与配对视频一起提交。Photos 提交后回读核对真实资源，立即写 hash-index；包完成及拆批进度只保留在当前 Session 内存中。Peer 目录在批次回读和写入索引期间暂缓发布这些新资产，批次处理结束后触发目录更新，让已核验的资产数量和大小一同更新。只有整包项目全部完成才返回 imported ACK，发送方核对包末尾 offset 与项目数后删除临时包。

每批新建资产在逐项读取资源前后各批量查询一次 Photos，逐项检查修改时间、资源与哈希，索引时间以最终查询开始为准。PhotoKit 逐块返回资源，接收端累计 SHA-256 与实际字节数，无需创建回读临时文件。

候选核对可以取消。Photos 提交一旦可能发生，取消后继续完成已提交资产的回读与索引，App 执行互斥在收尾后释放。

传输根目录为 Application Support/PeerTransfers，在首次接收或准备发送包时创建并排除系统备份。发送计划、包完成确认和接收检查点由当前 Session 使用的磁盘 actor 持有。包清单校验后复用包 ID，终止连接后清理该 Session 的暂存。上传以 `imported` 确认结束，普通客户端目录继续按一秒限频刷新。互补同步在计算下载差异前等待目录就绪。建立新 Session 时，两端以 PhotoKit 当前可访问的资产和有效资源索引重算差异。已写入图库但尚未建立索引的资产参与预检和比较。图库或资源核验失败时报告本次错误，后续会话重新核对图库。

跨包边界最多保留一个已预导出的资产，供本 Session 下一包复用。每次写入前检查实际可用磁盘空间。

接收预检预留未接收字节、可能新增的 Photos 项目总字节，以及已封包待导入任务的预留和 256 MiB 余量。按批提交时重新检查 Photos 所需空间，通过回读并写入索引的子批在当前 Session 暂停时可以跳过。

认证成功的设备连接交给首页，不中断会话；认证连接的门禁在交接时释放，实际传输由首页持有执行互斥。首页主动月上传在打包前用有效的本地哈希索引和对端当前目录比对资源角色、槽位、内容哈希、大小和已知拍摄时间。确认已存在的项目直接计入完成数，其余项目按 imported ACK 累计。同一 Session 暂停恢复沿用筛选后的发送清单和已提交前缀。画中画汇总整次任务的上传/下载阶段，按冻结的项目数量加权，恢复沿用既有剩余任务进度映射，不使用单包字节比例。完成表示目标图库中已有对应照片。接收端也使用现有首页状态、控制、日志和画中画。

当前传输仅在前台运行，工作期间暂时关闭自动锁屏；进入后台时关闭连接，前台重建会话时校验同一设备身份并按原选区和设置重新计算差异。暂停保持当前 Session，恢复沿用冻结的源 ID 与全局设置；显式开始不同选择时丢弃旧发送计划与临时包。Home 的主动任务、被动接收和被动导出用单一任务来源状态表示；被动任务恢复等待原发起端续传，不启动本机月份上传。主动停止会丢弃发送任务临时文件，但不删除源照片或对端已导入照片；完成后退出执行态保持空闲连接。长时间后台传输与并发双向任务不在此版本范围。

暂停结算与被动重连回调绑定设备、执行租约和控制代；退出、新控制或终态使旧回调失效，完成及失败同步清理临时控制态。执行退出只等待传输与提交相关工作，不等待可能包含当前 RPC 的整条连接关闭。
