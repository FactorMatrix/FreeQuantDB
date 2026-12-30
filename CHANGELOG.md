# Changelog

All notable changes to FreeQuantDB are documented in this file.

## [0.2.9] - 2026-12-30

### Architecture & Refactoring
- **Arbitrary-depth Catalog hierarchy & canonical `scope`-only architecture**:
  - Removed fixed 4-level directory limits, generic `frequency` / `active_frequency`, `legacyMarketTuple`, default frequency completion, and `dataset + frequency` dual-parameter lookup across Java backend, Python SDK (`load`, `download`, `sync`, `check`, `subscribe`, `get_schema`, `register_alias`, `plan`), publication (`Publisher.publish`/`aggregate`, `cli/local.py`, `sources.fetch`, `PublicationWriter`/`Release`/`Sources`), CLI, MCP tools, SQLite (`PRAGMA user_version = 2` strict `scope`-only schema with safe backup & clean index rebuild for unsupported legacy databases, never touching raw Parquet files, Catalog descriptors, `.btmeta`, or `.fastresume`), and frontend.
  - Eliminated residual legacy internal-state compatibility layers across `SqliteAccess`, `RegistryStorage`, `InventoryStorage`, `InventoryQueryStorage`, `SubscriptionManagement`, `TaskStorage`, `TaskView`, `CalendarCache` (bumped to v2), `CatalogEdits`, `CatalogSelection`, `PublicationMirror`, `ResidentWorkbench`, `MarketDefinitions`, `AuditCoverage`, `SdkRequests`, `ReadPolicy`, `TransferCli`, and Python `Entry`/`Store`/`Dataset`; also removed dead `legacy_rotation`, `legacy_schema_hashes` / `former_minute`, `RootSettings` bool-as-int shim, `LocalPackageAdoption.adoptForSeeding`, `repositories` compatibility re-export, and obsolete `examples/catalog_v5.py`.
  - **Unified public API across Python SDK, CLI, Qlib, MCP, and Provider**:
    - Unified date and selector naming to `start_date`, `end_date`, `instruments`, `scope`, `scopes` across `fqdb.load`, `fqdb.download`, `fqdb.load.qlib`, `fqdb.provider.start/run`, `fqdb.sources.fetch`, MCP `load_market_data`/`download_market_data`, `ProviderRequest`, and CLI (`--scope`, `--instrument`).
    - Removed `factos` across Python SDK, Java `QuerySelection`, and MCP; unified `fields` to preserve contract-declared instrument and time columns (omitted when absent) while preserving exact column projection for Web UI `/api/query`.
    - Refactored `fqdb.load.qlib(scope, start_date=None, end_date=None, ...)` to locate datasets strictly by `scope` and derive instrument/time/frequency metadata from dataset contracts (never inferring from fixed directory depth), and hardened cumulative adjustment factor calculation across missing-price gaps.
    - Separated software upgrade (`fqdb.update()`, `fqdb update [--check|--version|--channel|--wait]`) from catalog refresh (`fqdb.catalog.refresh()`, `fqdb catalog refresh`, standalone Java CLI `catalog refresh`), removing mixed `update --source` and `/api/action/update`.
    - Decoupled `EntryContract` from `RegistryStorage`/`MarketDefinitions` and validated unsupported market-only arguments in `Publisher._publish_generic()`.
  - Replaced `childScopes` with structure-based, recursive, symlink-safe `descendantScopes()` supporting numeric directory segments (e.g. `cn/stock/info/constituent/2000/member`), unified `catalog/labels.json` as a flat global segment-to-label dictionary, and dropped `"frequency"` from generic Catalog descriptors and `Entry`.
  - Consolidated Java contract resolution in `MarketRegistryView` using explicit `market_contract` metadata (never inferring financial logic from `/1d` or `/1m` path segments), supporting arbitrary third-party dataset registration, publishing, BT distribution, and timeless reads without requiring start/end dates.
- **Local data adoption decoupled from BT seeding & strict magnet identity**:
  - Added `modules.storage.service.LocalPackageAdoption` (replacing `ExistingSeeds`) so local Parquet files discovered on disk, SMB shares, or manual copies are verified, cached (including descriptor `sha256` verification), and registered into SQLite `active` independently of BT sharing state.
  - Eliminated `sha256[:40]` BT `info_hash` forgery: non-BT SHA-256-only packages store `info_hash = null`, `torrent_format = null`, and `local_hash = "sha256-<64-hex>"`, while verified BT packages preserve their real BT v1 `info_hash` and `.btmeta` even if a catalog descriptor omits `magnet`.
- **Backend modularization & boundary enforcement**:
  - Added `modules.validation` (`FileIntegrityValidator`, `ValidationModels`, `ValidationInventoryLookup` SPI) consolidating file integrity, SHA256, magnet, and Parquet verification into a single path.
  - Generalized `JobScheduler` with Spring-registered `JobHandler` / `JobContext` plugins (`TransferPrepareJobHandler`, `PublicationVerifyJobHandler`, `CatalogRefreshJobHandler`) and `ProgressReporter` callback support.
  - Introduced `modules.storage.api` and `modules.download.api` to eliminate all cross-module repository imports.
  - Relocated EasyTier (25 main + 7 test classes) from `modules.easytier.service` to `infrastructure.easytier` with `OverlayCatalogPort` / `CatalogOverlayAdapter`.
  - Decomposed `TorrentSession` (`TorrentStatusView`, `TorrentPeerInspector`) and `ResidentWorkbench` (`WorkbenchCatalogOps`, `WorkbenchExecutionOps`), and introduced typed `TaskModels` records in `TaskStorage`.
  - Moved `CatalogEdits`, `CatalogMirrorSync`, `CatalogSources` to `modules.catalog`; `MarketAudit`, `AuditRepair`, `MaintenancePlan`, `PackagePlan` to `modules.maintenance`; `TransferWorker` to `modules.transfer`; `MarketParquet`/`ArrowMarketOutput` to `infrastructure.parquet`.
  - Added zero-round-trip `X-FQDB-Protocol-Version` response header handshake alongside `/api/health` `protocol_version`.
  - Expanded `ArchitectureTest` to enforce 9 automated `jdeps` module-boundary rules with zero violations.

### Features
- **P2P sharing & upload-limit policy optimization**:
  - Updated fresh-install client defaults to enable background P2P sharing (`auto_seed = true`) with unlimited upload (`upload_limit = 0`, no seeding time or share-ratio caps); existing user-saved upload limits and paused sharing preferences are preserved untouched.
  - Explicitly disabled libtorrent `share_ratio_limit`, `seed_time_ratio_limit`, and `seed_time_limit` throttling in `TorrentSessionSettings`, and triggered immediate seed rescan after startup local package adoption.
  - Unified rate-limit configuration (`upload_limit` / `download_limit` in bytes/sec, `0` = unlimited) across Web UI, Python CLI (`fqdb settings --upload-limit`), standalone Java CLI (`fqdb settings --upload-limit`), and Python SDK (`fqdb.settings(...)`), so official seeders and clients share one identical mechanism (recommended official seeder deployment cap: 5–10 MB/s via configuration, never hardcoded).
  - Restored the concise BT sharing notice in `transfer-settings.js` (removed the verbose default-sharing onboarding banner).
- **Binance crypto Catalog placeholders**: Added 13 placeholder datasets under `catalog/crypto/binance/` (`spot`: 5, `future`: 8) covering `base`, `quote`, `mark_price`, `funding_rate`, and `info/event` (using schema v6), along with README documentation.
- **Complete data-local SSH execution & reliability**:
  - Unified 14 heavy IO operations (`catalog.scan`, `catalog.prepare_sync`, `catalog.apply_batch`, `package.adopt_batch`, `storage.aggregate_batch`, `storage.concatenate`, `storage.remove_batch`, `seeding.stat_batch`, `package.verify_hashes`, `publication.verify_batch`, `torrent.create_batch`, `file.digest_batch`, `quality.inspect_batch`, `query.instruments_batch`) under `ExecutionRouter` + `DataLocalWorker` with pure-Java `SinglePassTorrentHash`, `ParquetConcatenator`, automatic local-filesystem bypass (avoiding loopback SSH), GitHub Release cross-arch Worker JAR publishing (`fqdb-core-<version>-linux-{x86_64,aarch64}.jar` + `release.json`), and automatic SHA-256-verified cross-arch Worker download & caching in `SshExecutor.installWorker()`.
  - Added a shared daemon watchdog timeout in `SshExecutor` covering `execute()`, `installWorker()`, and `runSimpleShell()`, and hardened `ExecutionRouter` / `ExecutionConfig` to fail closed on unreadable/corrupt `.state/config.json` or unknown `execution_mode`.
- **Fast catalog refresh & 8-stage monotonic progress bar**:
  - Offloaded `catalog.prepare_sync` (parallel SHA-256 + `sync.json` / retire metadata) and `catalog.apply_batch` (recoverable `CatalogTransactions`) to the data host, moved ephemeral `mirror-*` staging from SMB to local OS temp (`fqdb-mirror-*`), and routed `catalog.scan` under the existing writer lock (3588 end-to-end sync dropped from `141.41s` to `13.18s`).
  - Added 8-stage strictly monotonic progress reporting with failing-step/file diagnostics in `catalog-refresh.js`, and stopped displaying the `手工隐藏` count in the completion banner.
- **Dictionary-page Parquet instrument lookup & caching**:
  - Updated `DescriptorReadService.extractDistinctInstruments` to read Parquet dictionary pages when `numNulls == 0` and all pages are dictionary-encoded (with min/max shortcut and streaming fallback), cached per package in `.state/catalog/instruments/` and per scope in `WorkbenchQueries` LRU memory cache (3588 warm responses dropped from `>20s` timeout/OOM to `2.7–3.6s`).
  - Tracked `incomplete_files` so any unreadable/failed package prevents poisoning the in-memory scope cache while preserving per-file caches for healthy packages.
- **Local verification UX**: Added split-button dropdown with `全选数据集` + per-dataset checkboxes and granularity checkboxes (`日/月/年/其他`, defaulted to all checked), live progress bar, and `day → other → month → year` verification order.
- **Lossless local archive auto-aggregation**: Added Java RowGroup archive aggregation (day → month → year, zero-byte download on official hash match, automatic fallback download on mismatch, and redundant child cleanup).
- **Upgrade workflow & 1-hour gateway login TTL**: Added version update detection, helper orchestration, and owner-scoped `ttl_seconds` support (up to 3600s) for `gateway_open`.
- **Dashboard & coverage UX**: Added coverage pagination, single-row hover pin color picker, batch actions on subscriptions/datasets, and lazy-loaded download peer board.

### Bug Fixes
- **CI / CLI `plan` regression**: Fixed `TransferCli.execute()` rejecting `plan`/`download`/`sync` requests that supply canonical `scope` without legacy `dataset`.
- **Startup recovery ordering**: Fixed `ResidentService` startup lifecycle so uncommitted transaction recovery completes before background local adoption and transfer/seeding restoration run.
- **Read-only side effects**: Eliminated `upgrade-cache.json` writes during ordinary catalog/status queries and removed write-side adoption from read-only `LocalRangePlan.plan()`.
- **CI / `provider_stop` response contract**: Fixed `ResidentWorkbench.providerView()` omitting `transfers` (switched to `runtimeView(true)`) so `provider_start`/`provider_stop` callers reliably observe stopped transfers.
- **CI / bundled runtime fixture**: Added canonical `scope` to synthetic entry fixture in `scripts/check_bundled_runtime.py`.
- **SQLite schema versioning & safe index rebuild**: Added explicit `PRAGMA user_version = 2` validation on `index.sqlite3`; incompatible pre-v2 internal databases are backed up to `index.sqlite3.legacy-*.bak` and rebuilt cleanly while preserving raw Parquet data, Catalog descriptors, `.btmeta`, and `.fastresume` for automatic re-indexing and seeding recovery.
- **Transient hardlink ctime verification**: Fixed `FileIntegrityValidator` retrying once when only Unix `ctime` changes between before/after file stamps during hardlink cleanup, and updated `ParquetAccess.Stamp.sameContent()` + `MarketFileQualityService` to ignore hardlink-induced `ctime`-only bumps while strictly checking `(fileKey, size, lastModifiedTime)`.
- **JSON integer unboxing**: Fixed `PackageEvidenceInspector.jsonInteger` widening `Integer` to `Long` in ternary expressions.
- **SMB3 / ext4 100 ns `mtime` parity**: Unified `LocalFileEvidence.sameMtime` (`< 100 ns`) across `DescriptorReadService`, `RangeEvidence`, `LocalRangePlan`, `query.py`, and cross-device `.state/catalog/inspections` fingerprints (deduplicating `CalendarEvidence.savedInspection`).
- **Catalog labels fallback**: Fixed `LocalCatalogFiles` falling back to `catalog/labels.json` when a primary sync record has empty `catalog_labels`, keeping third-party sources isolated.
- **Coverage & query fixes**: Fixed `cn/etf/base/1d`, `cn/etf/base/1m`, and `cn/future/base/1m` local data discovery and querying with BT sharing disabled.

### Version Sync & Build
- Consolidated version metadata into `backend/src/main/resources/fqdb-build.properties` + `BuildMetadata.java` via Maven resource filtering (`0.2.9`), extracted `setup.py` build logic into `scripts/build_backend.py`, added `tests/test_version_consistency.py`, and added layered pytest markers in `pyproject.toml`.
