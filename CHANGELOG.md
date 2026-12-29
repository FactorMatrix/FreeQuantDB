# Changelog

All notable changes to FreeQuantDB are documented in this file.

## [0.2.9] - 2026-12-28

### Architecture & Refactoring
- **Arbitrary-depth Catalog hierarchy & canonical `scope`-only architecture**:
  - Removed fixed 4-level directory limits, generic `frequency` / `active_frequency`, `legacyMarketTuple`, default frequency completion, and `dataset + frequency` dual-parameter lookup across Java backend, Python SDK (`load`, `download`, `sync`, `check`, `subscribe`, `get_schema`, `register_alias`, `plan`), publication (`Publisher.publish`/`aggregate`, `cli/local.py`, `sources.fetch`, `PublicationWriter`/`Release`/`Sources`), CLI, MCP tools, SQLite (`PRAGMA user_version = 2` strict `scope`-only schema with safe backup & clean index rebuild for unsupported legacy databases, never touching raw Parquet files, Catalog descriptors, `.btmeta`, or `.fastresume`), and frontend.
  - Eliminated residual legacy internal-state compatibility layers across `SqliteAccess`, `RegistryStorage`, `InventoryStorage`, `InventoryQueryStorage`, `SubscriptionManagement`, `TaskStorage`, `TaskView`, `CalendarCache` (bumped to v2), `CatalogEdits`, `CatalogSelection`, `PublicationMirror`, `ResidentWorkbench`, `MarketDefinitions`, `AuditCoverage`, `SdkRequests`, `ReadPolicy`, `TransferCli`, and Python `Entry`/`Store`/`Dataset`.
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
  - Generalized `JobScheduler` with Spring-registered `JobHandler` / `JobContext` plugins (`TransferPrepareJobHandler`, `PublicationVerifyJobHandler`, `CatalogRefreshJobHandler`).
  - Introduced `modules.storage.api` and `modules.download.api` to eliminate all cross-module repository imports.
  - Moved `CatalogEdits`, `CatalogMirrorSync`, `CatalogSources` to `modules.catalog`; `MarketAudit`, `AuditRepair`, `MaintenancePlan`, `PackagePlan` to `modules.maintenance`; `TransferWorker` to `modules.transfer`; `MarketParquet`/`ArrowMarketOutput` to `infrastructure.parquet`.
  - Expanded `ArchitectureTest` to enforce 9 automated `jdeps` module-boundary rules with zero violations.

### Features
- **P2P sharing & upload-limit policy optimization**:
  - Updated fresh-install client defaults to enable background P2P sharing (`auto_seed = true`) with unlimited upload (`upload_limit = 0`, no seeding time or share-ratio caps); existing user-saved upload limits and paused sharing preferences are preserved untouched.
  - Explicitly disabled libtorrent `share_ratio_limit`, `seed_time_ratio_limit`, and `seed_time_limit` throttling in `TorrentSessionSettings`, and triggered immediate seed rescan after startup local package adoption.
  - Unified rate-limit configuration (`upload_limit` / `download_limit` in bytes/sec, `0` = unlimited) across Web UI, Python CLI (`fqdb settings --upload-limit`), standalone Java CLI (`fqdb settings --upload-limit`), and Python SDK (`fqdb.settings(...)`), so official seeders and clients share one identical mechanism (recommended official seeder deployment cap: 5–10 MB/s via configuration, never hardcoded).
  - Added a dismissible first-use Web UI sharing notice and fresh Docker install notice explaining background P2P sharing and upload bandwidth usage without adding extra settings keys or background polling.
- **Binance crypto Catalog placeholders**: Added 13 placeholder datasets under `catalog/crypto/binance/` (`spot`: 5, `future`: 8) covering `base`, `quote`, `mark_price`, `funding_rate`, and `info/event` (using schema v6), along with README documentation.
- **SSH data-local execution**: Added `execution_mode` (`local` / `ssh`) routing and worker support for offloading heavy file scans/hashing/torrent operations from SMB mounts to storage hosts.
- **Upgrade workflow & 1-hour gateway login TTL**: Added version update detection, helper orchestration, and owner-scoped `ttl_seconds` support (up to 3600s) for `gateway_open`.
- **Dashboard & coverage UX**: Added coverage pagination, single-row hover pin color picker, batch actions on subscriptions/datasets, and lazy-loaded download peer board.

### Bug Fixes
- **CI / CLI `plan` regression**: Fixed `TransferCli.execute()` rejecting `plan`/`download`/`sync` requests that supply canonical `scope` without legacy `dataset`.
- **Startup recovery ordering**: Fixed `ResidentService` startup lifecycle so uncommitted transaction recovery completes before background local adoption and transfer/seeding restoration run.
- **Read-only side effects**: Eliminated `upgrade-cache.json` writes during ordinary catalog/status queries and removed write-side adoption from read-only `LocalRangePlan.plan()`.
- **CI / `provider_stop` response contract**: Fixed `ResidentWorkbench.providerView()` omitting `transfers` (switched to `runtimeView(true)`) so `provider_start`/`provider_stop` callers reliably observe stopped transfers.
- **CI / bundled runtime fixture**: Added canonical `scope` to synthetic entry fixture in `scripts/check_bundled_runtime.py`.
- **SQLite schema versioning & safe index rebuild**: Added explicit `PRAGMA user_version = 2` validation on `index.sqlite3`; incompatible pre-v2 internal databases are backed up to `index.sqlite3.legacy-*.bak` and rebuilt cleanly while preserving raw Parquet data, Catalog descriptors, `.btmeta`, and `.fastresume` for automatic re-indexing and seeding recovery.
- **Transient hardlink ctime verification**: Fixed `FileIntegrityValidator` retrying once when only Unix `ctime` changes between before/after file stamps during hardlink cleanup.
- **JSON integer unboxing**: Fixed `PackageEvidenceInspector.jsonInteger` widening `Integer` to `Long` in ternary expressions.
- **Coverage & query fixes**: Fixed `cn/etf/base/1d`, `cn/etf/base/1m`, and `cn/future/base/1m` local data discovery and querying with BT sharing disabled.

### Version Sync
- Updated `pyproject.toml`, `backend/pom.xml`, `python/src/fqdb/__init__.py`, `install.sh`, `ExecutionRouter.FALLBACK_VERSION`, and `UpgradeService` fallback version to `0.2.9`.
