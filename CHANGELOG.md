# Changelog

All notable changes to FreeQuantDB are documented in this file.

## [0.2.9] - 2026-12-28

### Architecture & Refactoring
- **Arbitrary-depth Catalog hierarchy & canonical `scope`-only architecture**:
  - Removed fixed 4-level directory limits, generic `frequency` / `active_frequency`, `legacyMarketTuple`, default frequency completion, and `dataset + frequency` dual-parameter lookup across Java backend, Python SDK (`load`, `download`, `sync`, `check`, `subscribe`, `get_schema`, `register_alias`, `plan`), publication (`Publisher.publish`/`aggregate`, `cli/local.py`, `sources.fetch`, `PublicationWriter`/`Release`/`Sources`), CLI, MCP tools, SQLite (`entries`, `active`, and `datasets` atomically migrated to canonical per-scope rows with conflict/count/referential integrity verification and rollback), and frontend.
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
- **SQLite legacy migration**: Atomically rebuilt `entries` and `active` tables on canonical `(scope, day)` preserving all historical rows, magnets, and verified-version `sha256` cache validation.
- **Transient hardlink ctime verification**: Fixed `FileIntegrityValidator` retrying once when only Unix `ctime` changes between before/after file stamps during hardlink cleanup.
- **JSON integer unboxing**: Fixed `PackageEvidenceInspector.jsonInteger` widening `Integer` to `Long` in ternary expressions.
- **Coverage & query fixes**: Fixed `cn/etf/base/1d`, `cn/etf/base/1m`, and `cn/future/base/1m` local data discovery and querying with BT sharing disabled.

### Version Sync
- Updated `pyproject.toml`, `backend/pom.xml`, `python/src/fqdb/__init__.py`, `install.sh`, `ExecutionRouter.FALLBACK_VERSION`, and `UpgradeService` fallback version to `0.2.9`.
