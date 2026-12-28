# Changelog

All notable changes to FreeQuantDB are documented in this file.

## [0.2.9] - 2026-12-28

### Architecture & Refactoring
- **Arbitrary-depth Catalog hierarchy & canonical `scope` identity**: Removed fixed 4-level directory limits and `dataset + frequency` identity derivation across Java backend, Python SDK, CLI, SQLite, and frontend; unified `catalog/labels.json` as a flat global segment-to-label dictionary.
- **Local data adoption decoupled from BT seeding**: Added `modules.storage.service.LocalPackageAdoption` (replacing `ExistingSeeds`) so local Parquet files discovered on disk, SMB shares, or manual copies are verified, cached (including descriptor `sha256` verification), and registered into SQLite `active` independently of BT sharing state.
- **Backend modularization & boundary enforcement**:
  - Added `modules.validation` (`FileIntegrityValidator`, `ValidationModels`, `ValidationInventoryLookup` SPI) consolidating file integrity, SHA256, magnet, and Parquet verification into a single path.
  - Generalized `JobScheduler` with Spring-registered `JobHandler` / `JobContext` plugins (`TransferPrepareJobHandler`, `PublicationVerifyJobHandler`, `CatalogRefreshJobHandler`).
  - Introduced `modules.storage.api` and `modules.download.api` to eliminate all cross-module repository imports.
  - Moved `CatalogEdits`, `CatalogMirrorSync`, `CatalogSources` to `modules.catalog`; `MarketAudit`, `AuditRepair`, `MaintenancePlan`, `PackagePlan` to `modules.maintenance`; `TransferWorker` to `modules.transfer`; `MarketParquet`/`ArrowMarketOutput` to `infrastructure.parquet`.
  - Expanded `ArchitectureTest` to enforce 9 automated `jdeps` module-boundary rules with zero violations.
- **Optional dataset keys**: Supported datasets without `instrument_column`, `time_column`, or `frequency` in `WorkbenchQueries`, `SdkMarket`, and `DescriptorReadService`.

### Features
- **Binance crypto Catalog placeholders**: Added 13 placeholder datasets under `catalog/crypto/binance/` (`spot`: 5, `future`: 8) covering `base`, `quote`, `mark_price`, `funding_rate`, and `info/event` (using schema v6), along with README documentation.
- **SSH data-local execution**: Added `execution_mode` (`local` / `ssh`) routing and worker support for offloading heavy file scans/hashing/torrent operations from SMB mounts to storage hosts.
- **Upgrade workflow & 1-hour gateway login TTL**: Added version update detection, helper orchestration, and owner-scoped `ttl_seconds` support (up to 3600s) for `gateway_open`.
- **Dashboard & coverage UX**: Added coverage pagination, single-row hover pin color picker, batch actions on subscriptions/datasets, and lazy-loaded download peer board.

### Bug Fixes
- **CI / CLI `plan` regression**: Fixed `TransferCli.execute()` rejecting `plan`/`download`/`sync` requests that supply canonical `scope` without legacy `dataset`.
- **CI / SDK default frequency regression**: Fixed `SdkMarket.run()` failing with `Frequency not declared in dataset:` when querying a 3-segment dataset without an explicit frequency; now resolves the dataset's `active_frequency` or first declared frequency via `MarketDefinitions.schemaFrequency()`.
- **CI / `provider_stop` response contract**: Fixed `ResidentWorkbench.providerView()` omitting `transfers` (switched to `runtimeView(true)`) so `provider_start`/`provider_stop` callers reliably observe stopped transfers.
- **CI / bundled runtime fixture**: Added canonical `scope` to synthetic entry fixture in `scripts/check_bundled_runtime.py`.
- **SQLite legacy migration**: Backfilled `$.scope` into `entries.body` during legacy migration and added `verified_versions.sha256` cache validation so descriptor hash changes invalidate stale caches.
- **JSON integer unboxing**: Fixed `PackageEvidenceInspector.jsonInteger` widening `Integer` to `Long` in ternary expressions.
- **Coverage & query fixes**: Fixed `cn/etf/base/1d`, `cn/etf/base/1m`, and `cn/future/base/1m` local data discovery and querying with BT sharing disabled.

### Version Sync
- Updated `pyproject.toml`, `backend/pom.xml`, `python/src/fqdb/__init__.py`, `install.sh`, `ExecutionRouter.FALLBACK_VERSION`, and `UpgradeService` fallback version to `0.2.9`.
