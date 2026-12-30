---
name: fqdb
description: Use when inspecting, querying, downloading, or managing local FreeQuantDB quantitative market datasets, Parquet packages, schemas, or catalogs via MCP tools, Python SDK (`fqdb`), or the `fqdb` CLI.
---

# FreeQuantDB Agent Skill

FreeQuantDB is a local-first quantitative market data store built on Parquet packages, an embedded Java core (`fqdb-core`), and BitTorrent distribution.

## Core Principles

1. **Offline-first reads**: Always inspect `status`, `list_datasets`, `dataset_schema`, `catalog_entries`, and `load_market_data` with `auto_download=False` first so exploratory queries never trigger unexpected multi-GB BitTorrent downloads.
2. **Explicit downloads only**: Only call `download_market_data`, `refresh_catalog`, or `load_market_data(..., auto_download=True)` when the user explicitly wants to sync catalog metadata or fetch missing ranges.
3. **Honor data roots**: Pass explicit `data_dir` (or `-d / --data-dir` / `FQDB_DATA_DIR`) whenever operating on a non-default data directory such as a production or project store. Never leak credentials, private sources, or `.state/` secret files.
4. **Java-delegated core**: Data validation, schema normalization, Parquet filtering/reading, and BitTorrent state are owned by the bundled Java backend (`fqdb-core`). Prefer `fqdb` SDK/CLI/MCP calls over ad-hoc manual edits under `data/`, `catalog/`, or `.state/`.

## Built-in Market Datasets

- `cn/stock/base/1d`, `cn/stock/base/1m` — A-share daily & 1-minute OHLCV (`1d` includes `prev_close`, `limit_up`, `limit_down`)
- `cn/etf/base/1d`, `cn/etf/base/1m` — ETF daily & 1-minute OHLCV (`1m` includes `iopv`)
- `cn/lof/base/1d`, `cn/lof/base/1m` — LOF daily & 1-minute OHLCV
- `cn/index/base/1d`, `cn/index/base/1m` — Index daily & 1-minute OHLCV (codes may use `.INDX` or exchange suffixes)
- `cn/future/base/1d`, `cn/future/base/1m` — Futures daily & 1-minute OHLCV (`1d` includes `settlement`, `prev_settlement`, `open_interest`, `limit_up`, `limit_down`)
- `cn/stock/info/event`, `cn/stock/info/industry`, `cn/stock/info/dragon_tiger` — Corporate events (`instrument`, `date`, `events`), industry classifications, and dragon-tiger board records
- `cn/stock/finance/statement` — Financial statements

## Quick Workflows

### MCP Server (stdio)

Run the built-in MCP server for Claude Code, Codex, Cursor, or Antigravity:

```bash
fqdb mcp
fqdb mcp -d /path/to/data-root
```

Key MCP tools:
- `status` — inspect local root, service state, and dataset/entry counts without starting a worker
- `list_datasets` — list available canonical dataset scopes
- `dataset_schema` — inspect fields, types, and catalog contract metadata for a canonical `scope`
- `catalog_entries` — query local catalog package ranges (`scope`, `start_date`, `end_date`)
- `load_market_data` — query dataset rows by canonical `scope`, `start_date`, `end_date`, `instruments`, `fields` (`auto_download=False` default, bounded `limit`)
- `download_market_data` — fetch missing published packages for a canonical `scope` and inclusive `start_date`/`end_date` range
- `refresh_catalog` — sync catalog descriptors from configured source

### Python SDK

```python
import fqdb

# Offline read of verified local Parquet packages (fields keeps contract instrument/time columns)
df = fqdb.load(
    "cn/etf/base/1m",
    start_date="2026-12-01",
    end_date="2026-12-04",
    instruments="510050.SH",
    fields=["close", "volume", "iopv"],
    auto_download=False,
)

# Inspect datasets and schema by canonical scope
names = fqdb.query.list_datasets()
schema = fqdb.get_schema("cn/stock/base/1d")

# Explicit range download, catalog refresh, subscription, and Qlib export
fqdb.download("cn/stock/base/1d", start_date="2026-01-01", end_date="2026-12-11")
fqdb.catalog.refresh()
fqdb.subscribe("cn/stock/base/1d", download=True)
fqdb.load.qlib("cn/stock/base/1d", "2020-01-01", "2025-12-31", output_dir="./qlib_data")

# Scoped P2P sharing and software version check
fqdb.provider.start(scopes=["cn/stock/base/1d"], upload_limit=0)
fqdb.update(check=True)
```

### CLI Commands

```bash
fqdb status [-d ROOT]
fqdb datasets [-d ROOT]
fqdb catalog list [-d ROOT]
fqdb catalog scan [-d ROOT]
fqdb catalog refresh [-d ROOT]
fqdb download cn/stock/base/1d --start-date 2026-01-01 --end-date 2026-12-11 [-d ROOT]
fqdb subscribe cn/stock/base/1d --download [-d ROOT]
fqdb provider start --scope cn/stock/base/1d [-d ROOT]
fqdb update --check [-d ROOT]
fqdb gateway [-d ROOT]
fqdb skill --install ~/.agents/skills
```
