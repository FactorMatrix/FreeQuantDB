# FreeQuantDB Test Suite Organization

`tests/` is organized by automated pytest markers assigned in [`conftest.py`](conftest.py) and registered in [`pyproject.toml`](../pyproject.toml) so developers and CI can filter fast unit tests from heavier integration, BitTorrent E2E, and Playwright browser tests without breaking shared helper imports or workflow targets.

| Marker | Scope | Run Command |
| --- | --- | --- |
| `unit` | Fast isolated contract, catalog, query, schema, version, and packaging checks | `pytest -m unit` |
| `integration` | Resident Java service, HTTP API, SQLite, subscriptions, MCP, and workbench tests | `pytest -m integration` |
| `e2e` | Multi-node BitTorrent, provider seeding, and EasyTier end-to-end tests | `pytest -m e2e` |
| `browser` | Playwright Chromium workbench UI workflows (`browser_*.py`) | `pytest -m browser` |
| `java` | Standalone Java JAR and CLI invocation tests (`test_java_*.py`) | `pytest -m java` |

Example fast local check (skip Playwright & live BT E2E):

```bash
pytest -m "not browser and not e2e"
```
