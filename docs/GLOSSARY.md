# FreeQuantDB 术语表（Glossary）

本文为 FreeQuantDB 全系统（Catalog 协议、Java 后端、Python SDK、CLI、MCP、Web 工作台及文档）的权威核心术语定义。

## 核心数据与目录概念

| 术语 | 英文 / 字段名 | 权威定义 | 示例 |
| --- | --- | --- | --- |
| **数据范围（数据集路径）** | `scope` | 数据集的**唯一身份标识**，为 `catalog/` 下相对目录路径，支持任意合理层级（1 级至多级），不使用固定段数，也不再由 `dataset + frequency` 拼接推导。 | `cn/stock/base/1d`、`cn/stock/info/event`、`crypto/binance/spot/base/1m`、`crypto/binance/future/funding_rate`、`custom/macro/gdp` |
| **数据集索引** | `dataset index` (`index.json`) | 位于 `catalog/<scope>/index.json` 的数据集契约描述文件，声明字段列表、类型、可选 `instrument_column`、可选 `time_column`、`provided_range`、`period_states` 等。有合法数据集 `index.json` 的目录即为独立数据集边界。 | `catalog/cn/stock/base/1m/index.json` |
| **公开根索引** | `root index` (`catalog/index.json`) | 目录源入口清单，列出本次公开发布的所有数据集索引和包说明路径。 | `catalog/index.json` |
| **名称映射字典** | `labels.json` | 目录根目录的扁平展示字典，按 `/` 拆解节点后逐段精确匹配，仅用于前端展示，不改变 `scope`、路径、API 参数或磁力身份；不同目录源彼此隔离。 | `{"cn": "中国", "stock": "股票", "1d": "日K"}` |
| **数据包** | `package` | 单个自然周期的不可变 Parquet 数据文件及其元数据单元，路径位于 `data/<scope>/<period_path>.parquet`。 | `data/cn/stock/base/1d/2025/2025.parquet` |
| **包说明（包描述文件）** | `descriptor` (`*.parquet.json`) | 位于 `catalog/<scope>/.../*.parquet.json` 的 JSON 文件，记录该包的真实文件大小、SHA-256、BT 磁力链接、`info_hash`、`start_date`/`end_date`、`daily_rows`、`rows` 等事实。 | `catalog/cn/stock/base/1d/2025/2025.parquet.json` |
| **目录条目** | `entry` | 内部与 SQLite `entries` 表中登记的一条具体包版本记录，以 `info_hash`（或无磁力本地包的 `local_hash`）为存储身份，包含 `scope`、`period`、校验值与来源事实。 | SQLite `entries` 表中的一行记录 |
| **清单 / 契约** | `manifest` | 面向校验与解析的规范化元数据对象（如 `CatalogManifest` 解析后的数据集/包结构，或 `EntryContract` 中的丰富/稀疏包清单）。 | `CatalogManifest`、`EntryContract` |
| **分包周期 / 粒度** | `period` / `granularity` | 数据包覆盖的自然时间周期：`day`（`YYYYMMDD`）、`month`（`YYYYMM`）、`year`（`YYYY`）或 `other`。**与数据记录频率完全无关**——例如股票分钟数据封成年包后，粒度为 `year`，但每行仍是分钟记录。 | `2025`（年包）、`202612`（月包）、`20261228`（日包） |
| **归档聚合** | `archive aggregation` | 在本地将完整覆盖某月/某年的已验证日包/月包，通过 Java RowGroup 无损拼接为与官方字节级一致的月包/年包，并复用原磁力做种、自动清理被完全覆盖的旧子包。 | 日包 → 月包 → 年包（单向） |

## 关于 `/1d`、`/1m` 与 `frequency` 的权威说明

1. **通用框架不设 `frequency` 字段**：自 0.2.9 起，通用 Catalog 协议、SQLite 表结构、API、Python SDK、CLI、MCP 及订阅/下载/验收流程**已彻底移除独立的 `frequency` 字段、默认频率补齐和 `dataset + frequency` 拼接逻辑**。
2. **`/1d`、`/1m` 仅是普通路径节点**：对于通用核心而言，`cn/stock/base/1d`、`cn/stock/base/1m`、`crypto/binance/future/funding_rate` 与 `custom/macro/gdp` 完全等价，均是普通 `scope` 字符串；不能通过 `scope` 最后一段推断记录频率或分区规则。
3. **可选专业市场规则边界**：只有 `modules/market`（内置中国行情校验、复权、夜盘交易日归属及 `get_price` / Qlib 导出桥接）会对已登记的内置行情 `scope` 理解日线/分钟线业务语义。第三方任意自定义数据集不经过内置行情规则，完全由自身 `index.json` 契约驱动。

## 本地运行态与分布式执行术语

| 术语 | 英文 / 字段名 | 权威定义 |
| --- | --- | --- |
| **数据根目录** | `data_dir` / `root` | 包含 `catalog/`、`data/` 和 `.state/` 的独立数据根，由 `.state/root-id.json` 唯一标识。 |
| **本地验收索引** | `active` (SQLite `index.sqlite3`) | 记录本机已校验通过并原子安装到 `.state/history/<hash>/` 的可信包索引。SQLite 仅作可重建运行态索引，与 BT 共享开关解耦。 |
| **做种 / 主服务节点** | Seeding / Main Service Node | 运行常驻 FQDB 主服务、管理 SQLite 索引、任务调度、Web 工作台及 BT 做种/Peer 连接的机器（例如 RK3588）。 |
| **数据执行节点** | Data Execution Node (`DataLocalWorker`) | 实际持有数据物理磁盘的机器（例如通过 SMB 共享数据的存储主机）。当主服务通过 SMB/CIFS 挂载数据目录并启用 `execution_mode = "ssh"` 时，14 类重磁盘 IO 任务（目录扫描、目录比对/事务写入、单遍哈希/BT 校验、本地验收、归档拼接、种子生成、旧包清理、质量检查、标的字典提取）下沉到该节点的轻量 Worker 本地执行；若进程本就运行在数据所在物理文件系统上，系统自动本地直跑，不走回环 SSH。 |
| **协议版本** | `protocol_version` | Python SDK 与 Java 常驻服务 / Worker 之间的管理协议版本号（通过 `X-FQDB-Protocol-Version` 响应头与 `/api/health` 握手校验），防止跨版本混跑导致隐性协议错误。 |
