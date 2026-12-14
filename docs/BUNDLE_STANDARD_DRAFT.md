# 封档历史周期 Hybrid 合包规范（草案 / M5 触发前暂不实现）

> **状态**：设计草案（仅定义目录与文件契约，**暂不编写实现代码**）。  
> **触发条件**：仅当单节点常驻做种数**超过约 3–5 万个**，或全量冷启动耗时 / 常驻内存明显超出门禁（见 [数据共享标准](DATA_SHARING_STANDARD.md#规模化-bt-分发与作用域会合)）时启动实施。

---

## 1. 收录范围与封档前置条件

- **仅收录已彻底封档的冷周期**：只打包已封档且不再按日/月追加修订的历史完整周期（典型为按 `dataset/frequency` 归档的已封档历史年包，如 `2005`–`2024`；也可打包早期完整冻结历史区间）。
- **禁止纳入活跃周期**：当年仍在日更、月包尚未封月、或仍可能被修订的近期包，必须保持**单文件纯 v1 种子**，通过范围会合点与热集合分发。
- **修订语义**：由于 BT v1/v2 任一文件字节变化都会改变整颗合包 `info_hash`，若极少情况下某封档年包事后勘误，须生成新的合包版本并将旧版合包标记为替代，已单独持有的单包可按原单包/新合包各自核验。

---

## 2. 种子格式：BitTorrent v2 Hybrid（BEP 52）

合包统一使用 **BEP 52 Hybrid（v1 + v2 兼容）**，不使用 `V2_ONLY`：

1. **按文件边界对齐，不跨文件共享分片**：按 BEP 52 规范在非末尾文件之后插入虚拟 `pad` 文件（`attr = "p"`），使每个实体的 `.parquet` 文件在 v1 分片视图下严格对齐到 `piece length` 边界；libtorrent 不会真实下载 pad 字节。
2. **每文件独立密码学身份**：每个实体文件都拥有独立的 **v2 Merkle `pieces root`（32 字节 / 64 位小写十六进制）**，可单独校验完整性，无相邻文件污染。
3. **平滑兼容现有生态**：保留 `v1 info_hash`（40 位 hex），旧版 FQDB 客户端与普通公网 v1 BT/DHT 客户端均可识别并连接同一个合包 swarm；同时内部可优先使用 `info_hash_v2` / `pieces root` 对齐。
4. **piece length 选择**：封档年包建议 `256 KiB`～`1 MiB`，兼顾合包元数据大小（控制 `.torrent` 小于 `TorrentValidation.MAX_METADATA`）与按需拉取精度。

---

## 3. 目录字段扩展草案（`catalog` 包描述）

单包描述现有必填字段保持不变；仅在包被纳入某封档合包时，于单包条目中**可选**附带 `bundle` 引用，并在数据集目录（或 `bundles/` 索引）登记合包描述：

### 3.1 合包条目字段（Dataset / Bundle 索引）

| 字段 | 类型 | 说明 |
|---|---|---|
| `bundle_id` | string | 合包唯一标识（如 `cn/stock/base/1d/archive-2005-2024`） |
| `format` | string | 固定为 `"hybrid"`（BEP 52 v1+v2 hybrid） |
| `info_hash` | string | 合包 v1 `info_hash`（40 位小写十六进制） |
| `info_hash_v2` | string | 合包 v2 `info_hash`（64 位小写十六进制） |
| `magnet` | string | 含 `urn:btih:` 与 `urn:btmh:1220...` 的混合磁力链接 |
| `piece_length` | integer | 分片大小（字节，2 的幂） |
| `sealed_through` | string | 收录截止周期（例如 `"2024"`），仅已封档冷周期 |
| `files_count` | integer | 实体文件数量（不含 BEP 52 pad 文件） |

### 3.2 单包条目新增可选字段（Package 描述）

| 字段 | 类型 | 说明 |
|---|---|---|
| `bundle` | string | 所属 `bundle_id`（可缺省；缺省表示仅独立单包） |
| `file_index` | integer | 该文件在合包 `files()` 实体文件序（或路径 `path`）中的唯一位置 |
| `v2_pieces_root` | string | 该单文件独立的 BEP 52 Merkle `pieces root`（64 位小写十六进制），用于单包与合包之间的等价验真 |
| `file_sha256` | string | 现有整文件 SHA-256（单包与合包共用同一文件完整性锚点） |

---

## 4. 按需下载与部分做种（Partial Seeding）规则

1. **两个独立的 swarm，同一份不可变文件**：
   - 独立单包的 `info_hash` 与合包的 `info_hash` / `info_hash_v2` 相互独立。
2. **下载端按需勾选**：
   - 下载方若从合包拉取单个或少量年份文件，加载合包后将其余文件优先级设为 `IGNORE`（`0`），仅将目标 `file_index` 设为 `FOUR`；下载完成并同时通过 `v2_pieces_root` 与 `file_sha256` 校验后，照常交付本地读数使用。
3. **仅持有单文件的节点也可以向合包做种**：
   - 节点即使只有其中某几年（或通过单包/本地历史盘已有对应文件），只要本地文件的 `file_sha256` / `v2_pieces_root` 与合包中该 `file_index` 匹配，就可以将合包以 **仅勾选已有 `file_index`（其余设 `0`）** 的方式挂入静默队列，作为 **partial seed（部分做种方）** 向合包 swarm 上传这些已有分片，避免数据源在单包与合包两个 swarm 之间割裂。
