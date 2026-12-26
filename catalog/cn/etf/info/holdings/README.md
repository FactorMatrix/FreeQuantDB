# ETF 实际持仓数量与市值（`cn/etf/info/holdings`）

本数据集采用 Catalog v6 协议、`kind: "event"`，复用三列 Parquet 通用事件模型，按年/月/日归档记录 ETF 实际披露的持仓证券数量与市值变化（与记录组合占比的 `cn/etf/info/weight` 严格区分）。

## 物理列定义

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `instrument` | `string` | FQDB 标准 ETF 代码，例如 `510300.SH` |
| `date` | `date32` | 实际披露日期（`release_date`） |
| `events` | `string` | `{ "<证券代码>": { "shares": <数量>, "market_value": <市值元> } }`（紧凑 JSON） |

## 语义与数据规范

1. **防止未来数据泄露**：`date` 使用实际公告披露日 `release_date`，而非报告期末日期。
2. **部分披露不清零**：季报前十大重仓等部分披露不视为完整快照，未披露证券不自动清零。
3. **仅记录变化**：缺失证券键继承上一已知状态；仅在 `shares` 或 `market_value` 发生变化时写入。
4. **数值语义**：非负数表示实际数量/市值（元），`0` 表示明确清仓，`null` 表示未知。
5. **不设置 `state.json`**，主键 `instrument + date` 唯一。
