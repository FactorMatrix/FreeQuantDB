# 证券信息事件（`cn/stock/info/event`）

本数据集采用 `schema_version: 5`、`kind: "event"`，按自然日/月/年归档记录证券生命周期、状态变化与公司行为事件。

## 列定义

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `instrument` | `string` | 标的代码，例如 `600727.SH`、`000001.SZ`、`920001.BJ` |
| `date` | `date32` | 事件记录日期 |
| `events` | `string` | 事件内容（紧凑 JSON 对象，按事件类型分组） |

## `events` 事件类型

多字段事件统一按事件键嵌套为对象，单字段状态保持在顶层：

| 事件键 | 名称 | 结构与子字段说明 |
| --- | --- | --- |
| `listing` | 上市信息 | `listed_date`（上市日期）、`issue_price`（发行价，可选） |
| `delisted_date` | 退市日期 | 退市日期字符串（`YYYY-MM-DD`） |
| `is_st` | ST 状态变更 | 布尔值，表示该日起是否为 ST |
| `is_suspended` | 停复牌状态变更 | 布尔值，表示该日起是否停牌 |
| `dividend` | 分红 | `dividend_cash_before_tax`（税前现金分红）、`round_lot`（分红基数，股）、`book_closure_date`（股权登记日）、`ex_dividend_date`（除权除息日）、`payable_date`（派息日）、`effective_date`（生效日期，可选） |
| `split` | 拆分/送转 | `split_factor`（拆分因子）、`split_coefficient_from`（拆分前基数）、`split_coefficient_to`（拆分后数量） |
| `share_transformation` | 代码变更/合并/转板 | `event`（变更类型：`code_change` / `merge` / `board_switch`）、`successor`（承接标的代码）、`share_conversion_ratio`（折股比例）、`discretionary_execution`（是否可选择执行） |

### 示例

```json
{"dividend":{"book_closure_date":"2025-01-08","dividend_cash_before_tax":0.5,"effective_date":"2025-01-09","ex_dividend_date":"2025-01-09","payable_date":"2025-01-09","round_lot":10.0}}
```

```json
{"is_st":true,"is_suspended":true}
```
