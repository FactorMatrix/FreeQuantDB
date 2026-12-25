# 股票龙虎榜（`cn/stock/info/dragon_tiger`）

> 当前状态：**标准已定稿（尚未发布数据）**。本目录已就绪 Catalog v6 `index.json` 与 `schema.json` 正式标准，实际数据获取、清洗加工与归档包由 `fqdb-data-support` 独立产出并发布。

本数据集采用 Catalog v6 协议、`kind: "event"`，复用三列 Parquet 通用事件模型，按年/月/日归档将股票上榜汇总与营业部交易明细合并为同一个龙虎榜数据集。

## 物理列定义

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `instrument` | `string` | FQDB 标准股票代码，例如 `000001.SZ`、`600519.SH`、`920001.BJ` |
| `date` | `date32` | 龙虎榜实际披露日期 |
| `events` | `string` | 按异常交易类型代码（如 `U01`）分组的紧凑 JSON 对象 |

## `events` JSON 结构

```json
{
  "U01": [
    {
      "reason": "日涨幅偏离值达7%",
      "start_date": "2024-06-06",
      "end_date": "2024-06-06",
      "volume": 60760000.0,
      "amount": 637170000.0,
      "change_rate": null,
      "turnover_rate": null,
      "amplitude": null,
      "deviation": 0.1168,
      "buy": [
        {
          "rank": 1,
          "branch_name": "国泰君安证券股份有限公司宜昌珍珠路证券营业部",
          "buy_amount": 19984430.0,
          "sell_amount": 145680.0
        }
      ],
      "sell": [],
      "cum": []
    }
  ]
}
```

## 语义与数据规范

1. **多原因无损合并**：同一股票同一披露日存在多个上榜原因时全部保留，按异常交易类型代码分组为数组。
2. **席位方向分离**：`buy`、`sell`、`cum` 分别对应买入席位、卖出席位与严重异动累计席位（`cum` 不是买卖方向总和）。
3. **派生字段不冗余**：净买入金额由 `buy_amount - sell_amount` 计算，不重复存储。
4. **离散事件规则**：不继承历史状态、不向前填充、不设置 `state.json`、未上榜日期不写入空记录。
5. **防止未来数据泄露**：严格区分异动统计区间（`start_date`、`end_date`）与实际披露日期（`date`），以实际披露日期作为记录归档基准。
6. **主键唯一**：`instrument + date` 为唯一主键。
