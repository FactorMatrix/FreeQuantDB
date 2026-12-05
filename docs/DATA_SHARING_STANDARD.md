# FreeQuantDB 数据共享标准

共享从已标准化的 Parquet 文件开始。一个数据集的不同频率分别使用 `市场/资产/数据类型/频率` 标识。行情、财报、预估和公告都沿用同一套年、月、日分包和日期声明。分包粒度决定一份文件装多少日期，频率决定每条数据的含义。将日包合成月包时，日线还是日线，分钟线还是分钟线。

## 数据集及提供范围

公开目录由根索引、数据集索引和包描述组成。文件路径与本地数据路径镜像对应。

```text
catalog/index.json
catalog/xx/stock/forecast/1d/index.json
catalog/xx/stock/forecast/1d/2025/03/20250303.parquet.json
data/xx/stock/forecast/1d/2025/03/20250303.parquet
```

根索引使用 `schema_version: 5`，`datasets` 与 `packages` 分别列出相对于 `catalog/` 的索引和包描述路径。目录同步只读取根索引列出的对象。下载者从包描述取得原始磁力，分享的是 Parquet 文件。

下例是一个合成预估数据集。`kind` 可用 `market` 或 `event`。行情列的类型和字段顺序见[行情说明](MARKET_DATA.md)；自定义事件将标的列声明为字符串，将时间列声明为日期或带时区的时间戳。Parquet 字段名称和顺序须等于 `fields`，标的和时间列都必须有值。同一天、同一标的的不同事件可以在同一个日包里。

```json
{
  "schema_version": 5,
  "name": "合成预估事件",
  "kind": "event",
  "fields": ["instrument", "event_date", "estimate"],
  "instrument_column": "instrument",
  "time_column": "event_date",
  "provided_range": {"start_date": "2025-03-01", "end_date": "2025-03-07"},
  "period_states": {
    "2025-03-04": "empty",
    "2025-03-06": "unpublished",
    "2025-03-07": "not_provided"
  }
}
```

| 日期情况 | 声明和客户端行为 |
| --- | --- |
| 有记录 | 发布该日的真实 Parquet，或者把该日收入有效的月包、年包，并给出该日条数。 |
| 确认无数据 | 当日可以声明为 `empty`，或由包描述的 `daily_rows` 明确记为 0。 |
| 非交易日 | 使用 `non_session` 明确标注休市，客户端显示 0 条。 |
| 尚未发布 | 当日可显式声明为 `unpublished`。已声明范围内未收录、没有其他可用日期证据的日期也按尚未发布显示。 |
| 不提供 | 当日可以声明为 `not_provided`。位于 `provided_range` 两端之外的日期按不提供显示。提供了截至 3 月 7 日的数据时，3 月 8 日及以后就是不提供。 |
| 数据源未声明 | 缺少逐日条数和明确日期声明时，日期显示「未知」。只有起止范围的旧归档仍可用于下载和查看整包总量。 |

`provided_range` 的两端都包含在内。发布下一段数据时，同步扩大范围并更新受影响的日期声明。`period_states` 用 ISO 日期作为键，适用于整个数据集在该日的发布状态。只有日期声明、暂时没有包的索引也可以发布。明确为空、未发布或不提供的日期通过目录同步，无须为这些日期制作零行 Parquet 或磁力。声明和包内记录必须一致。

## 发布包和封档

用 `YYYY`、`YYYYMM`、`YYYYMMDD` 表示年、月、日包。包描述须记录实际起止日期、行数、标的数、记录日期数、文件字节数和磁力。新版发布命令同时写入文件的 SHA-256。BT info-hash 标识原始种子，SHA-256 标识整份文件字节。

新版包描述用一个 `daily_rows` 字段记录发布者对各日的声明。键为 `YYYY-MM-DD`，值为该日的记录条数。正整数表示有对应数量的记录，`0` 表示明确无增量，缺少日期表示该包没有声明。日期必须落在文件名所指的年、月或日内，条数之和等于 `rows`，正数日期数等于 `trading_days`，首尾正数日期等于实际 `start_date` 和 `end_date`。

```json
{"daily_rows": {"2025-03-03": 2, "2025-03-04": 0, "2025-03-05": 1}}
```

| 周期 | 更新规则 |
| --- | --- |
| 日 | 每个纳入提供范围的自然日都要更新。有记录就发布日包并写该日条数。确认休市或当天没有事件就在数据集索引的 `period_states` 把当天标成 `non_session` 或 `empty`。来源结果尚未确认时保留未知或声明尚未发布。 |
| 月 | 当月持续发日包和空日声明。月结束后核对覆盖再封月包，月包保留该月每个已确认日期的条数。 |
| 年 | 本年持续发日包和已封档的月包。年份结束后核对覆盖再封年包，年包保留全年的逐日条数。 |

月和年合计都从 JSON 内的逐日条数汇总。日、月、年包同时覆盖某日时，使用最细粒度的一份声明。已核实的封档包可以在提供范围内将 `daily_rows` 延伸到周期两端，并为已经确认无记录的日期写 `0`。没有证据的日期保留未声明。

包描述含 `daily_rows` 时请使用支持该字段的 FQDB。PyPI 0.1.2 的目录解析器需要升级才能同步含逐日条数的目录。

已过去的年份默认提供年包。当前年已结束且校验完整的月份提供月包，正在更新的月份按日提供日包。发布者可以在任一时期共享已有数据，只有通过完整性校验的已结束时期才能替代其细分发现入口。

行情发布可用 `fqdb publish`。先注册该频率的标准行情定义，再发布已经标准化的输入。收齐后用 `--aggregate --complete` 封档。

```bash
fqdb -d ./author publish cn/stock/base ./daily.parquet --frequency 1d
fqdb -d ./author publish cn/stock/base --frequency 1d --aggregate --granularity month --period 202501 --complete
fqdb -d ./author publish cn/stock/base --frequency 1d --aggregate --granularity year --period 2025 --complete
```

封档要求时期已经结束。行情使用可信交易日历和逐日标的、行数证据校验完整性。交易日历不能覆盖区间时，发布者可以声明提供范围，并逐日提供有效记录或显式空态来证明覆盖。范围内的 `unpublished` 会阻止封档。

已有标准化事件 Parquet 的作者可以直接生成包描述。`--input-file` 从作者指定的文件生成本地不可变快照，发布者可以沿用自己的列定义。日、月和年包的命名方式相同。

```bash
fqdb -d ./author catalog import ./event-index.json --relative xx/stock/forecast/1d/index.json
fqdb -d ./author catalog describe xx/stock/forecast/1d/2025/03/20250303.parquet.json --input-file ./events.parquet
fqdb -d ./author catalog export ./public-catalog --execute
fqdb -d ./author provider start --dataset xx/stock/forecast/1d
```

`catalog export` 将根索引和描述导出到单独的目录。将该目录作为静态文件发布即可供其他人同步。`catalog describe` 和目录导出均为本地操作，对外发布和启动做种由提供者执行。普通磁力包及自定义事件包可以只发布完整文件；客户端字节重建配方目前适用于下面的标准行情写入规则。

## 本地重建规则

市场父包由实际参加合并的子包生成，月包使用日包，年包优先使用通过校验的月包，其他月份使用已校验的日包。同一个月份使用月包时，配方不会再重复引用该月的日包。父包的 `rollup` 固定这些输入的身份。

| 字段 | 内容 |
| --- | --- |
| `format` | `fqdb-parquet-v1` |
| `pyarrow` | `26.0.1`，PyArrow 与 Arrow C++ 使用同一版本 |
| `piece_size` | `262144` 字节，使用单文件 v1 BitTorrent |
| `inputs` | 依日期排序、互不重叠的子期。每项含 `period`、64 位小写十六进制 `sha256`、40 位小写十六进制 `info_hash`。 |

父包描述同时提供整包 `sha256`、`size_bytes` 和原磁力。其文件名取规范时期路径的文件名。配方不接受外部路径、命令或任意编码器选项。

写入端和下载端共用同一份 Parquet 写入实现。按注册的 Arrow 物理列顺序及类型写入。日线按交易日、标的排序并划分行组，分钟线按标的、带时区的时间排序并保存交易日索引，跨午夜数据沿用原交易日证据。使用 Parquet 2.6、数据页 1.0、ZSTD level 1，启用字典和统计值，最大行组大小 1,048,576 行。其余固定参数见 `src/fqdb/publish/spool.py`。

同步新目录后，显式下载、范围下载和自动订阅队列都会先尝试查找配方里完全匹配的本地输入。客户端离线验证子包 SHA-256，在临时位置重建，然后对比父包的字节数、整包 SHA-256 和原磁力 info-hash，并用 libtorrent 校验全部分片。全部匹配才切换本地文件，并可用原磁力继续做种。缺输入、解析器版本不合或哈希不符时，原来的文件和续传状态仍可用，按父包原磁力继续下载。

已封档的父包进入新公开根索引，归入该父包的精确子包身份从默认入口省略。原文件保留给已经持有它的用户。子包修订或新增应触发重新验证封档，旧父包不覆盖新子版本。既有磁力描述没有配方时，仍按原磁力下载。
