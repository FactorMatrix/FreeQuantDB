# FreeQuantDB 数据共享标准

准备允许再次分发的标准化 Parquet，然后生成包描述、导出静态目录、启动做种。把公开目录的 `index.json` 地址发给下载者。目录站点提供 JSON，Parquet 由 BitTorrent 节点传输。数据的字段含义、单位、时区和使用许可可随目录放在单独的 README。

内置格式的行情用 `fqdb publish`。财报、预估、公告等自定义数据用 `fqdb catalog describe`，作者自行声明列定义。两种方式都生成逐日条数、文件 SHA-256 和磁力链接。发布者和下载者都需要使用支持 `daily_rows` 的 FQDB，例如当前源码版。[Python 安装说明](PYTHON_SUPPORT.md)

## 数据集及提供范围

同一个数据集使用稳定的 `市场/资产/数据类型` 标识，每个频率单独设目录。四段路径各为 1 至 64 个字符，以小写字母或数字开头，其余字符可用小写字母、数字、下划线和连字符。独立发布的数据使用自己的标识，便于下载者区分不同来源或口径的数据。频率描述记录本身的频率，分包周期决定一份文件装多少日期。日线封成月包后仍是日线。

```text
catalog/index.json
catalog/xx/stock/forecast/1d/index.json
catalog/xx/stock/forecast/1d/2025/03/20250303.parquet.json
data/xx/stock/forecast/1d/2025/03/20250303.parquet
```

年、月、日包的路径固定。下表以 `xx/stock/forecast/1d` 为例，命令中的包描述路径从数据集标识开始。

| 包周期 | 相对于 `catalog/xx/stock/forecast/1d/` 的包描述路径 |
| --- | --- |
| 日 `YYYYMMDD` | `2025/03/20250303.parquet.json` |
| 月 `YYYYMM` | `2025/03/202503.parquet.json` |
| 年 `YYYY` | `2025/2025.parquet.json` |

根索引使用 `schema_version: 5`。`datasets` 列出数据集索引，`packages` 列出包描述，均为相对于公开目录根的路径。同步时只读取根索引列出的文件，每份包描述的所属数据集必须也在根里。导出命令会生成根索引。

## 发布一个自定义日包

以下以两条合成预估记录为例。真实发布时替换为你自己的已标准化 Parquet，给工作目录、数据集标识和列名选用自己的值。每份 Parquet 的列名和顺序须与 `fields` 一致。标的列须为非空字符串，时间列须为非空日期或带时区的时间戳。同一天同一标的可以有多条不同事件，逐日计数按实际记录行数计算。日期按时间列的时区分组。

把下面的内容保存为 `event-index.json`。行情用 `kind: "market"`，预估、财报和公告用 `kind: "event"`。示例提供 3 月 3 日至 7 日的一个范围，其中 3 月 3 日有数据、3 月 4 日已确认无增量。

```json
{
  "schema_version": 5,
  "name": "合成预估事件",
  "kind": "event",
  "fields": ["instrument", "event_date", "estimate"],
  "instrument_column": "instrument",
  "time_column": "event_date",
  "provided_range": {"start_date": "2025-03-03", "end_date": "2025-03-07"},
  "period_states": {
    "2025-03-04": "empty",
    "2025-03-06": "unpublished",
    "2025-03-07": "not_provided"
  }
}
```

示例输入 `forecast-20250303.parquet` 有以下三列，保留表中的列顺序。

| `instrument`（字符串） | `event_date`（日期） | `estimate`（双精度数值） |
| --- | --- | ---: |
| `DEMO-A` | `2025-03-03` | 1.5 |
| `DEMO-B` | `2025-03-03` | 2.5 |

在存放已标准化 Parquet 和数据集索引的目录中执行以下命令。使用绝对路径指定输入文件和导出目录，即使后台从其他工作目录启动也能定位文件。`package` 和 `--relative` 使用目录内的相对路径。示例配置文件独立保存最近使用的数据根。

```bash
export FQDB_USER_CONFIG="$PWD/fqdb-author-config.json"
package=xx/stock/forecast/1d/2025/03/20250303.parquet.json

fqdb -d "$PWD/author" catalog import "$PWD/event-index.json" --relative xx/stock/forecast/1d/index.json
fqdb -d "$PWD/author" catalog describe "$package" --input-file "$PWD/forecast-20250303.parquet"
fqdb -d "$PWD/author" catalog check "$package"
fqdb -d "$PWD/author" catalog export "$PWD/public-catalog" --execute
```

`catalog describe` 从输入创建做种用的本地快照，并在 `./author/catalog/` 写包描述。成功后示例包的 `rows` 是 `2`，`daily_rows` 是 `{"2025-03-03": 2}`。检查命令核对字段、大小、整包行数和日期覆盖等统计。导出结果 `./public-catalog/` 将给下载者同步目录。

## 每天怎样声明

| 日期情况 | 声明和客户端行为 |
| --- | --- |
| 有记录 | 发布日包，或把该日收入对应的月包、年包，并在 `daily_rows` 写正整数。下载者根据本地文件和任务状态看到「就绪」「下载中」或「未下载」。 |
| 确认无数据 | 当天没有包时，在数据集索引的 `period_states` 写 `empty`。封档包内已确认无记录的日期可以在 `daily_rows` 写 `0`。看板显示「无增量 · 0 条」。 |
| 确认休市 | 在 `period_states` 写 `non_session`。看板同样显示「无增量 · 0 条」，日期详情注明非交易日。 |
| 尚未发布 | 可以显式写 `unpublished`。日期条数在看板显示「未知」，日期详情可注明尚未发布。 |
| 不提供 | 可以显式写 `not_provided`，或用 `provided_range` 划定提供范围。日期详情注明不提供。 |
| 未声明 | 缺少逐日条数或明确声明的日期显示「未知」。 |

`provided_range` 的两端都包含在内。`period_states` 用 `YYYY-MM-DD` 作为键，适用于同一数据集和频率的全部包。更新时编辑完整的数据集索引，保留其他日期的声明，按需扩大范围。当天从尚未发布变成有数据时，先移除与记录冲突的日期状态，再生成包描述。只有日期声明时同样可以重新导入并导出索引，确认无增量的日期无需创建空 Parquet。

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

## 发布内置格式的行情

用 `fqdb -d "$PWD/author" datasets` 查看内置本地行情合同模板。从返回数组中取所需数据集对象，保存为 `market-contract.json`。核定该数据的来源、再分发许可、价格与量额单位、K 线时间含义和交易日口径，核定后在本地合同设置 `"units_confirmed": true`。公开目录由程序从本地合同生成所需字段。[行情字段规范](MARKET_DATA.md)

```bash
fqdb -d "$PWD/author" register "$PWD/market-contract.json"
fqdb -d "$PWD/author" publish cn/stock/base "$PWD/daily.parquet" --frequency 1d --granularity day
fqdb -d "$PWD/author" publish cn/stock/base --frequency 1d --aggregate --granularity month --period 202501 --complete
fqdb -d "$PWD/author" publish cn/stock/base --frequency 1d --aggregate --granularity year --period 2025 --complete
```

日线按 `trading_date` 归入日包。分钟线需要可靠的交易日归属，多交易日输入可用 `--trading-dates-file` 提供按 Parquet 行顺序排列的 ISO 日期数组。属于下一交易日的夜盘仍归到其交易日的包中。

封月包要先收齐该月日包。封年包使用已核验的月包和日包。封档要求时期已结束，需有逐日标的状态与预期行数。用本地行情合同的 `calendars` 提供交易日期，用 `instruments` 提供日期到标的状态和预期条数的映射。交易日历无法覆盖区间时，可以按提供范围逐日证明有记录或确认无增量。范围内的 `unpublished` 会阻止封档。

通过 `catalog describe` 发布的自定义月包、年包也要遵守同样的日期和计数规则。作者准备对应时期的标准化 Parquet，再按该周期的路径生成描述。自动合并、重建配方和依据配方省略子包适用于下文的标准行情归档。

## 对外发布、验收和修订

1. 将导出目录里的根索引、数据集索引和包描述按原路径部署到静态站点。分享可直接读取的 HTTPS `index.json` 地址。用 GitHub 托管时使用 Raw 或静态站点地址。更换目录快照时先上传新描述，再更新根索引。修改同一路径下的描述时，优先一次性发布整个快照。
2. 在发布端为数据集启动做种，并保留发布时的 Parquet、数据根和相关做种状态。更正文件时重新执行 `publish` 或 `catalog describe`，导出新的目录快照。包路径随数据期保持稳定，文件字节改变会生成新的 BT info-hash。只更新无增量声明时重新导入数据集索引并导出即可。
3. 用另一台设备或独立数据根接入你发布的目录，下载一个明确的包。下载后可在该包详情点击「校验本地哈希」，或比对实际文件的 SHA-256 与目录的 `sha256`。若要验收接力做种，让下载端从自己的副本做种。原提供端下线后，再用一个空数据根下载同一包并核对 SHA-256。

```bash
# 发布端
fqdb -d "$PWD/author" provider start --dataset xx/stock/forecast/1d
fqdb -d "$PWD/author" provider status

# 下载端将示例地址替换为发布者提供的目录链接
export FQDB_USER_CONFIG="$PWD/fqdb-reader-config.json"
package=xx/stock/forecast/1d/2025/03/20250303.parquet.json
fqdb -d "$PWD/reader" catalog add https://example.org/fqdb/index.json
fqdb -d "$PWD/reader" catalog download "$package"
fqdb -d "$PWD/reader" catalog check "$package"
```

也可以在「传输」顶部的「数据源」中验证并启用发布者的目录。同步后，可在对应数据行下载或订阅。每次同步使用选定来源的单个快照，验证独立目录时请为它使用单独的数据根。

发布自己的目录后即可分享给别人。希望由 FreeQuantDB 官方目录收录，可在项目仓库提交 PR，附目录地址、数据说明、再分发许可和下载验证结果，供维护者审核。公开提交使用导出的 JSON 元数据。若在 PR 中提交目录文件，需要保留已有的根索引条目，并把新增的数据集和包路径加入对应列表。[官方目录结构](../catalog/README.md)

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
