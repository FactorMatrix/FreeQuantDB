# FreeQuantDB 数据共享标准

**Catalog 协议 v6 · 正式规范**

适用于 FreeQuantDB 官方及任何第三方发布者、Java 后端、Python SDK/CLI、工作台和数据生产工具。本文规范公开 JSON 目录、Parquet 数据、归档、同步和查询。它不限制市场、资产、频率或业务类型，也不规定数据必须来自任何具体供应商。

本文中的「必须」为协议要求，「可选」为合法省略的能力，「建议」为发布质量建议。所有示例均为 v6；除明确引用的既有数据外，示例行数和文件身份均为演示值。

## 1. 核心原则

1. 目录索引负责发现；包描述负责归档、逐日覆盖及下载校验；Parquet 保存真实记录；可选说明文件负责解释和展示。各有职责，不建立第二套目录、字段表或覆盖事实。
2. 任意合理层级的相对路径 `scope` 标识一个独立数据集（以合法数据集 `index.json` 划定边界），通用框架不要求固定四级结构，也不设独立 `frequency` 字段。数据记录粒度与分包归档周期彼此独立。详见 [术语表](GLOSSARY.md)。
3. 日、月、年包的时间范围一律为文件名所代表的完整自然周期，而非首尾实际记录日。范围不表示每一天都完整，更不得用于阻止访问一段日期。
4. 正整数为发布者声明该日实际记录数；整数 0 为已确认无数据（无新增记录）；日期未声明为未知。禁止将未知推断为 0。
5. 每个来源快照内，同一数据集的活跃包不得有自然周期重叠。每个日期只有一个覆盖事实归属。无记录的周期不生成空 Parquet 或磁力。
6. 字段说明、分组、默认状态不污染基本包格式；字段分组支持任意层级，不改变真实数据字段及结构。
7. 任何已有或新建数据只需满足通用协议即可发布和读取。内置业务合同可额外校验行情，但不得成为第三方数据的接入门槛。
8. 下载及继续做种使用发布者原始文件和磁力，客户端不重编码或自行合成目标归档。

## 2. 文件结构

### 2.1 公开目录与本地数据

```text
FreeQuantDB/
├── docs/
│   └── DATA_SHARING_STANDARD.md
└── catalog/                              # 只公开目录元数据
    ├── index.json                        # 必须：整个目录的发现入口
    ├── labels.json                       # 可选：全局扁平目录节点显示名
    ├── easytier.json                     # 可选：既有组网配置，独立于数据协议
    ├── README.md                         # 可选：人读说明
    ├── cn/
    │   ├── etf/base/1d/
    │   │   ├── index.json                # 必须：数据集定义
    │   │   ├── schema.json               # 可选：字段解释及递归展示分组
    │   │   ├── README.md                 # 可选：口径、许可等
    │   │   ├── 2012/
    │   │   │   └── 2012.parquet.json     # 年包
    │   │   └── 2026/
    │   │       ├── 10/
    │   │       │   └── 202610.parquet.json  # 月包
    │   │       └── 12/
    │   │           └── 20261221.parquet.json # 日包
    │   └── stock/
    │       ├── info/event/
    │       │   ├── index.json
    │       │   ├── schema.json
    │       │   ├── state.json             # 可选：可重放状态的默认值
    │       │   ├── README.md
    │       │   └── 2026/12/20261221.parquet.json
    │       └── finance/statement/
    │           ├── index.json
    │           ├── schema.json           # 三大报表、资产负债等多层分组
    │           └── 2026/2026.parquet.json
    └── global/
        ├── macro/indicator/monthly/
        │   ├── index.json
        │   └── 2026/11/202611.parquet.json
        └── reference/region/snapshot/
            ├── index.json
            └── 2026/12/20261201.parquet.json

~/.fqdb/                                 # 默认本地数据根，可配置
├── catalog/                             # 导入、同步后的目录
└── data/                                # 真实原始 Parquet
    ├── cn/etf/base/1d/2012/2012.parquet
    ├── cn/etf/base/1d/2026/10/202610.parquet
    ├── cn/etf/base/1d/2026/12/20261221.parquet
    ├── cn/stock/info/event/2026/12/20261221.parquet
    ├── cn/stock/finance/statement/2026/2026.parquet
    ├── global/macro/indicator/monthly/2026/11/202611.parquet
    └── global/reference/region/snapshot/2026/12/20261201.parquet
```

目录树仅展示合法结构，不代表这些示意包已发布或已完整封档。公共站点分发 JSON，Parquet 通过文件传输/BitTorrent 获取。包描述相对路径去掉最后的 `.json` 即为 data 下的真实文件路径。目录中残留但根入口未列出的包不是活跃包。

不引入 `coverage.json`、`COVERAGE.json`、独立日历文件、逐标的覆盖清单或重复的字段描述文件。交易日历、数据源同步状态、临时归档输入可由发布者或客户端内部管理，不属于公共目录合同。

### 2.2 路径规则

数据集 `scope` 为任意合法相对路径（1–16 段），每段 1–64 字符，正则 `[a-z0-9][a-z0-9_-]{0,63}`。允许任意符合规则的层级与业务标识（含纯数字目录段），例如 `global`、`cn/stock/base/1d`、`cn/stock/info/constituent/2000/member`、`crypto/binance/spot/base/1m`、`demo/weather/rain`。不得根据路径深度或末段名称推断业务语义，不得使用白名单校验第三方 scope。

| 周期 | period | 包描述相对数据集的路径 | 归档 start_date / end_date |
|---|---|---|---|
| 年 | YYYY | YYYY/YYYY.parquet.json | 当年 01-01 / 12-31 |
| 月 | YYYYMM | YYYY/MM/YYYYMM.parquet.json | 当月 01 / 月末 |
| 日 | YYYYMMDD | YYYY/MM/YYYYMMDD.parquet.json | 当天 / 当天 |

年份 0001–9999，采用公历合法日期、固定宽度、零填充和闰年规则。目录年月必须与文件名吻合。禁止绝对路径、反斜杠、空路径段、扫描越界、点路径、编码绕过以及路径穿越。年月日只从正规路径解析；不允许元数据自行决定归档路径。

频率 `1m` 表示分钟频率时，一个日包可含数万分钟行；同一频率也可封成月包或年包。宏观数据使用其他有意义的频率标识亦合法，不能以频率字符串计算覆盖。

## 3. JSON 通用要求与版本

- UTF-8，标准 JSON，不允许注释、NaN、Infinity、重复对象键或非标准日期。整数不允许小数、布尔值及字符串隐式转换。计数须为非负整数且在实现安全范围内（建议 Java long；向 JS 返回超精度整数时用字符串）。
- 根索引和数据集索引使用 `schema_version: 6`。包描述继承根/所属数据集协议，不重复声明版本。可选 schema/state 文件有自己的独立版本。
- 本文列出的字段以外不随意增加字段；新协议字段必须先修改规范并发布兼容实现。各文件使用规定结构校验。未知主版本明确报“不支持的目录协议版本”，不可按 v5 猜测解析 v6。
- 对同一协议语义，读端接受可选文件/字段缺失；写端输出规范形式。JSON 对象键次序不构成语义，数组顺序按所属字段定义。日期键和路径建议排序，便于 diff。
- v5 → v6 为破坏性升级，不意味着旧版 fqdb 能自动读到新版。必须先上线支持 v6 的客户端，再切换公开默认目录。迁移规划见第 13 节。

## 4. 根 index.json

```json
{
  "schema_version": 6,
  "datasets": [
    "cn/etf/base/1d/index.json",
    "cn/stock/info/event/index.json"
  ],
  "packages": [
    "cn/etf/base/1d/2012/2012.parquet.json",
    "cn/stock/info/event/2026/12/20261221.parquet.json"
  ]
}
```

| 字段 | 必须 | 含义 |
|---|---|---|
| schema_version | 是 | 整数 6 |
| datasets | 是 | 所有活跃数据集 index.json 的相对公开根路径；允许空数组 |
| packages | 是 | 所有活跃非空包描述的相对公开根路径；允许空数组 |

路径去重、合法、引用可解析；每个包必须属于已列出的数据集。根索引是完整活跃快照而非增量补丁；每一次刷新不可见的旧受管包如何移除由来源所有权规则处理。一个数据集即使没有任何包，只要有定义也可以注册。

读取根索引后，仅同步其列出的必需文件；对每个数据集在同级按固定名称探测可选 `schema.json`、`state.json`，根同级探测 `labels.json`、`easytier.json`。README 是可选人读文档，可按需读取，不依赖它实现核心行为。不对年月目录进行无限递归探测。可选文件不重复登记在根的 packages/datasets。

## 5. 数据集 index.json

```json
{
  "schema_version": 6,
  "name": "证券信息",
  "fields": ["instrument", "date", "events"],
  "instrument_column": "instrument",
  "time_column": "date",
  "kind": "event",
  "provided_range": {
    "start_date": "2024-01-01",
    "end_date": "2026-12-21"
  },
  "period_states": {
    "2024": 0,
    "202501": 0,
    "20261219": 0,
    "20261220": 0
  }
}
```

示例表示 2024 全年、2025 年 1 月及 2026 年 12 月 19–20 日无记录；假设 2026-12-21 有活跃日包，其他日期未声明即未知。2024 并不表示证券实际无事件，本例只是协议演示。

| 字段 | 必须 | 定义 |
|---|---|---|
| schema_version | 是 | 6 |
| name | 是 | 非空人读名称；不是主键 |
| fields | 是 | 非空且无重复的字符串数组；完整真实 Parquet 顶层列名及物理顺序 |
| instrument_column | 否 | 若有标的维度，引用 fields 的一个非空字符串值列；无维度时省略 |
| time_column | 否 | 若有用于时间查询的真实列，引用 fields 中的非空 date/timestamp 列；无此维度时省略 |
| kind | 否 | 任意合法标识，如 market/event/statement/snapshot/indicator；仅业务提示，不定义解析规则；缺省不强行当行情 |
| archive_timezone | 否 | IANA 时区，如 Asia/Shanghai；仅在由时间戳推导归档日需要指定时区时使用，见第 7 节 |
| provided_range | 否 | 外部提供范围的参考摘要；见下 |
| period_states | 否 | 未被活跃包归档的已确认空周期，见第 6 节 |

instrument_column、time_column 如同时存在必须不同。省略为规范写法；读端允许将这两个字段显式 JSON null 归一化为省略，写端不得输出 null 或空字符串。索引无字段类型、单位、field_descriptions、event_types、内嵌 labels 或重复包列表；说明统一在 schema/README。

`provided_range` 可整个省略；存在时必须同时含合法 ISO 日期 start_date/end_date，首尾包含且 start 不晚于 end。它是由所有活跃包的 daily_rows 已声明日期（含 0）与 period_states 展开日期的最小、最大值生成的派生摘要；无声明时省略。它不会证明中间日期完整，不会替代覆盖声明，也不限制查询、下载、封档或日期访问。发布校验应拒绝与已声明事实不一致的摘要；读端对于合法但过时的摘要以事实计算显示、提示不一致，不能据此隐藏真实覆盖。禁止按系统当前日、自然包首尾日期或业务默认日期凭空扩大它。

### 无标的数据、静态数据

宏观单序列可以仅有 date 和 value，省略 instrument_column；多指标若有明确的系列代码也可将它声明为标的列。无日期字段的静态代码表可以仅有 code/name/parent_code，time_column 省略；若 code 是查询维度，可声明 instrument_column，否则二者都可省略。静态快照用归档日期标识观测版本，不伪造记录中的发布时间或生效日期。多个快照可以存在于不同日期包；一个多日期包须有可靠归档日映射（第 7 节）。

## 6. 覆盖事实、空周期和 unknown

只有两种公开事实载体，职责不重叠：

| 事实 | 唯一归属 |
|---|---|
| 活跃包内一天实际有 N 条（N>0） | 包 daily_rows |
| 活跃包内一天已确认无记录 | 包 daily_rows 的 0 |
| 活跃包外，一整日/月/年已确认无记录 | 数据集 period_states 的 0 |
| 活跃包内外均无可靠声明 | 不写任何键（unknown） |

`daily_rows` 的键是 ISO 日日期 YYYY-MM-DD，值是实际整数行数（含 0），不得为 null、empty 字符串或负数。`period_states` 只允许 YYYY、YYYYMM、YYYYMMDD 形式的空周期键，且值**只能是整数 0**；不得存正数、null、empty、范围对象或交易日统计。

```json
{
  "period_states": {
    "2012": 0,
    "201301": 0,
    "20130203": 0
  }
}
```

- 2012：366 个自然日都已确认无记录；只写一次，无需 366 个键。
- 201301：2013 年 1 月每天已确认无记录；一个月键即可。
- 20130203：单日已确认无记录。
- 20130204：在无其他声明的情况下为 unknown，不是无记录。
- 一个键必须覆盖整个合法自然周期；压缩时无任何 unknown 或正数日期。若所有日均为 0，压缩为月；所有月均为 0，压缩为年。版本输出统一采用最大的完整无记录周期，不同时保留父键和子键。
- period_states 的任何周期不得与任一活跃包的自然周期重叠，亦不得自相重叠。在已有年/月包内新增确认的 0，须补充该包的 daily_rows，不另写 period_states。
- 同一 scope 的活跃年/月/日包周期不能重叠。拒绝冲突，不再依赖“日包优先月包优先年包”的猜测兜底；允许冷存历史版本但不同时注册为活跃包。
- 已声明 0 的日期后来出现记录时，原周期若为年/月须先按其余已确认空日重新划分最大子周期，在同一快照中删除冲突空声明并发布含正数的包。不得丢失其他日期的证据。
- 0 是整个数据集当日记录数为零，不代表任意单一证券停牌、退市或数据源采集失败。未知、未到来日期、网络错误、缺文件、权限错误、上游未生成/未确认都不是 0。交易日历或业务源明确证据可支持 0，不得简单凭周末、节假日或未找到文件对所有数据集推理。
- 正数表示已发布实际记录数，不承诺业务源的全市场完整性；如需标的级完整性属于发布者合同与质量验证，并非本协议额外公共覆盖表。

## 7. 包描述

包描述不重复 scope、period、频率、字段列表和协议版本，都从路径及数据集索引得到。必须包含真实原文件身份。

| 字段 | 必须 | 定义 |
|---|---|---|
| start_date | 是 | 归档自然周期第一天 |
| end_date | 是 | 归档自然周期最后一天 |
| rows | 是 | 原文件总行数，正整数，等于 daily_rows 之和 |
| data_days | 是 | daily_rows 中值大于 0 的日期数；替代 trading_days，适用于事件及静态数据 |
| instruments | 条件 | 已有 instrument_column 时为实际非空标的去重数（正整数，不大于 rows）；无该列时省略 |
| size_bytes | 是 | 原始 Parquet 文件实际字节数，正整数 |
| sha256 | 是 | 原文件 SHA-256，64 位小写十六进制 |
| magnet | 是 | 对应原始单文件 BitTorrent v1 磁力，含合法 btih；文件名与路径对应 |
| daily_rows | 是 | 非空对象，合法 ISO 日期 -> 非负整数，日期在自然周期内，至少一个正数 |
| row_date_runs | 条件 | 归档日无法由其他规则确定且物理行不满足 `daily_rows` 升序连续排列时，保存行序归档日映射；下节定义 |
| row_date_order | 否 | 可选值 `"daily_rows"`：声明 Parquet 物理行按 `daily_rows` 正数日期升序连续排列，直接使用累计行数定位，无需重复写 `row_date_runs` 或在 Parquet 中重复存归档日列 |
| rollup | 否 | 已有可验证的归档输入配方；第 10 节 |

实际首尾有记录日、唯一已声明日数、缺口数、本地下载状态均可派生，不额外存储。数据集可有未知日期的部分月/年包；包的 nominal start/end 仍为完整自然周期。

### 7.1 日包示例：2026/12/20261221.parquet.json

```json
{
  "start_date": "2026-12-21",
  "end_date": "2026-12-21",
  "rows": 5,
  "instruments": 4,
  "data_days": 1,
  "size_bytes": 2048,
  "sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "magnet": "magnet:?xt=urn:btih:1111111111111111111111111111111111111111&dn=20261221.parquet",
  "daily_rows": {"2026-12-21": 5}
}
```

### 7.2 月包示例：2026/10/202610.parquet.json

```json
{
  "start_date": "2026-10-01",
  "end_date": "2026-10-31",
  "rows": 7,
  "instruments": 4,
  "data_days": 2,
  "size_bytes": 4096,
  "sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
  "magnet": "magnet:?xt=urn:btih:2222222222222222222222222222222222222222&dn=202610.parquet",
  "daily_rows": {"2026-10-01": 0, "2026-10-02": 4, "2026-10-03": 3}
}
```

10-04 至 10-31 无声明，属于 unknown。本例是部分月包，不是完整封档；允许查询这些日期，返回明确覆盖状态，不能视为全月都已就绪，也不能拒绝访问。

### 7.3 年包示例：2012/2012.parquet.json

```json
{
  "start_date": "2012-01-01",
  "end_date": "2012-12-31",
  "rows": 84,
  "instruments": 47,
  "data_days": 2,
  "size_bytes": 8192,
  "sha256": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
  "magnet": "magnet:?xt=urn:btih:3333333333333333333333333333333333333333&dn=2012.parquet",
  "daily_rows": {
    "2012-01-01": 0,
    "2012-01-02": 0,
    "2012-01-03": 0,
    "2012-01-04": 37,
    "2012-12-31": 47
  }
}
```

以上三个包为可解析的结构演示，哈希、磁力和统计为模拟值，不能实际下载。真实发布时统计、哈希和磁力必须从原文件生成。真实 2012 ETF 年包（当前 v5 仓库）记录首日 01-04、末日 12-31，总计 10147 行、47 标的、243 个有记录日，已有 01-01 至 01-03 的 0。迁移时把 start_date 设为 2012-01-01，保留 end_date、实际全部 daily_rows、rows、instruments、size_bytes、sha256、magnet；trading_days 改名 data_days=243。年份有 366 个自然日；不修改真实文件，不重新生成磁力。访问 01-01 至 03 得到已确认无数据，01-04 有 37 条；若其他日期键缺失才是 unknown。

### 7.4 归档日归属、row_date_runs 与 row_date_order

归档日是发布目录的自然日标签，既可以是记录日期，也可以是交易日、披露日或快照日。它不自动等于时间戳所在的自然日。

归档日按下列**唯一优先级**确定，用于验证 `daily_rows`、选择/过滤归档日查询及封档（引擎不包含任何市场或品种硬编码交易时段规则）：

1. **显式行映射（`row_date_runs`）**：按原始物理行顺序划分确定日期。每项为二元素数组 `[ISO 日期, 正整数行数]`；从第 0 行连续覆盖原文件全部行，和为 `rows`，合并连续同日期的项。允许不连续的同日期多段，汇总必须与 `daily_rows` 的全部正数项完全相等。不含 0 项；日期必须在包内。它是行到归档日的映射，不是第二套独立统计。
2. **有序累计映射（`row_date_order: "daily_rows"`）**：当包描述显式声明 `"row_date_order": "daily_rows"` 时，表示原文件物理行严格按 `daily_rows` 中所有正数日期的 **ISO 升序**连续排列（不依赖 JSON 对象键的原始顺序）。引擎按正数日期升序累计行数确定每个归档日的物理行区间 `[offset, offset + count)`，并校验累计总行数严格等于 Parquet 实际总行数 `rows`。该声明不重复存储 `row_date_runs`、不新增 `archive_date_column` / `archive_cutoff`，也不在 Parquet 内重复写入归档日列。未声明该字段的旧包不得未经确认直接套用行序推断。
3. **时间列规则（`time_column`）**：存在 `time_column` 时，date 类型直接取日期；带时区 timestamp 默认按其物理时区转日期，有 `archive_timezone` 则按该时区；无时区 timestamp 必须声明 `archive_timezone`，按该时区解释当地墙上时间，并处理非法/歧义时间（不能可靠解释时拒绝或提供可靠显式归档映射）。旧版内置市场分钟包如内嵌 `fqdb.trading_day_row_groups.v1` 元数据，继续按该行组索引兼容读取。时间列的原值始终保留。
4. **静态快照规则**：没有 `time_column` 且 `daily_rows` 只有一个正数日时，所有行归该日（典型静态快照）。多个正数日必须提供 `row_date_runs` 或 `"row_date_order": "daily_rows"`。不得通过文件修改时间、行数猜切分点、首末日期填充等方法推断。

**查询语义与物理行偏移要求**：
- 按**归档日 / 交易日**查询时，如果适用优先级 1 或 2，必须在标的筛选和时间筛选**之前**按原始 Parquet 物理行序完成行偏移切片（推荐按归档日组织 RowGroup，以实现零浪费跳读）；不得再用 `time_column` 的自然日期二次过滤或剪枝。
- 按**真实时间范围**（`start_time` / `end_time`）查询时，始终按 `time_column` 精确过滤；未显式限定归档日起止日时，候选包选择必须按目录实际存在的前后归档日跨越周末、节假日、跨月与跨年边界，不得简单固定加减一个自然日。
- 严格校验：采用 `"row_date_order": "daily_rows"` 的包属于 Catalog v6 可选扩展键；不支持该键的旧客户端因白名单校验会明确拒绝，不会静默误读。

时间列及标的列存在时均要求实际非空且类型满足约束。映射优先只针对归档日，不能覆盖 `time_column` 的业务时间过滤。生产者通过真实日期列、其已知交易日归属表、快照日期或生产日志构造映射；应从生产环节保留可靠证据。无可靠证据的历史多日期文件不得伪造映射或宣称查询精确覆盖，迁移标记阻塞等待核实。

无时间列的多日期静态快照月包示例（仅展示映射及计数部分，实际包还须包含第 7 节其余必需字段）：

```json
{
  "rows": 5,
  "data_days": 2,
  "daily_rows": {
    "2026-12-01": 2,
    "2026-12-02": 0,
    "2026-12-03": 3
  },
  "row_date_runs": [["2026-12-01", 2], ["2026-12-03", 3]]
}
```

原文件前两行为 12-01 快照、后三行为 12-03 快照；不新增虚假时间列。也可分别保留两个日包。普通可由 time_column 推导日期的文件不重复写 row_date_runs。优先在生成端排序/分块减少映射体积，但不能改变已发布文件的物理行序和磁力。真实文件读入后必须核对列顺序、日期归属计数、总行数、唯一标的数、字节数及 SHA-256。

## 8. 可选 schema.json：字段解释、实际层级、展示分组

### 8.1 文件职责

数据集 index.fields 是真实顶层列清单和顺序的唯一合同。schema.json 是同一清单的注释字典，用 actual field name 作为引用，而非第二个独立列清单；它不增加列、不修改数据结构、不决定某字段是否下载，不要求业务数据改成 JSON。schema 缺失时，工作台仍能显示字段名；有本地匹配 Parquet 时显示其实际类型；没有本地文件和类型声明则显示未知，不猜类型。

正式发布 schema 时须逐一注释 index.fields 的全部顶层字段（未知含义可说明待核实，不能编造），不能有不存在的字段。在真实嵌套/JSON 字段中可文档化已知子字段。真实物理类型来自 Parquet；schema 的类型是一份可核对的说明声明，冲突告警并以原文件为准，不为匹配说明擅自重写数据。

### 8.2 文件文法

`schema.json` 独立 `schema_version: 1`，顶层仅允许 schema_version、fields（必需）、groups（可选）。fields 为对象，键实际字段名，值为递归 FieldSpec。groups 为对象，键为稳定组标识，值为递归 GroupSpec。

| FieldSpec 属性 | 规则 |
|---|---|
| label | 可选，非空显示名 |
| description | 必填，非空字段含义及业务时间语义，未知明确写待核实 |
| type | 可选，已知物理/逻辑节点类型，见下 |
| logical_type | 可选，扩展逻辑语义标识；标准 json/date/datetime/decimal 等；不能改变存储类型 |
| unit | 可选，真实单位（元、股、比例等），未确认不填，不能猜测 |
| nullable | 可选，字段值能否为 null；不等于字段可缺省 |
| required | 可选，用于对象子字段的存在性契约；与 nullable 独立；缺省为不要求存在 |
| group | 可选，引用顶层 groups 中的完整组路径，如 balance_sheet.assets.current |
| fields | 可选，实际对象子字段字典，递归 FieldSpec |
| items | 可选，数组/list 元素的 FieldSpec（可继续嵌套） |
| keys / values | 可选，map 键和值的 FieldSpec，成对出现 |
| precision / scale | 可选，已知 decimal 参数（precision 正整数、scale 整数）；必须与实际存储类型的可表示范围和口径一致 |
| time_unit / timezone | 可选，已知 timestamp 时间单位（s/ms/us/ns）与 IANA 时区；说明而非覆盖归档规则 |
| enum | 可选，互异且与节点类型相容的枚举值数组；含义写在 description |

字段类型使用稳定小写名称（bool、int8/int16/int32/int64、uint8/uint16/uint32/uint64、float32/float64、decimal、string、binary、date、timestamp、time、duration、struct、list、map、null）；允许其他合法类型标识（显示原样，不能成为核心接入白名单）。JSON 内的逻辑节点可用 object、array、boolean、integer、number、string、null、any，日期字符串用 string + logical_type: date。若实际物理列为 JSON 文本，顶层 type 必须用真实 string 并声明 logical_type: json；若真实为 Arrow struct，则 type 为 struct，而不是 string。fields、items、keys/values 三种子结构互斥；一个节点按实际结构使用一种。type 已知时子结构必须相容。可选注释不构成缺省填值、自动类型转换或过滤记录规则，具体校验报告与数据发布验证分开。未知物理类型可省略 type，不能凭说明虚构精度、单位或 nullable。

GroupSpec 只允许 label（必填非空）、description（可选）、groups（可选递归）。组标识正则 `[a-z0-9][a-z0-9_-]{0,63}`，组路径用点连接每层标识；不存在的组路径非法。组内可以直接放字段并继续有子组，深度没有业务上限；实现仅为资源安全设置统一可配置的解析深度/大小上限，超限明确提示。组对象树没有引用循环。

字段自身只声明一个 group 路径。不在 groups 内再维护 fields 成员表，不为同一字段重复写多个组。未指定 group 的顶层字段进入“未分组”或原始列表；嵌套子字段未指定 group 时继承实际父节点的展示组，保留实际结构。若嵌套节点指定不同组，可在按组的投影视图中按完整数据路径显示一次，但绝不能篡改真实父子关系。工作台支持“按原始字段”“按组”两种视图；按组视图按原始字段出现顺序及稳定组路径排序，组内字段按原始列顺序，嵌套对象子键以稳定字典序显示。组路径只是展示属性，不是 Parquet 列名、JSON Pointer 或数据查询路径。

### 8.3 证券事件说明示例

下面是针对 index.fields=[instrument,date,events] 的 schema 结构示例，含多个嵌套对象/子节点；真实字段物理类型、日期口径及全部实际事件字段必须由生产者核对后补齐。尤其 date 不能统一猜作公告日期或生效日期。

```json
{
  "schema_version": 1,
  "groups": {
    "identity": {"label": "标识与日期"},
    "event": {
      "label": "事件",
      "groups": {
        "status": {"label": "状态变更"},
        "corporate_action": {
          "label": "公司行为",
          "groups": {
            "dividend": {"label": "现金分红"},
            "split": {"label": "拆分送转"},
            "share_transformation": {"label": "换股映射"}
          }
        },
        "lifecycle": {"label": "上市退市"}
      }
    }
  },
  "fields": {
    "instrument": {"label": "标的代码", "description": "数据集统一标的代码", "type": "string", "group": "identity"},
    "date": {"label": "事件归档日", "description": "事件记录索引日；具体各事件的日期来源须在发布说明中核实", "group": "identity"},
    "events": {
      "label": "事件集合",
      "description": "同一记录中出现的事件；缺少事件键表示本行未报告该事件",
      "type": "string",
      "logical_type": "json",
      "group": "event",
      "fields": {
        "is_st": {"label": "ST 状态", "description": "本行报告的 ST 状态变更", "type": "boolean", "group": "event.status"},
        "is_suspended": {"label": "停牌状态", "description": "本行报告的停复牌状态变更", "type": "boolean", "group": "event.status"},
        "dividend": {
          "label": "分红",
          "description": "现金分红事件对象",
          "type": "object",
          "group": "event.corporate_action.dividend",
          "fields": {
            "book_closure_date": {"description": "股权登记日", "type": "string", "logical_type": "date"},
            "dividend_cash_before_tax": {"description": "每分红基数对应的税前现金红利金额；币种及金额单位须核实", "type": "number"},
            "effective_date": {"description": "分红事件生效日", "type": "string", "logical_type": "date"},
            "ex_dividend_date": {"description": "除权除息日", "type": "string", "logical_type": "date"},
            "payable_date": {"description": "派息日", "type": "string", "logical_type": "date"},
            "round_lot": {"description": "分红金额所对应的股数基数，非交易手数定义", "type": "number", "unit": "股"}
          }
        },
        "split": {"description": "拆分或送转对象，具体字段按实际数据补齐", "type": "object", "group": "event.corporate_action.split"},
        "share_transformation": {"description": "前驱证券到后继证券的换股映射", "type": "object", "group": "event.corporate_action.share_transformation"},
        "listing": {"description": "上市事件及其子字段", "type": "object", "group": "event.lifecycle"},
        "delisted_date": {"description": "退市日期", "type": "string", "logical_type": "date", "group": "event.lifecycle"}
      }
    }
  }
}
```

is_st 和 is_suspended 是 events 内的布尔子字段，不应移到外层。多类型事件并列；同日多条记录合法。如生产者支持同类型多次事件，应保留各条记录或明确真实数组结构，不覆盖丢失，禁止迁移擅自把对象改为数组。

### 8.4 财务三表分组示例

当前财务 statement/index.json 为一个平铺宽表，公共键例如 instrument、report_period_end、disclosed_on、is_comparative、version_id；财务指标也在顶层。以下为一个包含代表字段的独立缩小示例，正式文件的 fields 必须覆盖完整真实索引。不能因展示按三表分组而拆成三份 Parquet、重命名真实指标、移动成 JSON 对象或重复维护字段列表。

```json
{
  "schema_version": 1,
  "groups": {
    "identity": {"label": "标识及报告版本"},
    "balance_sheet": {
      "label": "资产负债表",
      "groups": {
        "assets": {
          "label": "资产",
          "groups": {
            "current": {"label": "流动资产"},
            "non_current": {"label": "非流动资产"},
            "total": {"label": "资产合计"}
          }
        },
        "liabilities": {
          "label": "负债",
          "groups": {
            "current": {"label": "流动负债"},
            "non_current": {"label": "非流动负债"}
          }
        },
        "equity": {"label": "所有者权益"}
      }
    },
    "income_statement": {
      "label": "利润表",
      "groups": {
        "revenue": {"label": "营业收入"},
        "cost": {"label": "成本费用"},
        "profit": {"label": "利润"}
      }
    },
    "cash_flow_statement": {
      "label": "现金流量表",
      "groups": {
        "operating": {"label": "经营活动"},
        "investing": {"label": "投资活动"},
        "financing": {"label": "筹资活动"},
        "cash_balance": {"label": "现金及现金等价物"}
      }
    }
  },
  "fields": {
    "instrument": {"description": "标的代码", "group": "identity"},
    "report_period_end": {"description": "财务报告期末日", "group": "identity"},
    "disclosed_on": {"description": "该财报版本的披露日期", "group": "identity"},
    "is_comparative": {"description": "是否为比较期记录", "group": "identity"},
    "version_id": {"description": "财报版本标识，解释以生产口径为准", "group": "identity"},
    "cash_and_bank_balances": {"description": "货币资金", "group": "balance_sheet.assets.current"},
    "intangible_assets": {"description": "无形资产", "group": "balance_sheet.assets.non_current"},
    "total_assets": {"description": "资产总计", "group": "balance_sheet.assets.total"},
    "short_term_borrowings": {"description": "短期借款", "group": "balance_sheet.liabilities.current"},
    "long_term_borrowings": {"description": "长期借款", "group": "balance_sheet.liabilities.non_current"},
    "total_equity": {"description": "所有者权益合计", "group": "balance_sheet.equity"},
    "operating_revenue": {"description": "营业收入", "group": "income_statement.revenue"},
    "operating_cost": {"description": "营业成本", "group": "income_statement.cost"},
    "net_profit": {"description": "净利润", "group": "income_statement.profit"},
    "cash_received_from_sales_and_services": {"description": "销售商品、提供劳务收到的现金", "group": "cash_flow_statement.operating"}
  }
}
```

行业专用科目可按真实口径再细分银行、保险、证券等组；每个实际字段只注释一次。金额单位、合并/母公司口径、流量周期、比较期及财报修订版本必须查生产映射，未知不填。披露日与报告期末是不同维度；按已声明归档日选择包，不用报告期替代披露日进行点时查询。

工作台字段页建议有「字段路径｜名称｜类型｜单位｜可空｜说明｜默认值」列；树可展开任意层数，支持全文搜索。财务按展示分组展开；事件按真实 fields 树展开，可显示分组并用完整路径定位。可选项缺省用短横线或“未知”，不显示假默认值。默认值来自 state.json 对相应字段的匹配，不重复录入 schema。

## 9. 可选 state.json：可重放默认状态

与 schema 独立，数据集可以没有 schema 而有明确状态路径。v6 采用 state 文件独立 schema_version=2（避免沿用 v1 裸键的含混位置）：

```json
{
  "schema_version": 2,
  "default_state": {
    "/events/is_st": false,
    "/events/is_suspended": false
  }
}
```

此文件仅允许 schema_version、default_state 和可选 baseline_date。baseline_date 是发布者明确断言默认状态开始适用的归档日（ISO 日期），并非覆盖摘要；只有存在可靠的实体适用范围及初始化证据时才设置，且该日须有明确覆盖。它可与 provided_range 不同。省略时不得把 provided_range 当作基线。default_state 必须是非空对象，键为从真实记录根出发的 RFC 6901 JSON Pointer，非空、首个 token 为 index.fields 中真实列，~0 表示 ~、~1 表示 /。实际 JSON 文本列先逻辑解码；原生 struct 直接访问。仅支持对象字段路径，路径不得穿过数组或动态 map 键；顶层布尔列可以用 /is_active。不能猜测裸字段属于哪个 JSON 对象或哪个财务分组。值仅 JSON true/false。若 schema 存在，路径及布尔类型应与声明相符；无 schema 时在实际数据/发布校验确认。state 只声明需要重放的布尔状态，不为分红、价格、数值、缺失记录填充 0；不改变原始 Parquet。

重放规则：
1. 有 instrument_column 时按实体独立回放；无标的维度时按数据集单一状态流回放。状态初始使用默认值，仅在已知可靠观测起点及适用对象范围内。存在 baseline_date 时，以该日与实体可靠进入适用范围日期的较晚者作为初始候选日；该日有覆盖方可初始化。省略 baseline_date 时，只允许在能够由真实记录或业务适配器确定实体首次进入适用范围的日期初始化；无标的单流若没有可靠初始化日期则不推断。不能以 provided_range 代替可靠基线。
2. 起始历史的适用范围由证据/业务适配器确定（股票可用上市、退市信息等），未知生命周期不应由核心库猜测。默认值并非证明某个实体此前的真实状态；发布 state.json 代表发布者对已声明默认值含义负责；只有按上一步明确建立初始化基线、并验证所需覆盖时才可以作为确定状态。没有可靠基线时未知，直到有明确布尔事件建立该路径的值。
3. 本行明确 true/false 才更新该路径；路径缺失不改变；null 不是 false，不覆写且报告无有效状态值。空记录/非状态事件不重置其他状态。
4. 在已确认覆盖的零日及有记录但无该路径变更的日期延续可确定的旧值。遇到 unknown、缺失已发布数据、不可用文件等缺口，受影响状态降为 unknown；新的明确状态事件可单独恢复该路径。
5. 归档/查询日的生效口径必须符合发布者定义。通用默认重放按已确定归档日处理当日事件，只有 data contract 明确的真实生效时点才可用业务适配器延后；严禁提前使用公告后的未知状态。区间查询需要回放起点之前的必要历史。
6. 同日多条事件合法。如果同一实体、同一路径出现互相矛盾的布尔更新，必须有可靠业务时间或序列确定先后；没有稳定业务顺序时报冲突/未知，不能用 Parquet 任意物理顺序静默覆盖。若多次一致则可确认最终状态。
7. 状态结果及“已知/未知/不适用”由计算得出，不新增重复状态历史文件。状态功能异常不妨碍正常原始记录查询和下载。

迁移 v5 state.json 时显式把两个证券标志从裸键映射为 /events/is_st、/events/is_suspended，保留 false 默认含义。其他数据集必须逐一确认实际路径，不按名字猜测。

## 10. 发布、封档、修订和原始分发

### 10.1 发布与按自然周期封档

| 场景 | 规则 |
|---|---|
| 日非空 | 生成/登记原文件、校验身份、写日包描述 |
| 日已确认全空 | 不生成 Parquet，在无包覆盖时写 period_states 日键 |
| 日未知 | 不声明 0，等待补采 |
| 月非空完整封档 | 月结束且每个自然日均有证据；汇总实际子包及零日，保留全部日计数 |
| 年非空完整封档 | 年结束且全年每个自然日均有证据；核对月/日包及空期，不重复读取同一日期 |
| 整月/整年空 | 只保存最大空周期的 0 |
| 历史部分月/年 | 可直接登记真实非空文件，但缺日仍未知，不宣称完整封档 |
| 活跃月/年包部分缺口补齐 | 更新该包描述的零日证据；有新增记录则重制该包或精确拆分替换，禁止叠加活跃日包 |

必须先回追缺口与子包最新修订，再决定封档；逐日对照证据和原文件验证总数。完整封档要求周期结束且自然周期每一日都有确定声明，不能通过缩小 provided_range 放过缺口。不强制把部分时期生成为满包；历史首尾覆盖不全的可保留部分月/年。跨日期的静态快照须保证映射准确。

生成父包时按归档日收集实际文件与行，保持记录语义及版本；无记录日从可靠声明带入 0。零日原来在 period_states 的，进入父包后由 daily_rows 持有，同一次发布移除原零键及活跃子包；根索引仅注册父包。若仍有不存在的日期证据自动完整封档失败。父包可包含某日多条财报版本或事件记录，不能盲用 instrument/date 去重（非通用唯一主键）；也不能重复拼接同一日期的不同层级包。

### 10.2 配方 rollup 与身份

保留既有可选 rollup 结构（归档输入来源记录，不是另一套覆盖）：

```json
{
  "format": "fqdb-parquet-v1",
  "pyarrow": "26.0.1",
  "piece_size": 262144,
  "inputs": [
    {
      "period": "202610",
      "sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
      "info_hash": "2222222222222222222222222222222222222222"
    }
  ]
}
```

历史 fmt/pyarrow/piece_size 按现有正式编码合同（不得改写既有配方）。inputs 按时期排序且不重叠，每项 period 合法且为父期内部严格子期，sha256 64 位、info_hash 40 位小写十六进制。子包为实际参与的精确身份，不要求仍在活跃根清单中；不接受路径、命令、任意执行配置。没有可靠配方的历史包不虚构 rollup。此示例身份为演示。

文件相同且仅修订 JSON 元数据时原路径、磁力、sha256、size_bytes 保持原值。真实文件字节变化必须重新计算所有统计和 SHA-256，并重新生成匹配新文件的种子；不得复用不匹配的旧身份。同一周期可有历史版本，但活跃版本唯一。旧版不代表新版已经下载，旧原文件可按既有缓存策略保留，未经授权不自动物理删除。
客户端获取父包只能使用当前原文件或原磁力分片续传；不能自行将持有的日包重编码为月包以冒充原件。拥有全部子包并不意味着拥有父包原始字节。

## 11. 查询、工作台及本地可用性

### 11.1 覆盖事实与传输状态分离

| 声明 | 本地情况 | 展示 |
|---|---|---|
| rows>0 | 当前原文件通过必要校验并可用 | 就绪 |
| rows>0 | 正在获取当前包 | 正在下载 |
| rows>0 | 识别到已有旧版本 | 需替换（传输中可显示进度） |
| rows>0 | 有有效描述但未持有原文件 | 未下载 |
| rows>0 | 描述损坏、下载失败、校验不通过 | 目录/任务错误，记录数声明不能变成 0 |
| 已明确 0 | 不需要任何文件 | 无数据（已确认 0 / 无增量） |
| 无声明 | 任意 | 未知 / 未声明（覆盖缺口） |

正数、0、unknown 是目录层状态；就绪、下载、需替换、损坏等是本地对非空包的状态。不用一个枚举混淆二者。月年可实时汇总日覆盖状态、记录数、已知日/未知日及本地可用性；所有自然日确定才显示完整覆盖，全部已知非空包在本地通过校验且其余确认 0 才显示整个周期可用。已经确认零的自然周期不创建下载任务，也不算缺口。全部由现有事实派生，不落盘重复公共元数据。页面可对封档实体与按日统计汇总做明确区分。

### 11.2 查询语义

- 日期范围首尾包含，允许超出 provided_range 或包首尾实际记录日期；对请求自然周期与活跃包相交的部分查证逐日覆盖并选择所需包，不按提供范围硬拒绝。缺包可触发下载或明确提示，不能把本地缺文件伪装为数据已确认为空。
- 目录查询与真实数据查询分离。查询未声明日期返回对应 unknown/缺口诊断，确认 0 返回零记录并带空状态，已发布但本地不可用返回未就绪诊断；返回结构应能区分这些情况，允许明确标记的部分结果。禁止静默把三种都表现为“无数据”。
- 未指定标的筛选表示所有记录。无 instrument_column 的数据集正常查询；传入标的筛选时明确提示该维度不适用，不隐式返回空。无 time_column 仍支持归档日期筛选；传入针对不存在的记录时间维度的细粒度时间过滤则明确报不支持。
- 默认 date 范围过滤按归档日（第 7.4 节）；可另行按真实 time_column 时间戳细筛，必须文档化 API 参数及区别。带时区时间戳使用可靠时间解释，不改原始时间值。财报的 report_period_end、disclosed_on 等可作为独立真实字段过滤。
- 只读取活跃包一次；不得重复扫描父子包。保留同日多条事件、多个版本、合法重复业务记录；未声明业务唯一键则不能自动去重。
- 原字段选择、排序、条件查询按真实列工作，分组不是查询字段。序列化日期/时间为 ISO 文本，十进制和超 JS 安全整数为字符串；嵌套值保留实际结构或原始 JSON string，工作台可视化时按声明解码，CSV 用 JSON 文本序列化嵌套值。不改变 SDK 原始数据读取合同。
- schema 不存在、说明缺失或业务分组不识别时不能阻断符合基本协议的数据集。说明有错误时单独显示说明校验告警并停用错误说明，不隐藏真实字段。

## 12. 多来源、labels、公开目录同步与独立接入

```json
{
  "cn": "中国",
  "global": "全球",
  "stock": "股票",
  "macro": "宏观",
  "base": "行情",
  "finance": "财务",
  "info": "信息",
  "indicator": "指标",
  "1d": "日K",
  "1m": "分钟K",
  "monthly": "月度",
  "statement": "财务报表",
  "event": "事件"
}
```

可选 labels.json 采用全局扁平单段字典，键值为合法单级目录标识→显示名；按 `/` 拆解路径后逐节点精确匹配，未命中保留原标识，不区分节点深度或所属市场。name 为数据集描述名；labels 仅用于界面展示，不决定 scope 或本地路径。不同来源的 labels.json 相互隔离。easytier.json 沿用组网独立配置，非数据集接入条件。

- 支持从 HTTP(S) 原始 JSON 地址、本地目录、GitHub Raw、合法单份导入接入；root URL 形如 https://raw.githubusercontent.com/OWNER/REPO/COMMIT_OR_BRANCH/catalog/index.json。第三方可只注册一个数据集及必要包描述，完全不依赖官方市场合同、供应商或 labels/schema/state。
- 刷新必须先抓取有一致版本的根与所有必需文件，校验路径、协议、引用、覆盖、来源冲突，再原子替换本地受管快照；Git 源尽量绑定同一 commit，HTTP 源推荐不可变版本目录配合发布入口切换。不能混用新旧并假称成功；必需文件缺失或超时应保留上次完整快照，报告错误。
- 同一数据根，同一受管路径仅一份内容。独立来源的不同内容冲突拒绝，互补包只在数据集基础定义兼容、合并后的活跃包/空期无冲突且同一字段说明所有权一致时接入；不得用任意来源覆盖他人内容。相同内容可以记录多个来源但不重复存储或查询。有不同口径/独立演化数据时采用独立 scope。
- 同一来源根快照删除条目后撤销该来源对相应受管元数据的引用；若还有其他来源持有，不能删除。手工覆盖/隐藏策略继续尊重，冲突显式提示。除用户授权外保留实际 Parquet 和已下载历史版本。
- 可选文件的明确不存在（例如可信同一快照 404）表示未提供；网络/鉴权/解析错误不同于不存在。核心目录可继续工作，报告说明错误并保留可追溯的旧说明（不得默认为当前有效说明）；源可选文件被确认为删除时清理该来源对应说明。手动导入 schema/state 必须有明确所属 scope 并验证引用。
- 订阅跟随数据集来源及当前合法包身份；新包/父包/修订触发正常更新，零期不入下载队列，不重复下载相同文件身份。工作台、CLI、SDK 对来源和覆盖采用同一解析逻辑。
- 公共目录不携带供应商密钥、私人路径、账号、合同密钥或不能再次分发的内容。README 可保存人读数据口径、许可、变更说明、更新频率、时区、业务限制；有 schema 时字段解释以 schema 为准，README 不另手工维护一份相冲突的机器字段表。
- 原有作用域会合 fqdb:rv1:、DHT 预算、静默做种、EasyTier、网络档位与独立 BUNDLE_STANDARD_DRAFT.md 不因这次目录变更而调整；本规范不启用多文件合包或新的传输协议。

## 13. v5 → v6 迁移规则

| 旧格式 | v6 |
|---|---|
| root/index.schema_version=5 | 6（根与所有数据集同步迁移） |
| 强制 instrument_column/time_column | 有真实维度时保留；不存在允许省略 |
| kind 仅 market/event，默认 market | 可选开放标识；不推断业务类型 |
| 包 start/end 实际记录范围 | 自然周期固定首尾 |
| trading_days | data_days，以 daily_rows 正数日复核 |
| 旧 daily_rows 中 0 | 保留经过证据审计的 0 |
| period_states ISO 日键: "empty" | YYYYMMDD: 0；按完整空月/空年最大压缩 |
| 未写出的日期 | 仍 unknown；禁止批量补 0 |
| provided_range | 按明确事实重算或省略；不用于拒绝访问或判定完整 |
| v5 重叠包的日/月/年优先规则 | 验证真实活跃版本；无重叠单一归属；冲突人工核实 |
| 内嵌 field_descriptions/event_types 非标字段（若存在） | 移入可选 schema.json，以实际字段树写说明 |
| state.json v1 裸键 | v2 完整 JSON Pointer，保留确证的默认值 |
| 缺 sha256/真实映射的历史包 | 必须查原文件/真实证据补齐，否则列阻塞报告；不可伪造 |
| 原 Parquet、合法磁力、真实数据行 | 保持原字节/身份/记录；本次仅迁移公开元数据 |

若旧 daily_rows 与 period_states 声明同一日 0，可在归属确定且证据可靠时消除重复；0 与正数冲突必须查真实数据来源及最新版本，不凭任意优先级选。旧年/月包内部缺少逐日声明、索引已有可证实 0 时可迁入该包 daily_rows；非空子包与父包须核对父包确实包含相同记录和版本方能只保留父包。无法核实不得丢弃子包或声称迁移成功。旧版本实际首尾记录日期可验证原语义后被自然周期边界取代，不增加独立实际日期范围字段。

迁移流程：只读全量盘点 → 在独立临时目录生成 v6 → 校验 JSON 与实际文件／可靠生产记录 → 对比全部活跃记录及身份 → 独立数据根与真实客户端联调 → 备份旧版快照 → 先发行兼容 v6 的 fqdb → 原子切换默认源 → 按计划同步部署（包括自建服务端）。未授权时不切换生产源、不发布数据、不删除文件。v5 老客户端不能直接读 v6，可在迁移期使用独立保留的 v5 快照；不在同一根索引混合两版本，也不永久维护两套业务规则。若回滚，回到匹配客户端和 v5 完整快照，按原文件身份复用缓存。

官方当前 11 个数据集全部按同一协议接入：cn/etf/base/{1d,1m}、cn/future/base/1d、cn/index/base/{1d,1m}、cn/lof/base/{1d,1m}、cn/stock/base/{1d,1m}、cn/stock/info/event、cn/stock/finance/statement。实际迁移时重新从当前根索引盘点，不硬编码数量或依赖上述示例。

## 14. 接入验证与最低验收

新旧发布命令（catalog import/describe/check/export、publish、aggregate）、Java 目录同步和验证、Python SDK/CLI、工作台订阅/下载/查询必须使用一致 v6 规则。保留现有接口有效行为；确有必要新增的归档日期参数或状态诊断要统一文档与测试。发布者生成标准化 Parquet，再生成描述与根索引；不能把手工示例磁力真实发布。

验收场景至少包括：

- 公历闰年 2012/2024、非闰年 1900/2100、2 月、跨月和跨年；完整日/月/年边界，历史首日不等于自然周期首日。
- 正数日、0 日、unknown、全空月/年、未到来日期、压缩/解压 round-trip、0→正数修订、包内空日迁入、父子重叠拒绝、缺口阻断完整封档。
- 已有 ETF 2012：原始磁力、SHA、行数与所有逐日计数无变化；1 月 1–3 日访问结果为已确认 0。
- 股票事件多类型同日、同日重复合法记录、默认状态路径、unknown 状态不可推断、财报多版本和任意三层/更深字段分组。
- 自建无标的宏观、无时间字段静态、两者皆无、多快照、夜盘交易日归属、时区边界；缺少可信归档映射明确报错。
- 缺 schema/state/labels 的独立目录也能下载与查原字段；可选说明错误只影响说明/状态功能；版本不兼容有清楚的错误。
- 目录解析、导入导出、来源冲突、刷新失败保留快照、篡改/损坏/旧版本状态、路径穿越、可选文件明确删除与网络失败区分。
- 在隔离的发布端、读端、接力端验证真实下载、核对 SHA-256、再做种，证明目录不依赖官方来源；有条件对 Windows/Linux 和部署目标分别运行测试。
- 不为真实事件日的含义、财务单位、记录完整性或未声明日期制造假数据。任何未验证的迁移阻塞、异常或未执行测试如实记录。
