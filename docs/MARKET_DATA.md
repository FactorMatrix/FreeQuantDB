# 数据包格式

FreeQuantDB 管理符合约定的 Parquet 数据包。数据集由任意层级的 `scope` 目录路径及对应 `index.json` 契约确定，分包期间由包路径确定。详见 [术语表](GLOSSARY.md)。

## 目录结构

默认数据根目录是 `~/.fqdb`。运行 `fqdb gateway -d ~/fqdb_data` 可指定根目录并保存该路径。

数据包相对于根目录的路径为 `data/<scope>/<数据包相对路径>`（例如四级行情路径 `data/cn/stock/base/1d/2005/2005.parquet` 或五级币安路径 `data/crypto/binance/spot/base/1m/...`）。分包周期和文件名以各数据集的目录为准。

以下是 A 股 2005 年日线包的目录示例。

```text
catalog/cn/stock/base/1d/index.json
catalog/cn/stock/base/1d/2005/2005.parquet.json
data/cn/stock/base/1d/2005/2005.parquet
```

数据集索引记录字段、标的列和时间列。包说明记录实际日期范围、行数、标的数、交易日数、字节数和磁力链接。手工维护的本地包可以省略磁力链接。

## 内置行情字段

| 频率 | 字段 |
| --- | --- |
| 日线通用 | `instrument`、`trading_date`、`open`、`high`、`low`、`close`、`volume`、`amount`、`prev_close` |
| 股票、ETF、LOF、期货日线的涨/跌停价 | `limit_up`、`limit_down` |
| 期货日线扩展 | `settlement`、`prev_settlement`、`open_interest` |
| 分钟 | `instrument`、`datetime`、`open`、`high`、`low`、`close`、`volume`、`amount` |
| ETF 分钟扩展 | `iopv`，份额参考净值，可为空 |
| 期货分钟扩展 | `open_interest`，该分钟的持仓量 |

`instrument` 是字符串，`trading_date` 是日期，`datetime` 含时区，量价字段是双精度数值。Python 的 `fqdb.load` 优先读本地文件，按请求的日期范围补齐已发布的包。`auto_download=False` 可用于离线读取。分钟包通过 Parquet 文件中的行组索引记录交易日归属，交易日内按 `instrument` 和 `datetime` 排序。缺少可信交易日证据时，所属交易日显示为待核对。

各市场分钟包的实际字段以其数据集索引为准。ETF 和期货的扩展列排在基础八列之后，指数和 LOF 分钟使用基础八列。夜盘的 `datetime` 保存实际时间戳。按交易日查询时使用已声明的行组归属，例如跨零点后的一行可以继续属于夜盘开盘当日。

股票分钟从 2005 年开始提供，首个有记录的交易日为 2005-01-04。`instrument` 与股票日线采用相同的命名规则，例如 `000001.SZ` 与 `600000.SH`。分钟包只包含已有的分钟记录，停牌时已有的 K 线保留原值。

期货 `instrument` 包含合约代码和交易所后缀。大商所 `L`、`PP` 和 `V` 的月均价合约保留代码中的 `F`，例如 `L2602F.DCE`。[期货日线字段口径](../catalog/cn/future/base/1d/README.md)

指数日线的量价字段保留各指数的口径，`close` 是必填的正数点位。开、高、低、前收盘参考点位和量额缺失时以 Parquet 空值表示。指数代码可使用 `.INDX` 命名空间。[指数日线覆盖与字段](../catalog/cn/index/base/1d/README.md)

## 下载与校验

官方磁力说明可同步到本机，也可从同结构的镜像或本地文件导入。下载完成采用 BitTorrent 分片校验结果。可在包详情点击「校验本地哈希」离线复检文件。使用 `fqdb catalog check cn/stock/base/1d/2005/2005.parquet.json` 可比较 A 股 2005 年包的实际字段、行数和日期覆盖。[数据下载](../catalog/README.md)

## 股票数据分类规划（待实现）

本节记录后续开发的分类方案。`info`、`action`、`finance` 及下列多级数据集目前是规划，不代表数据已经发布或查询功能已经实现；现有 `cn/stock/base` 行情保持原样。

### 分类目录

```text
cn/stock/
├── base/                            # 行情
├── info/                            # 股票信息
│   ├── basic/                       # 上市、退市、交易所等
│   ├── name/                        # 股票名称变更
│   ├── st/                          # ST、*ST、撤销风险警示
│   ├── suspension/                  # 停牌、复牌
│   ├── shares/                      # 总股本、流通股本变化
│   ├── industry/                    # 行业分类
│   │   ├── sw/                      # 申万
│   │   ├── citic/                   # 中信
│   │   ├── csrc/                    # 证监会
│   │   ├── capco/                   # 中国上市公司协会
│   │   ├── csi/                     # 中证
│   │   └── gics/                    # GICS
│   └── index/                       # 指数成分股
│       ├── csi300/                  # 沪深 300
│       ├── csi500/                  # 中证 500
│       └── csi1000/                 # 中证 1000
├── action/                          # 分红与股本相关事件
│   ├── dividend/                    # 现金分红
│   ├── bonus/                       # 送股
│   ├── capitalization/              # 资本公积转增股本
│   ├── split/                       # 拆股、合股
│   └── rights_issue/                # 配股
└── finance/                         # 财务数据
```

每个末级分类规划为独立数据集，例如 `cn/stock/info/name`、`cn/stock/info/industry/sw` 和 `cn/stock/action/dividend`，使用者可按需选择和下载。具体字段、数据覆盖及可提供的分类以实际发布的数据集说明为准。

### 股票信息：按变化记录

- `basic` 记录上市、退市、交易所等信息；`name`、`st`、`suspension` 分别记录名称、风险警示、停复牌状态变化。
- `shares` 记录总股本、流通股本等状态变化；它描述变化后的股本状态，`action` 则记录分红送转等具体事件。
- `industry` 按标准分别存放，保留行业代码、名称、所属层级和标准版本。同一标准的各级行业可放在同一条记录中；各标准的层级不强行统一。
- `index` 按指数分别记录成分股的加入、剔除等变化，成分股权重如有提供，应说明其更新口径。

名称、ST、停复牌、股本、行业及指数成分均只在首次获得可信状态或状态变化时记录，不为未变化的股票逐日重复写入。查询某一天的状态，需要取得该日或之前最近的一条有效记录；区间开始前的历史状态未下载或无可信记录时，应标为未知，不能默认正常或直接使用当前状态。

保留可获得的生效日期、公布时间和更正信息。生效时间与信息可获得时间可能不同；历史回测需要按可获得时间判断是否可以使用，缺失时间不得凭空推断。日级记录只能表达日期，盘中停复牌等具体时点需要更精细的时间数据。

### 分红与股本事件

| 数据集 | 内容 |
| --- | --- |
| `action/dividend` | 现金分红，例如每股税前分红金额。 |
| `action/bonus` | 送股及其比例。 |
| `action/capitalization` | 资本公积转增股本及其比例。 |
| `action/split` | 拆股、合股及股份变化比例。 |
| `action/rights_issue` | 配股比例、配股价格等。 |

各类事件按发生或更正记录，不按日重复。字段按事件类型保存相关信息，如公告日、股权登记日、除权除息日、发放日和比例；这些日期含义不同，不应合并为一个日期。金额、比例的单位及税前税后口径应在数据集说明中明确。

同一方案包含现金分红和送转股等多项内容时，分别存入对应数据集，并使用稳定的方案标识关联；缺少可信关联信息时，不应仅凭同日或同一股票推断为同一方案。同一股票同日可以有多条事件。

### 事件类路径与分包

信息和事件类数据集直接以各自 `scope` 路径发布，无需独立 `frequency` 字段，也不必附加固定末级段；日期或时间精度由数据集 `index.json` 的时间列说明，不意味着每天都有一条记录。年、月、日包继续使用 `YYYY.parquet`、`YYYYMM.parquet`、`YYYYMMDD.parquet`，`catalog/` 与 `data/` 的相对路径保持一致。例如：

```text
data/cn/stock/info/industry/2025/2025.parquet
catalog/cn/stock/info/industry/2025/2025.parquet.json
data/cn/stock/info/event/2025/2025.parquet
catalog/cn/stock/info/event/2025/2025.parquet.json
```

确认某日没有新增事件时，不必生成空 Parquet；可沿用共享标准的无增量声明。未确认、未发布或不提供的日期不能误记为无增量。具体分包日期所依据的时间列由对应数据集定义。

## 数字货币市场占位说明（`crypto`）

`catalog/crypto/binance/` 定义了 13 个对标 QuantConnect LEAN 1m/1h 回测的数据集占位（现货 5 个、合约 8 个），当前**不包含真实数据、磁力链接、覆盖日期或 `period_states`**，统一使用 `UTC` 时区，不进行股票式复权。

### 目录与 LEAN 模型对照

| FQDB 数据集 | LEAN 类型 / 模型 | 回测用途 |
| --- | --- | --- |
| `crypto/binance/{spot,future}/base/{1m,1h}` | `TradeBar` | 成交行情（前 7 列对应基础 OHLCV+成交额，保留原始成交笔数与主动买入量/额） |
| `crypto/binance/{spot,future}/quote/{1m,1h}` | `QuoteBar` | 买卖报价（`bid_size`/`ask_size` 对应 LEAN `LastBidSize`/`LastAskSize`，即周期末笔最优挂单量，非累计成交量） |
| `base` + `quote` | `FillModel` | 订单撮合（买入参考 Ask、卖出参考 Bid） |
| `crypto/binance/future/mark_price/{1m,1h}` | 扩展风险估值数据 | 标记盈亏、保证金风控与强平判断（不直接作为普通订单成交价） |
| `crypto/binance/future/funding_rate` | `MarginInterestRate` / `BinanceFutureMarginInterestRateModel` | 按实际历史结算时间记录实际资金费率（不强制固定 8 小时，不填充插值） |
| `crypto/binance/{spot,future}/info/event` | `SymbolProperties` / `FeeModel` / `BuyingPowerModel` / `MarketHours` / `Security` | 统一事件化记录标的基础属性、交易限制、保证金与杠杆规则、公共费率及生命周期事件（复用 `schema_version=6` 的 `instrument`/`date`/`events` 协议） |

### 已知协议与数据源边界记录

1. **时间戳语义（开始 vs 结束）**：Binance 官方 `klines`/`markPriceKlines` 含 `open_time` 与 `close_time`；后续数据落库时须在配套说明中固化 `datetime` 为 K 线结束时间（与 LEAN bar-end 语义一致）或显式偏移规则，严禁回测提前读取未收盘 K 线。
2. **`info/event` 日内规则变更精度**：当前 v6 事件协议使用 `time_column: "date"`（日期级），无法直接表达日内精确到秒/分钟的规则调整、临时停复牌或杠杆/费率切换；本轮不擅自修改公共事件协议，记录为后续协议演进议题。
3. **`funding_rate` 结算价格对齐**：`funding_rate` 仅记录 `(instrument, datetime, funding_rate)`；若资金费用精确计算需要结算瞬间（整点毫秒级）标记价格，而 `mark_price` 仅聚合至 1m/1h，可能存在对齐误差；本轮不擅自新增结算价字段或数据集。
4. **Binance 历史公开数据限制（`data.binance.vision`）**：
   - `klines`、`markPriceKlines`、`fundingRate` 在 `data.binance.vision` 提供较完整的历史月包/日包（U 本位 `um`、币本位 `cm`、现货 `spot`）。
   - `bookTicker` 现货历史档位在部分时期已停止维护或覆盖不全，合约仅覆盖部分历史周期；缺少真实历史报价时严禁使用 `TradeBar` 伪造 `QuoteBar`、人为构造固定价差或用成交量替代挂单量。
   - `exchangeInfo` 仅返回当前规则，不提供完整历史规则快照，后续历史构建不得用当前规则伪造历史 `info/event`。
5. **成交量/额单位区分**：现货、U 本位、币本位合约的 `volume`、`amount`、`taker_buy_volume`、`taker_buy_amount` 计价币种不同（base coin / quote coin / contract count），禁止混用。

### 目录扩展原则

FreeQuantDB 已支持任意合理层级 `scope` 目录结构与独立 `index.json` 数据集边界（含上述多级事件、数字货币及第三方自定义目录）。这些扩展不改变既有行情的数据集路径、已发布包内容和原磁力身份。新数据集的具体字段、覆盖范围和发布状态在实现并核验后再更新文档。
