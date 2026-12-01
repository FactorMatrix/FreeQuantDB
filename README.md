# FreeQuantDB

FreeQuantDB 提供量化行情下载、订阅更新和本地查询。数据以 Parquet 保存，可用 Python 离线读取。

## 快速上手

需要 Python 3.11+。在终端中安装并启动管理网页：

```bash
pip install fqdb
fqdb gateway
```

打开网页后，点击「更新磁力链接」，进入「数据集」，选择需要的数据包下载。例如选择 A 股日线的 2005 年数据包。下载完成后，可在数据集详情的「行情查询」中预览行情。

也可以用 Python 读取下载的数据：

```python
import fqdb

df = fqdb.load("cn/stock/base", frequency="1d", start="2005-01-04", end="2005-01-04")
print(df.head())
```

## 自动更新

订阅默认每 3 小时检查一次磁力目录。仅同步目录时，数据集可留空。

在网页的「传输 → 传输设置」选择数据集和频率，勾选「自动下载新数据包」，点击「保存订阅」。留空日期可跟进新包和修订，指定日期可补齐该范围内已发布的数据。已有的相同数据会跳过。

也可以用命令行订阅 A 股日线。

```bash
fqdb subscribe cn/stock/base --frequency 1d --download
```

## 数据列表

| 数据 | 数据集 | 频率 | 已上线范围 | 包含字段 | 预计上线时间 |
| --- | --- | --- | --- | --- | --- |
| A 股基础行情 | `cn/stock/base` | 日线 `1d` | 2005-01-04 至 2025-12-31 | `instrument`, `trading_date`, OHLC, `volume`, `amount`, `prev_close` | |
| A 股基础行情 | `cn/stock/base` | 分钟 `1m` | 暂未上线 | — | |
| ETF 基础行情 | `cn/etf/base` | 日线 `1d` | 2005-02-23 至 2025-12-31 | `instrument`, `trading_date`, OHLC, `volume`, `amount`, `prev_close` | |
| ETF 基础行情 | `cn/etf/base` | 分钟 `1m` | 暂未上线 | — | |
| LOF 基础行情 | `cn/lof/base` | 日线 `1d` | 2005-01-04 至 2025-12-31 | `instrument`, `trading_date`, OHLC, `volume`, `amount`, `prev_close` | |
| 指数基础行情 | `cn/index/base` | 日线 `1d` | 2005-01-04 至 2025-12-31 | `instrument`, `trading_date`, OHLC, `volume`, `amount`, `prev_close` | |
| 国内期货基础行情 | `cn/future/base` | 日线 `1d` | 2005-01-04 至 2025-12-31 | `instrument`, `trading_date`, OHLC, `volume`, `amount`, `prev_close`, `settlement`, `prev_settlement`, `open_interest`, `limit_up`, `limit_down` | |
| 国内期货基础行情 | `cn/future/base` | 分钟 `1m` | 暂未上线 | — | |

OHLC 代表 `open`、`high`、`low`、`close`（开盘、最高、最低、收盘）。字段说明见[数据格式与目录](docs/MARKET_DATA.md)，部分指数行情字段可能为空。

A 股、ETF、LOF、指数和国内期货日线各发布了 2005–2025 年的 21 个年包。各数据集的行数和磁力链接见[数据下载目录](catalog/README.md)。

## 文档与许可

[管理网页](docs/DASHBOARD.md) · [数据格式与目录](docs/MARKET_DATA.md) · [Python 与开发环境](docs/PYTHON_SUPPORT.md) · [架构](docs/ARCHITECTURE.md)

软件采用 [Apache-2.0](LICENSE) 许可。
