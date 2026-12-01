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

按市场、产品和数据类型分类：`base` 为基础数据，`finance` 为财务数据。以下范围以已发布的磁力目录为准。

### 中国市场 `cn`

| 产品 | 数据类型 | 数据集 | 频率 | 已上线范围 | 包含字段 | 预计上线时间 |
| --- | --- | --- | --- | --- | --- | --- |
| 股票 | `base` | `cn/stock/base` | 1d | 2005-01-04 至 2025-12-31 | 开高低收、成交量/额、前收 | |
| 股票 | `base` | `cn/stock/base` | 1min | 暂未上线 | — | |
| 股票 | `finance` | — | — | 暂未上线 | — | |
| ETF | `base` | `cn/etf/base` | 1d | 2005-02-23 至 2025-12-31 | 开高低收、成交量/额、前收 | |
| ETF | `base` | `cn/etf/base` | 1min | 暂未上线 | — | |
| LOF | `base` | `cn/lof/base` | 1d | 2005-01-04 至 2025-12-31 | 开高低收、成交量/额、前收 | |
| 指数 | `base` | `cn/index/base` | 1d | 2005-01-04 至 2025-12-31 | 开高低收、成交量/额、前收 | |
| 期货 | `base` | `cn/future/base` | 1d | 2005-01-04 至 2025-12-31 | 开高低收、成交量/额、前收、结算价、前结算价、持仓量、涨停价、跌停价 | |
| 期货 | `base` | `cn/future/base` | 1min | 暂未上线 | — | |

### 币安 `binance`

暂无公开数据，产品和数据类型待补充。

### 美国市场 `us`

暂无公开数据，产品和数据类型待补充。

表中的 `1d`、`1min` 分别表示日线、分钟线；实际调用的频率代码为 `1d`、`1m`。字段详情见[数据格式与目录](docs/MARKET_DATA.md)，部分指数行情字段可能为空。

中国市场股票、ETF、LOF、指数和期货日线各发布了 2005–2025 年的 21 个年包。各数据集的行数和磁力链接见[数据下载目录](catalog/README.md)。

## 文档与许可

[管理网页](docs/DASHBOARD.md) · [数据格式与目录](docs/MARKET_DATA.md) · [Python 与开发环境](docs/PYTHON_SUPPORT.md) · [架构](docs/ARCHITECTURE.md)

软件采用 [Apache-2.0](LICENSE) 许可。
