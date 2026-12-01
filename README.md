# FreeQuantDB

FreeQuantDB 提供量化行情下载、订阅更新和本地查询。数据以 Parquet 保存，可用 Python 离线读取。

数据由 Tushare、AKShare、东方财富、同花顺、Wind、币安、富途牛牛等多个数据源整理而来，仅供学术研究与交流，严禁商用。

## 快速上手

需要 Python 3.11+。在终端中安装并启动管理网页：

```bash
pip install fqdb
fqdb gateway
```

打开网页后，点击「更新磁力链接」，进入「数据集」，选择需要的数据包下载。例如选择 A 股日线的 2005 年数据包。下载完成后，可在数据集详情的「行情查询」中预览行情。

也可以用 Python 下载并读取数据，例如下载 2005 年 A 股日线，再读取其中一天：

```python
import fqdb

# 1. 更新磁力目录并下载 2005 年数据
fqdb.catalog.refresh()
fqdb.download("cn/stock/base", frequency="1d", year=2005)

# 2. 读取已下载的数据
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

<table>
<thead>
<tr><th>产品</th><th>数据类型</th><th>数据集</th><th>频率</th><th>开始时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;</th><th>结束时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;</th><th>包含字段</th></tr>
</thead>
<tbody>
<tr><td rowspan="4"><code>stock</code></td><td rowspan="2"><code>base</code></td><td><code>cn/stock/base</code></td><td>1d</td><td>2005-01-04</td><td>2025-12-31</td><td>开高低收、<br>成交量/额、<br>前收</td></tr>
<tr><td><code>cn/stock/base</code></td><td>1min</td><td>—</td><td>—</td><td>—</td></tr>
<tr><td><code>finance</code></td><td>—</td><td>—</td><td>—</td><td>—</td><td>—</td></tr>
<tr><td><code>dividend</code></td><td>—</td><td>—</td><td>—</td><td>—</td><td>—</td></tr>
<tr><td rowspan="2"><code>etf</code></td><td rowspan="2"><code>base</code></td><td><code>cn/etf/base</code></td><td>1d</td><td>2005-02-23</td><td>2025-12-31</td><td>开高低收、<br>成交量/额、<br>前收</td></tr>
<tr><td><code>cn/etf/base</code></td><td>1min</td><td>—</td><td>—</td><td>—</td></tr>
<tr><td><code>lof</code></td><td><code>base</code></td><td><code>cn/lof/base</code></td><td>1d</td><td>2005-01-04</td><td>2025-12-31</td><td>开高低收、<br>成交量/额、<br>前收</td></tr>
<tr><td><code>index</code></td><td><code>base</code></td><td><code>cn/index/base</code></td><td>1d</td><td>2005-01-04</td><td>2025-12-31</td><td>开高低收、<br>成交量/额、<br>前收</td></tr>
<tr><td rowspan="2"><code>future</code></td><td rowspan="2"><code>base</code></td><td><code>cn/future/base</code></td><td>1d</td><td>2005-01-04</td><td>2025-12-31</td><td>开高低收、<br>成交量/额、<br>前收、结算价、<br>前结算价、持仓量、<br>涨停价、跌停价</td></tr>
<tr><td><code>cn/future/base</code></td><td>1min</td><td>—</td><td>—</td><td>—</td></tr>
</tbody>
</table>

### 币安 `binance`

| 产品 | 数据类型 | 数据集 | 频率 | 开始时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; | 结束时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; | 包含字段 |
| --- | --- | --- | --- | --- | --- | --- |
| `spot` | — | — | — | — | — | — |
| `future` | — | — | — | — | — | — |
| `option` | — | — | — | — | — | — |
| `contract` | — | — | — | — | — | — |

### 美国市场 `us`

| 产品 | 数据类型 | 数据集 | 频率 | 开始时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; | 结束时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; | 包含字段 |
| --- | --- | --- | --- | --- | --- | --- |
| `stock` | — | — | — | — | — | — |
| `index` | — | — | — | — | — | — |
| `future` | — | — | — | — | — | — |
| `option` | — | — | — | — | — | — |

## 文档与许可

[管理网页](docs/DASHBOARD.md) · [数据格式与目录](docs/MARKET_DATA.md) · [Python 与开发环境](docs/PYTHON_SUPPORT.md) · [架构](docs/ARCHITECTURE.md)

软件采用 [Apache-2.0](LICENSE) 许可。
