# 数据下载目录

在 FreeQuantDB 的管理网页点击「更新磁力链接」，然后按数据集和日期下载。[根索引](index.json) · [官方 Raw 目录](https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB/main/catalog/index.json)

```bash
fqdb catalog refresh
fqdb download cn/stock/base/1d --year 2026
```

## 数据列表

按市场、产品和数据类型查看。`base` 为基础数据，`finance` 为财务数据。「最新时间」取已发布数据包中最后一个有记录的日期。

### （一）中国市场 `cn`

<table>
<thead>
<tr><th>产品</th><th>数据类型</th><th>数据集</th><th>频率</th><th>开始时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;</th><th>最新时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;</th><th>包含字段</th></tr>
</thead>
<tbody>
<tr><td rowspan="7"><code>stock</code></td><td rowspan="2"><code>base</code></td><td><code>cn/stock/base</code></td><td>1d</td><td>2005-01-04</td><td><!-- latest:cn/stock/base/1d -->2026-12-11</td><td>开高低收、<br>成交量/额、<br>前收、<br>涨/跌停价</td></tr>
<tr><td><code>cn/stock/base</code></td><td>1min</td><td>2005-01-04</td><td><!-- latest:cn/stock/base/1m -->2026-12-11</td><td>开高低收、<br>成交量/额</td></tr>
<tr><td><code>finance</code></td><td>—</td><td>—</td><td>—</td><td>—</td><td>—</td></tr>
<tr><td rowspan="2"><code>info</code></td><td><a href="cn/stock/info/st/index.json"><code>cn/stock/info/st</code></a><br><a href="cn/stock/info/st/state.json">状态默认值</a></td><td>事件</td><td>2005-01-04</td><td><!-- latest:cn/stock/info/st -->2026-12-09</td><td>生效日、ST 状态</td></tr>
<tr><td><a href="cn/stock/info/suspension/index.json"><code>cn/stock/info/suspension</code></a><br><a href="cn/stock/info/suspension/state.json">状态默认值</a></td><td>事件</td><td>2005-01-04</td><td><!-- latest:cn/stock/info/suspension -->2026-12-11</td><td>生效日、停牌状态</td></tr>
<tr><td rowspan="2"><code>action</code></td><td><a href="cn/stock/action/split/index.json"><code>cn/stock/action/split</code></a></td><td>事件</td><td>2005-01-04</td><td><!-- latest:cn/stock/action/split -->2026-11-10</td><td>除权日、拆合股倍数、前后股数系数</td></tr>
<tr><td><a href="cn/stock/action/dividend/index.json"><code>cn/stock/action/dividend</code></a></td><td>事件</td><td>2005-01-04</td><td><!-- latest:cn/stock/action/dividend -->2026-12-11</td><td>公告日、登记日、除息日、发放日、税前现金分红及对应股数</td></tr>
<tr><td rowspan="2"><code>etf</code></td><td rowspan="2"><code>base</code></td><td><code>cn/etf/base</code></td><td>1d</td><td>2005-02-23</td><td><!-- latest:cn/etf/base/1d -->2026-12-11</td><td>开高低收、<br>成交量/额、<br>前收、<br>涨/跌停价</td></tr>
<tr><td><a href="cn/etf/base/1m/index.json"><code>cn/etf/base</code></a></td><td>1min</td><td>2005-02-23</td><td><!-- latest:cn/etf/base/1m -->2026-12-04</td><td>开高低收、<br>成交量/额、<br>参考净值（IOPV）</td></tr>
<tr><td rowspan="2"><code>lof</code></td><td rowspan="2"><code>base</code></td><td><code>cn/lof/base</code></td><td>1d</td><td>2005-01-04</td><td><!-- latest:cn/lof/base/1d -->2026-12-11</td><td>开高低收、<br>成交量/额、<br>前收、<br>涨/跌停价</td></tr>
<tr><td><a href="cn/lof/base/1m/index.json"><code>cn/lof/base</code></a></td><td>1min</td><td>2005-01-04</td><td><!-- latest:cn/lof/base/1m -->2026-12-04</td><td>开高低收、<br>成交量/额</td></tr>
<tr><td rowspan="2"><code>index</code></td><td rowspan="2"><code>base</code></td><td><code>cn/index/base</code></td><td>1d</td><td>2005-01-04</td><td><!-- latest:cn/index/base/1d -->2026-12-11</td><td>开高低收、<br>成交量/额、<br>前收</td></tr>
<tr><td><a href="cn/index/base/1m/index.json"><code>cn/index/base</code></a></td><td>1min</td><td>2005-01-04</td><td><!-- latest:cn/index/base/1m -->2026-12-11</td><td>开高低收、<br>成交量/额</td></tr>
<tr><td rowspan="2"><code>future</code></td><td rowspan="2"><code>base</code></td><td><code>cn/future/base</code></td><td>1d</td><td>2005-01-04</td><td><!-- latest:cn/future/base/1d -->2026-12-11</td><td>开高低收、<br>成交量/额、<br>前收、结算价、<br>前结算价、持仓量、<br>涨/跌停价</td></tr>
<tr><td><code>cn/future/base</code></td><td>1min</td><td>—</td><td><!-- latest:cn/future/base/1m -->—</td><td>—</td></tr>
</tbody>
</table>

涨/跌停价对应 `limit_up`、`limit_down`。

<!-- withheld:cn/etf/base/1m -->ETF 分钟线暂缓发布 2015、2016、2017 年包。各期文件和状态见数据集目录。

<!-- withheld:cn/lof/base/1m -->LOF 分钟线暂缓发布 2013、2014、2015、2016、2017、2018、2019 年包。各期文件和状态见数据集目录。

<!-- withheld:cn/index/base/1m -->指数 分钟线暂缓发布 2007、2008、2009、2010、2011、2012、2013、2014、2015、2016、2017、2018、2019、2020、2021、2022、2023、2024、2025 年包。各期文件和状态见数据集目录。

<!-- scope:cn/index/base/1m -->指数分钟线按可用标的与发布周期提供，各标的与日期范围见[指数分钟覆盖清单](cn/index/base/1m/COVERAGE.json)。

### （二）币安 `binance`

| 产品 | 数据类型 | 数据集 | 频率 | 开始时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; | 最新时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; | 包含字段 |
| --- | --- | --- | --- | --- | --- | --- |
| `spot` | — | — | — | — | — | — |
| `future` | — | — | — | — | — | — |
| `option` | — | — | — | — | — | — |
| `contract` | — | — | — | — | — | — |

### （三）美国市场 `us`

| 产品 | 数据类型 | 数据集 | 频率 | 开始时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; | 最新时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; | 包含字段 |
| --- | --- | --- | --- | --- | --- | --- |
| `stock` | — | — | — | — | — | — |
| `index` | — | — | — | — | — | — |
| `future` | — | — | — | — | — | — |
| `option` | — | — | — | — | — | — |

## 目录维护

[数据共享与发布指南](../docs/DATA_SHARING_STANDARD.md) · [显示名称](labels.json) · [EasyTier 公共节点](easytier.json)

发布目录时会同步表格里的「最新时间」。也可以在仓库根目录运行 `python3 scripts/update_catalog_readme.py` 单独同步该列。
