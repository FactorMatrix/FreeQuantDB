<h1 align="center">FreeQuantDB</h1>

<p align="center">
  <a href="https://github.com/FactorMatrix/FreeQuantDB/actions"><img alt="CI" src="https://img.shields.io/github/actions/workflow/status/FactorMatrix/FreeQuantDB/python-compatibility.yml?branch=main&amp;label=CI"></a>
  <a href="https://pypi.org/project/fqdb/"><img alt="PyPI" src="https://img.shields.io/pypi/v/fqdb?label=PyPI"></a>
  <a href="https://pypi.org/project/fqdb/"><img alt="Downloads" src="https://img.shields.io/pypi/dm/fqdb?label=Downloads"></a>
  <a href="https://github.com/FactorMatrix/FreeQuantDB/blob/main/LICENSE"><img alt="License" src="https://img.shields.io/github/license/FactorMatrix/FreeQuantDB?label=License"></a>
  <a href="https://github.com/FactorMatrix/FreeQuantDB/stargazers"><img alt="Stars" src="https://img.shields.io/github/stars/FactorMatrix/FreeQuantDB?label=Stars&amp;color=dfb317"></a>
</p>

<p align="center">
  <a href="https://github.com/FactorMatrix/FreeQuantDB/blob/main/docs/PYTHON_SUPPORT.md"><img alt="Python" src="https://img.shields.io/badge/Python-3.11%2B-3776AB"></a>
  <a href="https://github.com/FactorMatrix/FreeQuantDB/blob/main/docs/JAVA_MIGRATION.md"><img alt="Backend" src="https://img.shields.io/badge/Backend-Spring%20Boot-6DB33F"></a>
  <a href="https://github.com/FactorMatrix/FreeQuantDB/blob/main/docs/DASHBOARD.md"><img alt="Frontend" src="https://img.shields.io/badge/Frontend-Vue%203-42B883"></a>
  <a href="https://github.com/FactorMatrix/FreeQuantDB/blob/main/docs/MARKET_DATA.md"><img alt="Data" src="https://img.shields.io/badge/Data-Parquet-007ec6"></a>
  <a href="https://github.com/FactorMatrix/FreeQuantDB"><img alt="Distribution" src="https://img.shields.io/badge/Distribution-P2P-8957e5"></a>
  <a href="https://github.com/FactorMatrix/FreeQuantDB/blob/main/docs/AI_INTEGRATION.md"><img alt="MCP" src="https://img.shields.io/badge/MCP-Supported-2ea44f"></a>
</p>

## 一、项目介绍

FreeQuantDB 是由[FactorMatrix社区](https://factormatrix.club/)维护的量化数据共享项目，致力于降低量化研究中的数据获取和维护成本。

量化研究往往需要大量历史数据。部分数据源需要付费、申请权限或限制调用频率；部分免费接口依赖网站采集，容易受到接口变化的影响。不同来源的数据格式和字段也不统一，研究者需要花费大量时间下载和整理。

FreeQuantDB 将整理后的数据保存为统一的 Parquet 格式，通过磁力链接共享。全新安装默认开启后台 P2P 共享且默认不限速上传（持续做种会消耗上行带宽与流量），关闭网页或退出脚本后后台仍会继续共享；可随时在网页「下载管理 → 共享与限速」或通过 `fqdb provider stop` / `fqdb settings --upload-limit` 暂停共享或设置上传上限。数据保存在本地，可通过 Python 离线读取和分析。

数据涉及 Tushare、AKShare、东方财富、同花顺、Wind、币安、富途牛牛等渠道，仅供学术研究与交流，严禁商用。

## 二、我们是谁

[FactorMatrix社区](https://factormatrix.club/)是由量化从业者共同建设的社区。核心成员均拥有国内外百亿级及以上私募的从业经验，涉及世kun、明h、九k、世纪qy等机构，覆盖量化研究和开发等方向。

社区还拥有顶级量化猎头资源，可以协助成员对接大型私募的量化岗位；特别优秀的人才，也有机会直接对接 DeepSeek 的相关岗位。

欢迎量化研究员、开发者和感兴趣的朋友加入讨论，一起交流数据、研究和职业发展。

## 三、快速上手

### （一）网页管理

需要 Python 3.11+。Windows x86-64、Linux x86-64 和 Linux ARM64 安装包均自带 Java 运行环境和网页，在终端中安装并启动管理网页：

```bash
pip install fqdb
fqdb gateway
```

打开网页后，点击「更新磁力链接」，进入「数据集」，选择需要的数据包下载。例如选择 A 股日线的 2005 年数据包。下载完成后，可在数据集详情的「行情查询」中预览行情。

### （二）Python 使用

```python
import fqdb

# 查询分钟行情，缺失数据自动下载（fields 默认保留数据契约声明的标的列与时间列）
df = fqdb.load("cn/stock/base/1m", start_date="2005-01-04", end_date="2026-12-09",
               instruments="000001.SZ", fields=["close", "volume"])
print(df.head())

# 下载日线数据
fqdb.download("cn/stock/base/1d", start_date="2005-01-04", end_date="2026-12-09")

# 导出为 Qlib 原生二进制格式
fqdb.load.qlib("cn/stock/base/1d", "2010-01-01", "2025-12-31", output_dir="./qlib_data")
```

### （三）Docker 部署

安装 Docker Compose 后运行，支持 x86-64 和 ARM64。默认安装目录为 `~/.fqdb`，打开最后输出的管理地址。

```bash
curl -fsSL https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB/main/install.sh | bash
```

指定安装目录时，在命令末尾传入路径。

```bash
curl -fsSL https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB/main/install.sh | bash -s -- "$HOME/fqdb"
```

## 四、自动更新

订阅默认每 3 小时检查一次磁力目录。仅同步目录时，数据集可留空。

在网页的「数据集」找到对应频率，点击「订阅」，勾选「自动下载新数据包」并保存。留空日期可跟进新包和修订，指定日期可补齐该范围内已发布的数据。已有的相同数据会跳过。

也可以用命令行订阅 A 股日线。

```bash
fqdb subscribe cn/stock/base/1d --download
```

## 五、数据列表

按市场、产品和类型查看。`base` 为基础数据，`finance` 为财务数据，`info` 为证券信息。

### （一）中国市场 `cn`

<table>
<thead>
<tr><th>产品</th><th>类型</th><th>数据集</th><th nowrap>起始日</th><th>包含字段</th><th nowrap>备注</th></tr>
</thead>
<tbody>
<tr><td rowspan="6"><code>stock</code></td><td rowspan="2"><code>base</code></td><td>股票 · 行情 · 日K<br><a href="catalog/cn/stock/base/1d/index.json"><code>cn/stock/base/1d</code></a></td><td nowrap>2005&#8209;01&#8209;04</td><td>开高低收、<br>成交量/额、<br>前收、<br>涨跌停价</td><td nowrap>✅</td></tr>
<tr><td>股票 · 行情 · 分钟K<br><a href="catalog/cn/stock/base/1m/index.json"><code>cn/stock/base/1m</code></a></td><td nowrap>2005&#8209;01&#8209;04</td><td>开高低收、<br>成交量/额</td><td nowrap>✅</td></tr>
<tr><td><code>finance</code></td><td>股票 · 财务报表<br><a href="catalog/cn/stock/finance/statement/index.json"><code>cn/stock/finance/statement</code></a></td><td nowrap>2005&#8209;01&#8209;01</td><td>资产负债表、<br>利润表、<br>现金流量表</td><td nowrap>✅</td></tr>
<tr><td rowspan="3"><code>info</code></td><td>股票 · 事件<br><a href="catalog/cn/stock/info/event/index.json"><code>cn/stock/info/event</code></a></td><td nowrap>2005&#8209;01&#8209;01</td><td>上市/退市与发行价、<br>ST 状态切换、<br>停复牌状态切换、<br>拆合股、分红</td><td nowrap>✅</td></tr>
<tr><td>股票 · 行业分类<br><a href="catalog/cn/stock/info/industry/index.json"><code>cn/stock/info/industry</code></a></td><td nowrap>2005&#8209;01&#8209;01</td><td>行业分类（中信2019、<br>申万2021、<br>聚源）</td><td nowrap>✅</td></tr>
<tr><td>股票 · 龙虎榜<br><a href="catalog/cn/stock/info/dragon_tiger/index.json"><code>cn/stock/info/dragon_tiger</code></a></td><td nowrap>2005&#8209;01&#8209;01</td><td>龙虎榜上榜明细及营业部交易明细</td><td nowrap>✅</td></tr>
<tr><td rowspan="5"><code>etf</code></td><td rowspan="2"><code>base</code></td><td>ETF · 行情 · 日K<br><a href="catalog/cn/etf/base/1d/index.json"><code>cn/etf/base/1d</code></a></td><td nowrap>2005&#8209;02&#8209;23</td><td>开高低收、<br>成交量/额、<br>前收、<br>涨跌停价</td><td nowrap>✅</td></tr>
<tr><td>ETF · 行情 · 分钟K<br><a href="catalog/cn/etf/base/1m/index.json"><code>cn/etf/base/1m</code></a></td><td nowrap>2005&#8209;02&#8209;23</td><td>开高低收、<br>成交量/额、<br>参考净值（IOPV）</td><td nowrap>✅</td></tr>
<tr><td rowspan="3"><code>info</code></td><td>ETF · 事件<br><a href="catalog/cn/etf/info/event/index.json"><code>cn/etf/info/event</code></a></td><td nowrap>2005&#8209;01&#8209;01</td><td>上市/退市、<br>拆合股、<br>分红等事件</td><td nowrap>✅</td></tr>
<tr><td>ETF · 权重<br><a href="catalog/cn/etf/info/weight/index.json"><code>cn/etf/info/weight</code></a></td><td nowrap>2005&#8209;01&#8209;01</td><td>ETF 投资组合占比（0～1 小数，占基金净资产）</td><td nowrap>✅</td></tr>
<tr><td>ETF · 持仓<br><a href="catalog/cn/etf/info/holdings/index.json"><code>cn/etf/info/holdings</code></a></td><td nowrap>2005&#8209;01&#8209;01</td><td>ETF 实际持仓数量</td><td nowrap>✅</td></tr>
<tr><td rowspan="5"><code>lof</code></td><td rowspan="2"><code>base</code></td><td>LOF · 行情 · 日K<br><a href="catalog/cn/lof/base/1d/index.json"><code>cn/lof/base/1d</code></a></td><td nowrap>2005&#8209;01&#8209;04</td><td>开高低收、<br>成交量/额、<br>前收、<br>涨跌停价</td><td nowrap>✅</td></tr>
<tr><td>LOF · 行情 · 分钟K<br><a href="catalog/cn/lof/base/1m/index.json"><code>cn/lof/base/1m</code></a></td><td nowrap>2005&#8209;01&#8209;04</td><td>开高低收、<br>成交量/额</td><td nowrap>✅</td></tr>
<tr><td rowspan="3"><code>info</code></td><td>LOF · 事件<br><a href="catalog/cn/lof/info/event/index.json"><code>cn/lof/info/event</code></a></td><td nowrap>2005&#8209;01&#8209;01</td><td>上市/退市、<br>拆合股、<br>分红等事件</td><td nowrap>✅</td></tr>
<tr><td>LOF · 权重<br><a href="catalog/cn/lof/info/weight/index.json"><code>cn/lof/info/weight</code></a></td><td nowrap>2005&#8209;01&#8209;01</td><td>LOF 投资组合占比（0～1 小数，占基金净资产）</td><td nowrap>✅</td></tr>
<tr><td>LOF · 持仓<br><a href="catalog/cn/lof/info/holdings/index.json"><code>cn/lof/info/holdings</code></a></td><td nowrap>2005&#8209;01&#8209;01</td><td>LOF 实际持仓数量</td><td nowrap>✅</td></tr>
<tr><td rowspan="3"><code>index</code></td><td rowspan="2"><code>base</code></td><td>指数 · 行情 · 日K<br><a href="catalog/cn/index/base/1d/index.json"><code>cn/index/base/1d</code></a></td><td nowrap>2005&#8209;01&#8209;04</td><td>开高低收、<br>成交量/额、<br>前收</td><td nowrap>✅</td></tr>
<tr><td>指数 · 行情 · 分钟K<br><a href="catalog/cn/index/base/1m/index.json"><code>cn/index/base/1m</code></a></td><td nowrap>2005&#8209;01&#8209;04</td><td>开高低收、<br>成交量/额</td><td nowrap>✅</td></tr>
<tr><td><code>info</code></td><td>指数 · 权重<br><a href="catalog/cn/index/info/weight/index.json"><code>cn/index/info/weight</code></a></td><td nowrap>2005&#8209;01&#8209;01</td><td>指数成分证券及权重（0～1 小数，动态证券代码映射）</td><td nowrap>✅</td></tr>
<tr><td rowspan="3"><code>future</code></td><td rowspan="2"><code>base</code></td><td>期货 · 行情 · 日K<br><a href="catalog/cn/future/base/1d/index.json"><code>cn/future/base/1d</code></a></td><td nowrap>2005&#8209;01&#8209;04</td><td>开高低收、<br>成交量/额、<br>前收、结算价、<br>前结算价、持仓量、<br>涨跌停价</td><td nowrap>✅</td></tr>
<tr><td>期货 · 行情 · 分钟K<br><a href="catalog/cn/future/base/1m/index.json"><code>cn/future/base/1m</code></a></td><td nowrap>2010&#8209;01&#8209;04</td><td>开高低收、<br>成交量/额、<br>持仓量</td><td nowrap>✅</td></tr>
<tr><td><code>info</code></td><td>期货 · 事件<br><a href="catalog/cn/future/info/event/index.json"><code>cn/future/info/event</code></a></td><td nowrap>2005&#8209;01&#8209;01</td><td>期货合约上市/退市等事件</td><td nowrap>✅</td></tr>
</tbody>
</table>

### （二）数字货币市场 `crypto`

所有时间统一使用 UTC。

<table>
<thead>
<tr><th>交易所</th><th>产品</th><th>类型</th><th>数据集</th><th nowrap>起始日</th><th>包含字段</th><th nowrap>备注</th></tr>
</thead>
<tbody>
<tr><td rowspan="13"><code>binance</code></td><td rowspan="5"><code>spot</code></td><td rowspan="2"><code>base</code></td><td>现货 · 行情 · 分钟K<br><a href="catalog/crypto/binance/spot/base/1m/index.json"><code>crypto/binance/spot/base/1m</code></a></td><td nowrap>—</td><td nowrap>开高低收、<br>成交量/额、<br>成交笔数、<br>主动买入<br>量/额</td><td nowrap>—</td></tr>
<tr><td>现货 · 行情 · 小时K<br><a href="catalog/crypto/binance/spot/base/1h/index.json"><code>crypto/binance/spot/base/1h</code></a></td><td nowrap>—</td><td nowrap>开高低收、<br>成交量/额、<br>成交笔数、<br>主动买入<br>量/额</td><td nowrap>—</td></tr>
<tr><td rowspan="2"><code>quote</code></td><td>现货 · 买卖报价 · 分钟K<br><a href="catalog/crypto/binance/spot/quote/1m/index.json"><code>crypto/binance/spot/quote/1m</code></a></td><td nowrap>—</td><td nowrap>买一/卖一<br>开高低收、<br>报价数量</td><td nowrap>—</td></tr>
<tr><td>现货 · 买卖报价 · 小时K<br><a href="catalog/crypto/binance/spot/quote/1h/index.json"><code>crypto/binance/spot/quote/1h</code></a></td><td nowrap>—</td><td nowrap>买一/卖一<br>开高低收、<br>报价数量</td><td nowrap>—</td></tr>
<tr><td><code>info</code></td><td>现货 · 事件<br><a href="catalog/crypto/binance/spot/info/event/index.json"><code>crypto/binance/spot/info/event</code></a></td><td nowrap>—</td><td nowrap>标的属性、<br>交易限制、<br>费率、<br>上市/退市</td><td nowrap>—</td></tr>
<tr><td rowspan="8"><code>future</code></td><td rowspan="2"><code>base</code></td><td>期货 · 行情 · 分钟K<br><a href="catalog/crypto/binance/future/base/1m/index.json"><code>crypto/binance/future/base/1m</code></a></td><td nowrap>—</td><td nowrap>开高低收、<br>成交量/额、<br>成交笔数、<br>主动买入<br>量/额</td><td nowrap>—</td></tr>
<tr><td>期货 · 行情 · 小时K<br><a href="catalog/crypto/binance/future/base/1h/index.json"><code>crypto/binance/future/base/1h</code></a></td><td nowrap>—</td><td nowrap>开高低收、<br>成交量/额、<br>成交笔数、<br>主动买入<br>量/额</td><td nowrap>—</td></tr>
<tr><td rowspan="2"><code>quote</code></td><td>期货 · 买卖报价 · 分钟K<br><a href="catalog/crypto/binance/future/quote/1m/index.json"><code>crypto/binance/future/quote/1m</code></a></td><td nowrap>—</td><td nowrap>买一/卖一<br>开高低收、<br>报价数量</td><td nowrap>—</td></tr>
<tr><td>期货 · 买卖报价 · 小时K<br><a href="catalog/crypto/binance/future/quote/1h/index.json"><code>crypto/binance/future/quote/1h</code></a></td><td nowrap>—</td><td nowrap>买一/卖一<br>开高低收、<br>报价数量</td><td nowrap>—</td></tr>
<tr><td rowspan="2"><code>mark_price</code></td><td>期货 · 标记价格 · 分钟K<br><a href="catalog/crypto/binance/future/mark_price/1m/index.json"><code>crypto/binance/future/mark_price/1m</code></a></td><td nowrap>—</td><td nowrap>标记价格、<br>开高低收</td><td nowrap>—</td></tr>
<tr><td>期货 · 标记价格 · 小时K<br><a href="catalog/crypto/binance/future/mark_price/1h/index.json"><code>crypto/binance/future/mark_price/1h</code></a></td><td nowrap>—</td><td nowrap>标记价格、<br>开高低收</td><td nowrap>—</td></tr>
<tr><td><code>funding_rate</code></td><td>期货 · 资金费率<br><a href="catalog/crypto/binance/future/funding_rate/index.json"><code>crypto/binance/future/funding_rate</code></a></td><td nowrap>—</td><td nowrap>实际结算时间、<br>实际资金费率</td><td nowrap>—</td></tr>
<tr><td><code>info</code></td><td>期货 · 事件<br><a href="catalog/crypto/binance/future/info/event/index.json"><code>crypto/binance/future/info/event</code></a></td><td nowrap>—</td><td nowrap>合约属性、<br>交易限制、<br>保证金、<br>杠杆、<br>费率、<br>上市/退市</td><td nowrap>—</td></tr>
</tbody>
</table>

> 注：`future` 统一包含 U 本位、币本位、永续和交割合约；通过唯一标的编码与 `info/event` 属性区分。详见 [数字货币数据规范与 LEAN 对照](docs/MARKET_DATA.md#数字货币市场占位说明crypto)。

### （三）美国市场 `us`

| 产品 | 类型 | 数据集 | 频率 | 起始日&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; | 包含字段 |
| --- | --- | --- | --- | --- | --- |
| `stock` | — | — | — | — | — |
| `index` | — | — | — | — | — |
| `future` | — | — | — | — | — |
| `option` | — | — | — | — | — |

## 六、文档与许可

[管理网页](docs/DASHBOARD.md) · [数据格式与目录](docs/MARKET_DATA.md) · [AI 集成](docs/AI_INTEGRATION.md) · [独立 Java 运行](docs/JAVA_MIGRATION.md) · [Python 与开发环境](docs/PYTHON_SUPPORT.md) · [架构](docs/ARCHITECTURE.md)

软件采用 [Apache-2.0](LICENSE) 许可。
