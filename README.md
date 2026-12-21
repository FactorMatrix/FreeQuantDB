# FreeQuantDB

[![Java CI](https://img.shields.io/github/actions/workflow/status/FactorMatrix/FreeQuantDB/java-core.yml?branch=main&label=Java%20CI)](https://github.com/FactorMatrix/FreeQuantDB/actions/workflows/java-core.yml)
[![Python CI](https://img.shields.io/github/actions/workflow/status/FactorMatrix/FreeQuantDB/python-compatibility.yml?branch=main&label=Python%20CI)](https://github.com/FactorMatrix/FreeQuantDB/actions/workflows/python-compatibility.yml)
[![PyPI](https://img.shields.io/pypi/v/fqdb?logo=pypi)](https://pypi.org/project/fqdb/)
[![Downloads](https://img.shields.io/pypi/dm/fqdb)](https://pypi.org/project/fqdb/)
[![License](https://img.shields.io/github/license/FactorMatrix/FreeQuantDB)](https://github.com/FactorMatrix/FreeQuantDB/blob/main/LICENSE)
[![Stars](https://img.shields.io/github/stars/FactorMatrix/FreeQuantDB)](https://github.com/FactorMatrix/FreeQuantDB/stargazers)
[![Last commit](https://img.shields.io/github/last-commit/FactorMatrix/FreeQuantDB/main)](https://github.com/FactorMatrix/FreeQuantDB/commits/main/)

[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](https://github.com/FactorMatrix/FreeQuantDB/blob/main/docs/PYTHON_SUPPORT.md)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-Backend-6DB33F?logo=springboot&logoColor=white)](https://github.com/FactorMatrix/FreeQuantDB/blob/main/docs/JAVA_MIGRATION.md)
[![Vue 3](https://img.shields.io/badge/Vue-3-42B883?logo=vuedotjs&logoColor=white)](https://github.com/FactorMatrix/FreeQuantDB/blob/main/docs/DASHBOARD.md)
[![Parquet](https://img.shields.io/badge/Data-Parquet-50ABF1)](https://github.com/FactorMatrix/FreeQuantDB/blob/main/docs/MARKET_DATA.md)
[![P2P](https://img.shields.io/badge/Distribution-P2P-orange)](https://github.com/FactorMatrix/FreeQuantDB)
[![Docker](https://img.shields.io/badge/Docker-supported-2496ED?logo=docker&logoColor=white)](https://github.com/FactorMatrix/FreeQuantDB#三快速上手)
[![MCP](https://img.shields.io/badge/MCP-supported-555555)](https://github.com/FactorMatrix/FreeQuantDB/blob/main/docs/AI_INTEGRATION.md)
[![Platform](https://img.shields.io/badge/Platform-Windows%20%7C%20Linux-lightgrey)](https://github.com/FactorMatrix/FreeQuantDB/blob/main/docs/PYTHON_SUPPORT.md)

## 一、项目介绍

FreeQuantDB 是由[FactorMatrix社区](https://factormatrix.club/)维护的量化数据共享项目，致力于降低量化研究中的数据获取和维护成本。

量化研究往往需要大量历史数据。部分数据源需要付费、申请权限或限制调用频率；部分免费接口依赖网站采集，容易受到接口变化的影响。不同来源的数据格式和字段也不统一，研究者需要花费大量时间下载和整理。

FreeQuantDB 将整理后的数据保存为统一的 Parquet 格式，通过磁力链接共享。无论是否加入社区，任何人下载后都可以继续做种，共同传递数据。数据保存在本地，可通过 Python 离线读取和分析。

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

# 查询分钟行情，缺失数据自动下载
df = fqdb.load("cn/stock/base/1m", start="2005-01-04", end="2026-12-09",
               instruments="000001.SZ", factos=["close", "volume"])
print(df.head())

# 下载日线数据
fqdb.download("cn/stock/base", start="2005-01-04", end="2026-12-09")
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
<tr><th>产品</th><th>类型</th><th>数据集</th><th>频率</th><th nowrap>起始日</th><th>包含字段</th><th nowrap>备注</th></tr>
</thead>
<tbody>
<tr><td rowspan="4"><code>stock</code></td><td rowspan="2"><code>base</code></td><td><a href="catalog/cn/stock/base/1d/index.json"><code>cn/stock/base</code></a></td><td>1d</td><td nowrap>2005&#8209;01&#8209;04</td><td>开高低收、<br>成交量/额、<br>前收、<br>涨跌停价</td><td nowrap>维护ing</td></tr>
<tr><td><a href="catalog/cn/stock/base/1m/index.json"><code>cn/stock/base</code></a></td><td>1min</td><td nowrap>2005&#8209;01&#8209;04</td><td>开高低收、<br>成交量/额</td><td nowrap>维护ing</td></tr>
<tr><td><code>finance</code></td><td><a href="catalog/cn/stock/finance/statement/index.json"><code>cn/stock/finance/statement</code></a></td><td>1d</td><td nowrap>2005&#8209;01&#8209;01</td><td>资产负债表、<br>利润表、<br>现金流量表</td><td nowrap>维护ing</td></tr>
<tr><td><code>info</code></td><td><a href="catalog/cn/stock/info/event/index.json"><code>cn/stock/info/event</code></a></td><td>1d</td><td nowrap>2005&#8209;01&#8209;01</td><td>上市/退市与发行价、ST 状态切换、停复牌状态切换、拆合股、分红</td><td nowrap>维护ing</td></tr>
<tr><td rowspan="2"><code>etf</code></td><td rowspan="2"><code>base</code></td><td><a href="catalog/cn/etf/base/1d/index.json"><code>cn/etf/base</code></a></td><td>1d</td><td nowrap>2005&#8209;02&#8209;23</td><td>开高低收、<br>成交量/额、<br>前收、<br>涨跌停价</td><td nowrap>维护ing</td></tr>
<tr><td><a href="catalog/cn/etf/base/1m/index.json"><code>cn/etf/base</code></a></td><td>1min</td><td nowrap>2005&#8209;02&#8209;23</td><td>开高低收、<br>成交量/额、<br>参考净值（IOPV）</td><td nowrap>维护ing</td></tr>
<tr><td rowspan="2"><code>lof</code></td><td rowspan="2"><code>base</code></td><td><a href="catalog/cn/lof/base/1d/index.json"><code>cn/lof/base</code></a></td><td>1d</td><td nowrap>2005&#8209;01&#8209;04</td><td>开高低收、<br>成交量/额、<br>前收、<br>涨跌停价</td><td nowrap>维护ing</td></tr>
<tr><td><a href="catalog/cn/lof/base/1m/index.json"><code>cn/lof/base</code></a></td><td>1min</td><td nowrap>2005&#8209;01&#8209;04</td><td>开高低收、<br>成交量/额</td><td nowrap>维护ing</td></tr>
<tr><td rowspan="2"><code>index</code></td><td rowspan="2"><code>base</code></td><td><a href="catalog/cn/index/base/1d/index.json"><code>cn/index/base</code></a></td><td>1d</td><td nowrap>2005&#8209;01&#8209;04</td><td>开高低收、<br>成交量/额、<br>前收</td><td nowrap>维护ing</td></tr>
<tr><td><a href="catalog/cn/index/base/1m/index.json"><code>cn/index/base</code></a></td><td>1min</td><td nowrap>2005&#8209;01&#8209;04</td><td>开高低收、<br>成交量/额</td><td nowrap>维护ing</td></tr>
<tr><td rowspan="2"><code>future</code></td><td rowspan="2"><code>base</code></td><td><a href="catalog/cn/future/base/1d/index.json"><code>cn/future/base</code></a></td><td>1d</td><td nowrap>2005&#8209;01&#8209;04</td><td>开高低收、<br>成交量/额、<br>前收、结算价、<br>前结算价、持仓量、<br>涨跌停价</td><td nowrap>维护ing</td></tr>
<tr><td><code>cn/future/base</code></td><td>1min</td><td>—</td><td>—</td><td>—</td></tr>
</tbody>
</table>

### （二）币安 `binance`

| 产品 | 类型 | 数据集 | 频率 | 起始日&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; | 包含字段 |
| --- | --- | --- | --- | --- | --- |
| `spot` | — | — | — | — | — |
| `future` | — | — | — | — | — |
| `option` | — | — | — | — | — |
| `contract` | — | — | — | — | — |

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
