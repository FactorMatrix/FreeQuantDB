# FreeQuantDB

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

需要 Python 3.11+。在终端中安装并启动管理网页：

```bash
pip install fqdb
fqdb gateway
```

打开网页后，点击「更新磁力链接」，进入「数据集」，选择需要的数据包下载。例如选择 A 股日线的 2005 年数据包。下载完成后，可在数据集详情的「行情查询」中预览行情。

### （二）Python 使用

直接用数据集路径读取行情。`/1m` 表示分钟线，省略频率时默认日线。`load` 优先读取本地，自动下载所选时段需要的包，校验完成后返回 DataFrame。

```python
import fqdb

df = fqdb.load(
    "cn/stock/base/1m",
    start="2005-01-04",
    end="2026-01-04",
    instruments="000001.SZ",
    factos=["close", "volume"],
)
print(df.head())
```

这个例子返回 `instrument`、`datetime`、`close`、`volume` 四列，日线的时间列是 `trading_date`。省略 `factos` 返回全部字段。也可以写 `factos="close"` 选一个字段，或写 `factos=[]` 只取标的和时间。

也可以用 `download` 单独把一段日线下载到本地，留待以后查询。

```python
import fqdb

fqdb.download("cn/stock/base", start="2005-01-04", end="2026-01-04")
```

日期包含首尾两天。省略 `end` 时会检查该数据集的磁力目录源，取该频率最新的已发布日期。离线读取时以本地目录为准。`instruments` 留空表示全部标的，可传单个代码，也可传列表，例如 `["000001.SZ", "600000.SH"]`。BT 按完整数据包传输，`load` 从包内筛选标的。多年分钟线的整包下载量可能较大，全市场查询可分段读取以控制 DataFrame 的内存占用。已有文件可用 `auto_download=False` 离线读取。

如果已安装的版本提示不支持 `instruments` 或 `factos`，在装有 Git 的终端运行 `python -m pip install --force-reinstall --no-deps "git+https://github.com/FactorMatrix/FreeQuantDB.git@main"`，即可使用主分支的 Python 接口。

### （三）Docker 部署

安装 Docker Compose 后运行。默认安装目录为 `~/.fqdb`，打开最后输出的管理地址。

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
fqdb subscribe cn/stock/base --frequency 1d --download
```

## 五、数据列表

按市场、产品和数据类型分类：`base` 为基础数据，`finance` 为财务数据。以下范围以已发布的磁力目录为准。

### （一）中国市场 `cn`

<table>
<thead>
<tr><th>产品</th><th>数据类型</th><th>数据集</th><th>频率</th><th>开始时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;</th><th>最新时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;</th><th>包含字段</th></tr>
</thead>
<tbody>
<tr><td rowspan="4"><code>stock</code></td><td rowspan="2"><code>base</code></td><td><code>cn/stock/base</code></td><td>1d</td><td>2005-01-04</td><td>2026-12-08</td><td>开高低收、<br>成交量/额、<br>前收</td></tr>
<tr><td><code>cn/stock/base</code></td><td>1min</td><td>2005-01-04</td><td>2026-12-07</td><td>开高低收、<br>成交量/额</td></tr>
<tr><td><code>finance</code></td><td>—</td><td>—</td><td>—</td><td>—</td><td>—</td></tr>
<tr><td><code>dividend</code></td><td>—</td><td>—</td><td>—</td><td>—</td><td>—</td></tr>
<tr><td rowspan="2"><code>etf</code></td><td rowspan="2"><code>base</code></td><td><code>cn/etf/base</code></td><td>1d</td><td>2005-02-23</td><td>2026-12-08</td><td>开高低收、<br>成交量/额、<br>前收</td></tr>
<tr><td><code>cn/etf/base</code></td><td>1min</td><td>—</td><td>—</td><td>—</td></tr>
<tr><td><code>lof</code></td><td><code>base</code></td><td><code>cn/lof/base</code></td><td>1d</td><td>2005-01-04</td><td>2026-12-08</td><td>开高低收、<br>成交量/额、<br>前收</td></tr>
<tr><td><code>index</code></td><td><code>base</code></td><td><code>cn/index/base</code></td><td>1d</td><td>2005-01-04</td><td>2026-12-08</td><td>开高低收、<br>成交量/额、<br>前收</td></tr>
<tr><td rowspan="2"><code>future</code></td><td rowspan="2"><code>base</code></td><td><code>cn/future/base</code></td><td>1d</td><td>2005-01-04</td><td>2026-12-08</td><td>开高低收、<br>成交量/额、<br>前收、结算价、<br>前结算价、持仓量、<br>涨停价、跌停价</td></tr>
<tr><td><code>cn/future/base</code></td><td>1min</td><td>—</td><td>—</td><td>—</td></tr>
</tbody>
</table>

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

## 六、文档与许可

[管理网页](docs/DASHBOARD.md) · [数据格式与目录](docs/MARKET_DATA.md) · [Python 与开发环境](docs/PYTHON_SUPPORT.md) · [架构](docs/ARCHITECTURE.md)

软件采用 [Apache-2.0](LICENSE) 许可。
