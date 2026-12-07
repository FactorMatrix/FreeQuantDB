# FreeQuantDB

## 一、项目介绍

FreeQuantDB 是由[因子社](https://factormatrix.top/)维护的量化数据共享项目，致力于降低量化研究中的数据获取和维护成本。

量化研究往往需要大量历史数据。部分数据源需要付费、申请权限或限制调用频率；部分免费接口依赖网站采集，容易受到接口变化的影响。不同来源的数据格式和字段也不统一，研究者需要花费大量时间下载和整理。

FreeQuantDB 将整理后的数据保存为统一的 Parquet 格式，通过磁力链接共享。社区成员下载后可以继续做种，共同传递数据；数据保存在本地，可通过 Python 离线读取和分析。

数据涉及 Tushare、AKShare、东方财富、同花顺、Wind、币安、富途牛牛等渠道，仅供学术研究与交流，严禁商用。

## 二、我们是谁

因子社是由量化从业者共同建设的社区。核心成员均拥有国内外百亿级及以上私募的从业经验，涉及世kun、明h、九k、世纪qy等机构，覆盖量化研究和开发等方向。

社区还拥有顶级量化猎头资源，可以协助成员对接大型私募的量化岗位；特别优秀的人才，也有机会直接对接 DeepSeek 的相关岗位。

欢迎量化研究员、开发者和感兴趣的朋友加入讨论，一起交流数据、研究和职业发展。

## 三、快速上手

### （一）网页管理

需要 Python 3.11+ 和 Git。用新虚拟环境安装支持逐日条数的当前源码版，再启动管理网页。

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install 'git+https://github.com/FactorMatrix/FreeQuantDB.git'
fqdb gateway
```

希望关闭浏览器或终端后继续从原网址打开工作台，可运行 `fqdb gateway --background`。使用命令输出的本机地址。需要停止下载、做种和定时任务时，点击工作台的「彻底关闭」并确认，或运行 `fqdb service stop`。

打开网页后，点击「更新磁力链接」，进入「传输」。在 A 股日线这一行点「下载」，可选择 2005 年并预览年包。下载完成后，可在数据集详情点「查询数据」查看记录。

自动做种默认开启。下载完成后，保留文件并让 FreeQuantDB 后台运行，就会用原磁力链接继续做种。原分享者下线后，其他人仍可从能连上的在线节点下载。

节点发现默认开启。DHT、公共 Tracker 和 PEX 帮助客户端找到同一数据包的节点，文件由节点通过原生 BT 传输。支持 WebTorrent 的 libtorrent 还会尝试由公共 WebSocket Tracker 协调的 WebRTC 连接。默认同时监听 IPv4 和 IPv6，并尝试 UPnP、NAT-PMP 端口映射。有共同节点时，libtorrent 也可以尝试 BT 原生 UDP 打洞。用于发现节点的默认 Tracker 由客户端使用，生成磁力链接时只写入显式指定的 Tracker。

Linux 用户可显式启用独立的 EasyTier 实例，通过本地配置的节点下载同一条磁力并接力做种。[组网配置和启动命令](docs/EASYTIER.md)

没有可入站的公网 IPv4 时，也可以通过可路由的 IPv6 做种。已有家庭 Wi‑Fi 和手机热点之间凭原磁力双向完整下载的实测。能否直连取决于两端的网络和防火墙。

### （二）Python 使用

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

### （三）Docker 部署

在安装了 Docker Compose 的机器上，运行以下命令构建镜像并启动服务。

```bash
git clone https://github.com/FactorMatrix/FreeQuantDB.git
cd FreeQuantDB
docker compose up -d --build --wait
docker compose exec fqdb fqdb gateway --url-only
```

在 30 秒内打开最后一条命令输出的管理链接。链接可使用一次，需要新链接时再次执行该命令。管理页默认使用本机端口 `8787`。部署在远程服务器时，可在自己的电脑上运行 `ssh -L 8787:127.0.0.1:8787 用户@服务器`，再用本机浏览器打开链接。

Compose 会发布磁力下载和做种使用的 TCP、UDP 端口，默认均为 `46881`。需要接收公网入站连接时，宿主机防火墙应放行所选 BT 端口。若路由器支持公网入站但自动映射失败，可将同号 TCP 和 UDP 端口转发到宿主机。端口已被占用时，可在仓库的 `.env` 中设置 `FQDB_WEB_PORT` 和 `FQDB_BT_PORT` 后重新运行 Compose。Docker 无法创建 IPv6 网络时，可设置 `FQDB_DOCKER_IPV6=false` 使用 IPv4。

行情、磁力目录和做种状态默认保存在 `data` 卷，数据根目录标识保存在 `config` 卷。首次部署想使用指定硬盘时，先创建一个容器用户（UID 10001）可写的目录，再在 `.env` 中将 `FQDB_DATA_VOLUME` 设为该目录的绝对路径。

关闭管理页后容器继续做种。需要停止时，在 Docker 宿主机运行 `docker compose stop fqdb`，下次运行 `docker compose up -d --wait fqdb` 启动。

## 四、自动更新

在「设置 → 数据源」可以保存多个目录的 `index.json` 地址。每行的「测试链接」检查目录索引是否可读，「刷新磁力链接」同步该行的目录。页面顶部的「更新磁力链接」和使用默认来源的定时任务从标记为默认的地址同步。

「传输」按数据集和频率各列一行。点击右侧「下载」可为这行数据预览和下载指定日期范围。点击「订阅」可为这行数据设置检查间隔或每日时间，跟进新包和修订。订阅的日期留空时跟进后续发布，也可指定日期来补齐历史范围。只需要定时检查目录时，在「设置 → 数据源」点「定时同步目录」。默认检查间隔为 3 小时，已有的相同数据会跳过。

也可以用命令行订阅 A 股日线。

```bash
fqdb subscribe cn/stock/base --frequency 1d --download
```

## 五、数据列表

按市场、产品和数据类型分类：`base` 为基础数据，`finance` 为财务数据。以下范围以已发布的磁力目录为准。

### （一）中国市场 `cn`

<table>
<thead>
<tr><th>产品</th><th>数据类型</th><th>数据集</th><th>频率</th><th>开始时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;</th><th>结束时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;</th><th>包含字段</th></tr>
</thead>
<tbody>
<tr><td rowspan="4"><code>stock</code></td><td rowspan="2"><code>base</code></td><td><code>cn/stock/base</code></td><td>1d</td><td>2005-01-04</td><td>2026-12-04</td><td>开高低收、<br>成交量/额、<br>前收</td></tr>
<tr><td><code>cn/stock/base</code></td><td>1min</td><td>—</td><td>—</td><td>—</td></tr>
<tr><td><code>finance</code></td><td>—</td><td>—</td><td>—</td><td>—</td><td>—</td></tr>
<tr><td><code>dividend</code></td><td>—</td><td>—</td><td>—</td><td>—</td><td>—</td></tr>
<tr><td rowspan="2"><code>etf</code></td><td rowspan="2"><code>base</code></td><td><code>cn/etf/base</code></td><td>1d</td><td>2005-02-23</td><td>2026-12-04</td><td>开高低收、<br>成交量/额、<br>前收</td></tr>
<tr><td><code>cn/etf/base</code></td><td>1min</td><td>—</td><td>—</td><td>—</td></tr>
<tr><td><code>lof</code></td><td><code>base</code></td><td><code>cn/lof/base</code></td><td>1d</td><td>2005-01-04</td><td>2026-12-04</td><td>开高低收、<br>成交量/额、<br>前收</td></tr>
<tr><td><code>index</code></td><td><code>base</code></td><td><code>cn/index/base</code></td><td>1d</td><td>2005-01-04</td><td>2026-12-04</td><td>开高低收、<br>成交量/额、<br>前收</td></tr>
<tr><td rowspan="2"><code>future</code></td><td rowspan="2"><code>base</code></td><td><code>cn/future/base</code></td><td>1d</td><td>2005-01-04</td><td>2026-12-04</td><td>开高低收、<br>成交量/额、<br>前收、结算价、<br>前结算价、持仓量、<br>涨停价、跌停价</td></tr>
<tr><td><code>cn/future/base</code></td><td>1min</td><td>—</td><td>—</td><td>—</td></tr>
</tbody>
</table>

### （二）币安 `binance`

| 产品 | 数据类型 | 数据集 | 频率 | 开始时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; | 结束时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; | 包含字段 |
| --- | --- | --- | --- | --- | --- | --- |
| `spot` | — | — | — | — | — | — |
| `future` | — | — | — | — | — | — |
| `option` | — | — | — | — | — | — |
| `contract` | — | — | — | — | — | — |

### （三）美国市场 `us`

| 产品 | 数据类型 | 数据集 | 频率 | 开始时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; | 结束时间&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; | 包含字段 |
| --- | --- | --- | --- | --- | --- | --- |
| `stock` | — | — | — | — | — | — |
| `index` | — | — | — | — | — | — |
| `future` | — | — | — | — | — | — |
| `option` | — | — | — | — | — | — |

## 六、文档与许可

可以从标准化 Parquet 自建数据目录，导入工作台查看和查询。需要分享时，将目录 JSON 部署到静态站点并开启做种。[自建和发布数据目录](docs/DATA_SHARING_STANDARD.md)

[数据共享标准](docs/DATA_SHARING_STANDARD.md) · [管理网页](docs/DASHBOARD.md) · [行情字段](docs/MARKET_DATA.md) · [Python 与开发环境](docs/PYTHON_SUPPORT.md) · [架构](docs/ARCHITECTURE.md)

软件采用 [Apache-2.0](LICENSE) 许可。
