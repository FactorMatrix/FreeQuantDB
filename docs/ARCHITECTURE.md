# FreeQuantDB 代码架构

工作台、Python SDK 和命令行共用 Java Spring Boot 管理内核。Vue 3 页面从工作台所在端口加载。每个数据根有一个 worker，负责该根的文件锁、SQLite 事务和原生会话。Docker 在一个容器内提供这些功能。[业务规则](BUSINESS_RULES.md) · [Docker 配置](../compose.yaml)

| 目录 | 负责什么 |
| --- | --- |
| [frontend/](../frontend/) | Vue 3 管理网页。页面按路由加载，覆盖弹窗、目录树和任务状态在浏览器内更新。 |
| [backend/](../backend/src/main/java/org/freequantdb/core/) | Java 17、Spring Boot。提供工作台 HTTP 监听、访问控制、会话、管理服务、查询规划、目录和覆盖索引。 |
| [python/](../python/src/fqdb/) | Python SDK、CLI、DataFrame 转换，以及尚未迁移的文件、PyArrow 写入和平台桥接。 |
| [libtorrent/](../libtorrent/) | 原生 libtorrent 及 JNI 构建。执行磁力解析、连接、分片传输和校验、限速、续传和做种。 |

> **万级做种收敛设计**：超过数十个热种（默认 `hot_set_size = 64`）的历史数据包以静默 `AUTO_MANAGED | SEED_MODE` 排队托管，由 `RendezvousLookup` / `AnnounceScheduler` 基于 `fqdb:rv1:supply:<scope>` 与 `demand:<scope>` + BEP 44 需求槽位实现按范围发现和 NAT 出站唤醒，受 `NetworkProfile`（`home` / `server`）与 `DhtBudget` 限流保护；BEP 52 Hybrid 封档合包仅保留设计草案见 [BUNDLE_STANDARD_DRAFT.md](BUNDLE_STANDARD_DRAFT.md)。

## 从哪里改业务

SDK、命令行、网页和后台作业复用 Spring 域服务。Java 直接管理 SQLite、Parquet 读取和本地文件事务。Python 提供 SDK、命令入口、DataFrame 转换和本机回调。数据根选择、挂载身份核对、目录读写锁和 SQLite 的一致性由 Java 管理。行情查询只交付选中的结果，深度校验读一次原文件。行情字段、标的后缀、单位和默认频率集中在 Spring 的市场合约文件中。[市场合约](../backend/src/main/resources/org/freequantdb/core/market-contracts.json)

| 功能 | Java 入口 | 本机执行 |
| --- | --- | --- |
| 网页与会话 | [gateway/](../backend/src/main/java/org/freequantdb/core/gateway/) 管理 HTTP 路由、静态文件、Cookie、访问权限、事件流和浏览器租约。 | [daemon.py](../python/src/fqdb/service/daemon.py) 持有目录锁，启动监听并公布端口。 |
| 看板与目录 | [catalog/](../backend/src/main/java/org/freequantdb/core/catalog/) 和 [coverage/](../backend/src/main/java/org/freequantdb/core/coverage/) 处理目录镜像、目录声明、逐日状态、封档、分页和包选择。 | 弹窗由 Java 读取 `catalog`，后台匹配 SQLite 文件证据和原生 BT 活动。切换月份复用目录及本地检查结果。 |
| 数据集、下载、订阅、作业和做种 | [management/](../backend/src/main/java/org/freequantdb/core/management/) 决定入队、后台作业调度、重试、订阅检查、上传策略、候选种子和状态展示。 | Java 每批选择最多 32 个下载动作，在一个 SQLite 事务内记录本轮下载进度、流量和状态。[services/](../python/src/fqdb/backend/services/) 仍负责调用这些动作和派发部分本机作业。 |
| 行情查询与检查 | [query/](../backend/src/main/java/org/freequantdb/core/query/) 处理合约、所需包、投影、标的与时间过滤、分页、排序、通用数据集查询和目录校验。 | Java 按需读取 Parquet 行组，通过 Arrow 交付行情结果，Python SDK 转为 DataFrame。 |
| 组网 | [network/](../backend/src/main/java/org/freequantdb/core/network/) 和管理服务决定组网配置、角色、权限和节点策略。 | Java 管理 EasyTier 进程、私有配置、路由、转发和 Linux 网络隔离。[easytier/](../python/src/fqdb/easytier/) 保留命令入口和平台参数适配。 |

## 独立 Java 入口

[运行方式和限制](JAVA_MIGRATION.md)列出了可独立使用的功能。Spring 通过标准输入输出提供 MCP，直接使用目录、SQLite、Parquet 和 JNI 域服务。独立命令 `service run` 持有数据根的独占锁，按已保存的订阅刷新目录、校验版本并入队。它与 `provider run`、前台下载共用原生会话管理实现，不开放 HTTP 端口。若同根工作台已运行，MCP 和传输命令通过已验证的本机端点提交下载。

浏览器会话由监听进程内的 GatewayLeases 保存。一次性链接、事件流连接和断开后的宽限期在 Java 内更新。`RequestAdmission` 协调新请求和退出。浏览器直接向 Spring 提交查询、CSV 导出和下载预览。`PackagePlans` 在目录锁下选包，使用 `TaskStorage` 批量入队，定时订阅复用相同的候选包和周期选择规则。Python 扩展的标的正则表达式由本机进程传入，HTTP 请求不能覆盖。常驻工作台仍需要 Python 处理生命周期和部分操作。

## Java 迁移进度

种子元数据、磁力链接、可信单文件校验和 v1、v2、混合种子的分片检查由 Java 调用 libtorrent。目录磁力与包说明在同一批次校验，目录文件事务、不可变快照、版本激活、本地删除、回滚和恢复由 Java 执行。SQLite 库、下载任务、作业调度、订阅调度、版本、校验记录、下载文件暂存及做种库存由 Java 管理。发布日线和分钟线时，Java 校验主键并生成逐日摘要和行组索引。日线整包校验提交一个作业，分钟线以标的分片记录排序索引。外部 Parquet 通过 Java 登记，下载与做种直接分发原文件。旧的显式发布和聚合 API 仍使用 PyArrow。EasyTier 的进程、私有配置、路由、转发、种源控制、Linux 网络隔离和崩溃清理由 Java 管理。

后台的 Java 定时器驱动 libtorrent 会话。下载完成时，Java 等待磁盘写入结束，在发布锁内激活文件，然后按共享策略继续做种。构建和启动时均确认原生库提供对等节点类别接口。三个平台的原生库来自固定构建版本，见 [构建和验收](../.github/workflows/jlibtorrent-candidate.yml)。Python 保留外部质量回调、PyArrow 规范写入、部分维护作业编排和系统进程桥接。

## 一次请求怎样执行

- **打开覆盖弹窗**。Java 启动后按 `catalog/index.json` 预热数据集，目录和本机核对各用一个后台线程。点击的范围优先于其他排队范围。页面先用看板的目录信息显示日期，再应用 Java 返回的逐日记录和本机状态。目录指纹一致时复用计算结果，发布记录保存在数据根下的 `.state/cache/calendars/`，最多 16 份、合计 32 MiB。下载、替换和本地文件状态在内存维护，目录同步或修改后重新核对。首页和弹窗各自复用快照，同一范围的并发读取共用一次计算。[覆盖规则](BUSINESS_RULES.md)
- **使用 SDK 查询**。`fqdb.load()` 将请求交给 Spring 选定数据包和字段。Spring 在同一个 SQLite 读事务中取得范围内的发布版本、本地文件及修订记录，再按范围和版本选包。worker 批量读取本机证据，按需计算摘要或读取 Parquet 的日期索引。需要下载时，worker 按计划调用 libtorrent。数据就绪后，Java 读取需要的 Parquet 行组，将过滤结果写为 Arrow IPC，SDK 将结果转换为 DataFrame。
- **恢复下载和做种**。Java 定义可恢复的任务状态和每批自动做种的数量。worker 在一个 SQLite 事务中恢复本次授权的任务，用一次查询找出正在下载的包，将可恢复数量交给 Java。在执行返回的批次时，worker 保留已校验目录的顺序。
- **关闭网页**。Java 结束该浏览器的管理租约。worker 按下载、订阅和做种状态管理后台的生命周期，将续传数据写回原来的数据根。

## 运行与持久化

平台 wheel 带有匹配的 Java 运行环境、Spring Boot JAR 和网页。打包时只保留该平台用到的 libtorrent 和 SQLite 原生依赖。worker 与 Java 子进程通过带请求编号的私有管道双向通信。目录计算、下载调度、原生 I/O 各自使用独立的执行线程。原生 I/O 完成后通过同一通道回复，等待期间普通管理请求可继续处理。Spring 持有原有的网页端口，BT 使用配置的 TCP/UDP 监听端口。原 ASGI 嵌入入口已退役。Python 仍可通过 `fqdb.web.run()` 打开 Spring 工作台。[Python 支持](PYTHON_SUPPORT.md)

默认数据根为 `~/.fqdb`，可选自定义目录。公开的 `catalog/` 和 `data/` 保持相同的相对路径。`.state/` 保存本机 SQLite、文件证据、续传信息和看板快照。后台按同一个数据根恢复任务和做种状态。打开弹窗时以当前 `catalog` 为准。独立的 EasyTier 种源桥使用稳定的 Python 接口读取公开配置和节点地址。[数据共享标准](DATA_SHARING_STANDARD.md) · [工作台与后台](DASHBOARD.md)
