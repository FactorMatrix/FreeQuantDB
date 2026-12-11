# FreeQuantDB 代码架构

工作台、Python SDK 和命令行共用 Java Spring Boot 管理内核。Vue 3 页面从工作台所在端口加载。每个数据根有一个 worker，负责该根的文件锁、SQLite 事务和原生会话。Docker 在一个容器内提供这些功能。[业务规则](BUSINESS_RULES.md) · [Docker 配置](../compose.yaml)

| 目录 | 负责什么 |
| --- | --- |
| [frontend/](../frontend/) | Vue 3 管理网页。页面按路由加载，覆盖弹窗、目录树和任务状态在浏览器内更新。 |
| [backend/](../backend/src/main/java/org/freequantdb/core/) | Java 17、Spring Boot。提供工作台 HTTP 监听、访问控制、会话、管理服务、查询规划、目录和覆盖索引。 |
| [python/](../python/src/fqdb/) | Python SDK、CLI 和尚未迁移的本机操作。处理 Python 参数、DataFrame，以及部分平台文件、SQLite、PyArrow 和操作系统进程。 |
| [libtorrent/](../libtorrent/fqdb_bt/) | 原生 libtorrent 适配。执行磁力解析、连接、分片传输和校验、限速、续传和做种。Python 仍可通过 `fqdb.bt` 调用。 |

## 从哪里改业务

业务判定在 Spring 域服务实现，SDK、命令行、网页和后台作业复用同一条规则。Python 适配将 SQLite、Parquet、文件系统和原生会话的观察结果交给 Java，在原来的锁和事务内执行返回的计划。涉及整表行情时，传递列选择、过滤条件或统计值，原始行留在 Arrow 侧。行情字段、标的后缀、单位和默认频率集中在 Spring 的市场合约文件中。SDK 从随包交付的同一份声明构造 Python 类型，自定义市场也交给 Spring 校验。[市场合约](../backend/src/main/resources/org/freequantdb/core/market-contracts.json)

| 功能 | Java 入口 | 本机执行 |
| --- | --- | --- |
| 网页与会话 | [gateway/](../backend/src/main/java/org/freequantdb/core/gateway/) 管理 HTTP 路由、静态文件、Cookie、访问权限、事件流和浏览器租约。 | [daemon.py](../python/src/fqdb/service/daemon.py) 持有目录锁，启动监听并公布端口。 |
| 看板与目录 | [catalog/](../backend/src/main/java/org/freequantdb/core/catalog/) 和 [coverage/](../backend/src/main/java/org/freequantdb/core/coverage/) 处理目录声明、逐日状态、封档、分页和包选择。 | 目录与 Parquet 适配读取本机证据。一次校验更新首页和展开页的索引，切换月份复用同一份结果。 |
| 数据集、下载、订阅、作业和做种 | [management/](../backend/src/main/java/org/freequantdb/core/management/) 决定入队、后台作业调度、重试、订阅检查、上传策略、候选种子和状态展示。 | [services/](../python/src/fqdb/backend/services/) 暂时持锁执行尚未迁移的命令；[repositories/](../python/src/fqdb/backend/repositories/) 中其余数据库操作仍待迁移。 |
| 行情查询与检查 | [query/](../backend/src/main/java/org/freequantdb/core/query/) 处理合约、所需包、投影、标的与时间过滤、分页和结果排序。 | Java 按需读取 Parquet 行组，通过 Arrow 交付选中的结果，Python SDK 转为 DataFrame。 |
| 组网 | [network/](../backend/src/main/java/org/freequantdb/core/network/) 和管理服务决定组网配置、角色、权限和节点策略。 | [easytier/](../python/src/fqdb/easytier/) 操作平台进程、网卡、凭据文件和监听套接字。 |

## Java 迁移进度

种子元数据和磁力链接生成、磁力身份解析、单文件种子与可信目录的一致性检查、原始种子信息的重新封装，以及 v1、v2 与混合种子的分片校验由 Java 直接调用 libtorrent 完成。目录磁力与包说明在同一 Java 批次校验。分片校验使用完整的原始种子元数据，以保留 v2 分片层。不可变快照的安装、版本激活、原子替换、回滚和中断恢复由 Java 处理。跨盘复制会核对源文件状态，大文件复制和分片校验使用独立执行线程。数据根的 SQLite 初始化、下载任务、后台作业记录、报告、数据集登记、订阅配置、数据包版本和文件校验记录由 Java 管理。本地删除由 Java 批量观测文件，并处理暂存、事务提交和中断恢复。Python 调用端仍持有数据根文件锁并通知原生会话释放选定种子。发布分钟包时，Java 接管临时 SQLite 排序、跨日主键校验和行组索引，Parquet 继续用原设置写入，相同输入可重建原包。后台作业的并发调度和状态流转由 Java 管理，未迁移的作业通过内部桥接调用 Python。BT 下载和做种会话、作业具体执行与下载调度、通用自定义数据集读取和 EasyTier 进程管理仍在迁移中。

## 一次请求怎样执行

- **打开覆盖弹窗**。同源 HTTP 请求进入 Java，读取当前数据根已校验的覆盖索引，叠加本地下载活动。首页和展开页共用六种状态及逐日条数。[覆盖规则](BUSINESS_RULES.md)
- **使用 SDK 查询**。`fqdb.load()` 将请求交给 Spring 选定数据包和字段。Spring 先按范围和版本列出需要核验的文件。worker 批量读取本机证据，只有 Spring 请求时才计算摘要或读取 Parquet 的日期索引。需要下载时，worker 按计划调用 libtorrent。就绪后 PyArrow 从本机文件读取需要的行和列。大表留在本机原生读取路径。
- **恢复下载和做种**。Java 定义可恢复的任务状态和每批自动做种的数量。worker 在一个 SQLite 事务中恢复本次授权的任务，用一次查询找出正在下载的包，将可恢复数量交给 Java。在执行返回的批次时，worker 保留已校验目录的顺序。
- **关闭网页**。Java 结束该浏览器的管理租约。worker 按下载、订阅和做种状态管理后台的生命周期，将续传数据写回原来的数据根。

## 运行与持久化

平台 wheel 带有匹配的 Java 运行环境、Spring Boot JAR 和网页。打包时只保留该平台用到的 libtorrent 和 SQLite 原生依赖。worker 与 Java 子进程通过带请求编号的私有管道双向通信。目录计算、下载调度、原生 I/O 各自使用独立的执行线程。Spring 持有原有的网页端口，BT 使用配置的 TCP/UDP 监听端口。原 ASGI 嵌入入口已退役。Python 仍可通过 `fqdb.web.run()` 打开 Spring 工作台。[Python 支持](PYTHON_SUPPORT.md)

默认数据根为 `~/.fqdb`，可选自定义目录。公开的 `catalog/` 和 `data/` 保持相同的相对路径。`.state/` 保存本机 SQLite、文件证据、续传信息和覆盖快照。后台按同一个数据根恢复任务和做种状态。正常重启可先展示最近的校验结果，后台复核目录。独立的 EasyTier 种源桥使用稳定的 Python 接口读取公开配置和节点地址。[数据共享标准](DATA_SHARING_STANDARD.md) · [工作台与后台](DASHBOARD.md)
