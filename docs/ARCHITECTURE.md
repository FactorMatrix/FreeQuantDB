# FreeQuantDB 代码架构

一个数据根由一个 Java 常驻进程持有。Vue、Python SDK、CLI 和 MCP 共用 Spring Boot 核心。[术语表](GLOSSARY.md) · [独立运行](JAVA_MIGRATION.md) · [业务规则](BUSINESS_RULES.md) · [Docker 配置](../compose.yaml)

## 入口与运行模式

[CoreApplication](../backend/src/main/java/org/freequantdb/CoreApplication.java) 以非 Web 模式创建主上下文。只有 `service run` 在取得数据根锁后创建 Spring MVC 子上下文。CLI、MCP、前台做种和 SDK 的标准输入输出协议不会自行监听 HTTP。

| 位置 | 职责 |
| --- | --- |
| [interfaces/http](../backend/src/main/java/org/freequantdb/interfaces/http/) | 嵌入式 Tomcat、DispatcherServlet、工作台路由、静态资源和下载响应 |
| [security](../backend/src/main/java/org/freequantdb/security/) | 请求准入、主机和来源检查、管理票据与浏览器租约 |
| [runtime](../backend/src/main/java/org/freequantdb/runtime/) | 进程发现、数据根锁、任务授权、常驻循环、做种交接与组网生命周期 |
| [modules](../backend/src/main/java/org/freequantdb/modules/) | 目录、下载、订阅、做种、查询、发布、存储、校验、维护、升级和设置的业务实现 |
| [infrastructure](../backend/src/main/java/org/freequantdb/infrastructure/) | SQLite、Parquet、文件系统、数据侧 SSH 执行、网络、EasyTier 组网与 libtorrent 接入 |
| [interfaces](../backend/src/main/java/org/freequantdb/interfaces/) | HTTP、命令行、MCP 和 SDK 协议适配 |
| [frontend](../frontend/) | Vue 3 页面、目录树、覆盖日历和任务操作。Maven 将网页打入 JAR |
| [python](../python/src/fqdb/) | SDK、CLI 启动、异常和 DataFrame 转换、PyArrow 数据生产及生态适配 |
| [libtorrent](../libtorrent/) | 原生传输及 JNI，执行磁力解析、分片校验、续传和做种 |

## 数据根与请求

默认目录为 `~/.fqdb`。每个根有独立的 `catalog/`、`data/` 和 `.state/`。SQLite 操作按请求定位已核对身份的数据根。下载恢复仓储在该根的只读事务内使用 Spring JDBC，其他仓储仍通过 SqliteAccess 管理事务。数据库使用现有初始化逻辑，不引入全局数据源或改写历史包。

客户端发现服务时校验登记文件、回环地址、PID 和带令牌的健康响应。启动锁串行化进程创建。服务持有独占锁至任务、组网和会话清理结束。登记文件只在内容仍属于当前进程时撤销。关闭浏览器保留服务，彻底关闭会停止该根的传输。

工作台由 Spring Security 过滤链统一检查请求。宿主机监听回环地址，Compose 默认把容器 HTTP 端口映射到宿主机回环。管理接口接受本机服务的 Bearer 凭据，或该服务用一次性票据换发的独立浏览器 Cookie。只有持有主凭据的客户端能签发登录链接。浏览器标签页的心跳标识无法兑换新凭据。票据 30 秒内限用一次，浏览器凭据最多有效 12 小时，监听器关闭后失效。每次 POST 请求体上限为 2 MiB。

已认证的代理访问和直接访问使用相同管理权限，包括数据删除、目录选择和 EasyTier 管理。来源 IP、Via、Forwarded 和 X-Forwarded-* 头均不能授予权限。默认支持 localhost 和 IP 地址。通过 HTTPS 域名代理时，在服务进程的环境中设置精确的 `FQDB_GATEWAY_ORIGIN=https://workbench.example:8443`，省略末尾斜线。代理须保留浏览器的 Host（含非默认端口）和 Origin，转发 Cookie，禁用管理响应缓存并避免记录票据。该入口签发 Secure Cookie。不要将管理端口直接暴露到公网。

HTTP(S) 目录源默认限制回环、内网和共享地址。如需使用自建内网镜像，在启动服务前设置 `FQDB_PRIVATE_MIRRORS=192.168.1.8,::1`，按 IP 逐个授权。链路本地、多播和未指定地址不允许加入例外。出站代理有独立的域名解析环境时，也应在代理侧限制目标地址。通过 Compose 部署时将所需环境变量传给 fqdb 容器。

## 下载、查询和组网

- 工作台下载和做种共享 ForegroundTransfer.Engine。启动时仅恢复未结束的普通任务，已暂停任务保持暂停，订阅任务由 SubscriptionOwner 根据订阅配置授权。
- Java 选择数据包版本、检查本地证据并按天确定应读取的文件。工作台和 MCP 通过 Java 读取 Parquet。已登记的行情合约有独立的字段、复权和交易日规则。外部 Parquet 登记和下载保留原始字节。
- 对于自定义 Catalog，SDK 根据 Java 返回的文件、日期、列和过滤条件调用 PyArrow。读取前后核对文件长度和修改时间（兼容 SMB3 100 ns 时间戳精度），并按标的、时间稳定排序。未声明的日期和显式无增量日分开处理。每个数据集均由完整任意层级 `scope` 或已注册别名唯一定位。
- Python 侧 `validation/quality.py`、`backend/query_rules.py`、`schema/assets.py`、`schema/trading_days.py` 均仅负责证据收集、Arrow 序列化与参数编组，核心规则决策统一通过 `manage(...)` 委托 Java 侧执行。
- EasyTier 主机和客户端由 ResidentNetwork 管理。隔离模式的 Java 子进程使用单独的数据根和虚拟地址监听，在获得父进程授权后才接收节点。关闭控制管道会退出隔离任务。
- SDK 管道的 PublicationBridge 仅用于显式数据生产时调用 Python 编码器。服务启动、下载轮询、做种和工作台请求不经过 Python 回调。

## 多来源目录

`CatalogMirrorSync` 先在暂存目录核验快照，再持有数据根的目录写锁执行合并。`MirrorCatalog` 区分数据内容、网络错误与 HTTP 错误，`CatalogSyncPolicy` 按路径、摘要和来源决定是否允许覆盖。配置中的默认地址可以替换。GitHub Raw 连接中断时可按仓库、引用和子目录读取归档。不同传输方式共用[多来源同步规则](DATA_SHARING_STANDARD.md#多来源同步与订阅)。

订阅使用 `SubscriptionPackages.Batch` 传递待下载项和按包路径记录的磁力身份。选包和本地覆盖判断使用 `CatalogEnrollment` 的类型化结果。提交任务前再次检查订阅版本，防止已取消的订阅在后台继续入队。

## 依赖与会话

- SDK 的标准输入协议由 `interfaces/sdk/ManagementController` 解析。只绑定显式标记 `@SdkOperation` 的方法。重复名称会在启动时失败。Java 模块通过构造器依赖和方法调用协作，不向 SDK 发送操作字符串。
- `modules/planning` 负责选择包和生成读取计划，`modules/jobs` 负责作业调度和持久化，`modules/transfer` 负责传输策略。`infrastructure/torrent` 把策略接到 libtorrent，`infrastructure/metainfo` 处理种子元信息。
- 常驻服务为每个数据根建立一个订阅会话。订阅选包和队列授权使用相同的任务编号。重启时恢复未完成任务并尊重手动暂停。暂停共享时释放上传任务，保留上一次核验的可共享数量。
- [ArchitectureTest](../backend/src/test/java/org/freequantdb/ArchitectureTest.java) 通过 JDK 的 jdeps 检查编译后的类，按业务模块、基础设施组件和接口类型检测依赖环，同时禁止 runtime 和业务模块反向调用 SDK。
- 目录描述、指标和协议原文需要动态字段。部分仓储、传输队列和工作台内部方法也仍使用 Map，尚未完全转换为领域类型。运行 `python scripts/audit_java_migration.py` 可按文件和行查看 Map、Step 声明及回调的词法扫描结果。正常的任务状态和协议枚举保留。

## 管理接口

Spring MVC 在请求入口通过 Jakarta Validation 校验任务命令 `TaskCommand`、做种选项 `ProviderRequest` 和校验范围 `CheckRequest`。任务控制使用枚举和 `DownloadManagement.Transition`，恢复时由 `TaskStorage` 在同一事务中更新任务并恢复其历史可见性。

- 工作台的共享开关会保存 `auto_seed`。停止前台做种只结束对应进程的共享，不退出其他客户端使用的工作台。活动传输期间不能切换监听地址或发现设置。
- `check` 读取本地文件和已登记的包信息。深度检查结合原始种子、哈希和 Parquet 内容进行验证。只有 `repair` 显式设置 `dry_run=false` 才会创建修复任务，提交前在同一根目录的 SQLite 事务中核对整批包身份。
- 数据生产使用 SDK 的 `publication.codec` 管道。常驻工作台不启动 Python。生产脚本的自定义 Python 校验规则只在调用者一侧执行。
