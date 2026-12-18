# 独立 Java 运行

使用 Java 17 和[已验证的 JNI 工件](PYTHON_SUPPORT.md)构建。按需选择一个入口运行。安装包中的 Java 运行环境和 JAR 也能直接使用。

```bash
mvn -f backend/pom.xml -Dfqdb.requirePatchedPeerClasses=true verify
java -jar backend/target/fqdb-core.jar mcp -d ~/.fqdb
java -jar backend/target/fqdb-core.jar provider run -d ~/.fqdb
java -jar backend/target/fqdb-core.jar service run -d ~/.fqdb
```

- MCP 支持状态、数据集、字段、目录条目、刷新、查询和下载。查询默认离线。显式前台下载使用同根的常驻服务，未启动服务时使用当前 JVM。后台下载需要常驻服务。详见 [MCP 使用说明](AI_INTEGRATION.md)。
- `service run` 在前台运行定时任务，启动时读取已有订阅和网络设置，检查已启用的订阅并恢复相应的未完成任务。自动做种遵循 `auto_seed`。它不启动网页。需要更改配置时先停止该进程。
- 前台做种读取已有的做种范围、监听地址、限速和已校验的库存。首行 JSON 的 `listen_port` 是实际 BT 端口，`eligible` 是符合条件的包数。按 Ctrl+C 停止。命令本身不开 HTTP 管理端口。
- 一个数据根只允许一个持锁的下载或做种实例。前台模式不会在退出后继续传输。独立 JVM 下载已发布的原包，按 BT 分片和本地安装流程验证。它不在本机从日包或月包合成归档，也不自动建立 EasyTier 网络。
- `fqdb gateway` 和默认 Compose 镜像仍使用 Python 启动和协调常驻 worker。若需要工作台或发布，请使用这些入口。

## 独立传输命令

登记外部文件前需先配置数据集索引，`DESCRIPTOR` 为相对 catalog 的描述文件路径，`PARQUET` 为外部文件路径。设置 `ROOT` 为测试数据根，`MIRROR` 为标准目录的本地路径或索引地址，`SCOPE` 为其中一个含频率的数据集路径。以下示例会执行下载并保存订阅。

```bash
JAR=backend/target/fqdb-core.jar
java -jar "$JAR" catalog describe "$DESCRIPTOR" --input-file "$PARQUET" -d "$ROOT"
java -jar "$JAR" update --source "$MIRROR" -d "$ROOT"
java -jar "$JAR" plan "$SCOPE" --year 2025 -d "$ROOT"
java -jar "$JAR" download "$SCOPE" --year 2025 -d "$ROOT"
java -jar "$JAR" subscribe "$SCOPE" --source "$MIRROR" --interval 10800 --download -d "$ROOT"
java -jar "$JAR" service run -d "$ROOT"
```

`sync` 与 `download` 相同。指定 `--background` 时需要已有的工作台服务接收任务。直接运行 JAR 时，`-d` 只选择本次目录。原 `fqdb` 命令仍保留用户目录选择和自动启动行为。

## Java 容器

```bash
docker buildx build --load --target java-runtime -t fqdb-java .
docker run --rm -i -v fqdb-data:/data fqdb-java mcp
docker run --rm -v fqdb-data:/data fqdb-java provider run
```

容器使用 UID 10001。挂载已有目录时需要相应的读写权限。示例没有发布宿主机端口。做种可达性取决于 BT 监听配置、容器网络和防火墙。不要让两个容器同时写入同一个数据根。

## 运行链路与迁移边界

| 功能 | 入口及状态 |
| --- | --- |
| MCP | `CoreApplication` 直接启动 `McpServer`。Python SDK 使用同一个 Java 请求处理器，按需启动现有常驻服务。 |
| 目录 | `CatalogSources` 管理来源、刷新状态和配置锁。交互刷新和调度作业复用 `CatalogMirrorSync` 校验、合并和提交。 |
| 下载 | SDK 和 MCP 共用 `PackagePlans`，通过 `LocalRangePlan` 计算补包范围。需要刷新时先释放目录锁，同步一次后重新持锁选包。批量入库与任务入队共用 SQLite 事务。工作台和独立前台共用 `TransferWorker`、`JobScheduler`、`TorrentSessions` 和 `SnapshotFiles`。SDK、CLI 和 MCP 等待常驻任务时使用 `TransferWait`。后台下载直接返回任务编号。读取指定任务时由 `TransferWorker` 保留请求顺序，读取不会恢复已暂停的任务。 |
| BT 会话 | Java 的 `TorrentSession` 持有准备任务编号、单调时钟计时和接收中的任务集合。`TransferWorker` 统一推进元数据、超时重试、文件验收和做种交接。最后一个接收任务结束或被移除时恢复已配置的上传限速。工作台仍由 Python 发送授权变化、驱动轮询和处理原生错误通知。 |
| 订阅 | `JobScheduler` 直接调用 `SubscriptionOwner`。在目录同步前检查订阅，选包后再次检查订阅版本，避免停用订阅后仍提交下载。 |
| 网页 | 请求准入、会话、服务登记与撤销、一次性链接、SSE、健康检查、日志、报告、下载计划、查询和导出在 Java 处理。任务列表、数据集和标的读取只向常驻适配器获取会话、授权编号和缓存标识，由 Java 读取、筛选并返回结果。运行状态、部分视图与操作仍经过原 worker。 |
| 待迁移 | 常驻服务、部分 CLI 和定时作业、EasyTier 隔离 worker、发布与校验编排仍有 Python 路径。迁移这些入口后才能移除相应回调和依赖。 |

### 外部 Parquet 与文件身份

`catalog describe` 调用 Java 的 `AuthoredPackage` 校验并登记标准化文件。Java 负责读取、查询、摘要、分片校验与原文件分发。日包、月包、年包都由 `JobScheduler` 调用 `TransferStaging`，保留对应磁力的历史副本和部分下载。没有原文件的归档须从原磁力获取，旧目录中的 `rollup` 不再触发本地重写。

Python SDK 的 DataFrame 转换，以及显式调用旧发布和聚合 API 时的输入转换与编码，仍使用 PyArrow。下载端不要求复现这些编码器的输出。

### 复现

```bash
FQDB_AUTOSTART=0 python -m pytest -q tests/test_java_standalone.py tests/test_mcp.py tests/test_spool_codec_identity.py
python scripts/audit_java_migration.py
python -m build --wheel
```

独立传输测试用合成数据启动两个 JVM，验证收到分片、整包 SHA-256 和下载后的查询。测试驱动及准备数据使用 Python。审计脚本统计生产 Java 和 Python 的文件、近似有效行、直接依赖以及显式桥接调用点，同时列出测试与脚本。有效行排除注释和空白，Python 另排除文档字符串。调用点统计不等同于业务迁移百分比。

## 本轮验证记录

基线为 `70057ed`。源码统计包含工作台、归档下载和 BT 会话改动。安装包和查询性能取自 `7a72ddc`。计数覆盖整个生产源码树，包含 SDK、CLI、适配器和后台模块。直接依赖按 Python 项目声明与 Maven 非测试依赖计数。

| 指标 | 基线 | 本轮 |
| --- | ---: | ---: |
| Java 文件 / 有效行 | 179 / 32,026 | 190 / 33,844 |
| Python 文件 / 有效行 | 117 / 7,529 | 115 / 6,687 |
| Java / Python 直接依赖 | 23 / 5 | 23 / 5 |
| 显式 Java 桥接调用点 | 19 | 12 |
| Linux x86-64 wheel 字节 | 68,144,285 | 68,208,808 |
| Windows x64 wheel 字节 | 65,836,631 | 65,898,101 |
| Python CLI 启动到首次 MCP 查询完成 | 2,815.77 ms | 2,688.44 ms |
| Python CLI 已启动后的 MCP 查询 | 22.74 ms | 16.68 ms |

使用同一台 Linux x86-64 主机、Python 3.11、Java 17 和相同的两日四行合成行情。轮换运行基线 CLI、本轮 CLI 和本轮 JAR 各三次。首次结果取三次中位数，热查询取每进程追加 20 次共 60 次的中位数。三条路径的规范化 JSON 结果一致。直接启动 JAR 的首查和热查分别为 2,288.40 ms 和 15.83 ms。这组数据只衡量小请求的进程启动与调用开销，未测大文件吞吐量。

Windows 两个包使用同一套交叉构建工具，基线使用旧应用和旧 JAR。Wine 验证了 Windows JRE、JNI 和 MCP 状态请求，原生 Windows 仍需独立验证。Linux 安装验证覆盖无系统 Java、浏览器访问、查询、恢复做种与退出。两个断网 Java 容器共享回环网络，实传 2,884 字节，分片和整包 SHA-256 校验通过。未涉及公网可达性测试。

后续移除 Python 常驻进程的顺序如下。

1. 将工作台使用的任务授权、做种恢复和状态投影接到同一套 Java 常驻会话，验证进程中断、根目录切换和磁盘失联恢复。
2. 迁移剩余网页操作、EasyTier 隔离进程和启动管理。保留本机权限检查，验证 Windows 和 Linux 生命周期后切换默认启动入口。
3. 将发布和校验限定为处理外部生成的文件，移除后台编码和重建功能。待原生工作台全量通过后再移除旧进程、依赖和失效测试。

## 工作台与外部文件验证

在 Linux x86-64 上对照 `80f95ce` 和 `3601f29` 工作台。两组都在同一个已有工作台镜像上覆盖对应版本的源码和 JAR，使用独立数据卷，关闭外网，不发布宿主机端口。每组准备两个合成数据集、四个包和 200 条暂停任务。使用自定义 Web 和 BT 端口，启动一次、停止后再启动两次，三次均确认做种已开启且任务仍为 200 条。此测试未验证容器内未完成任务自动续传。

| 项目 | 原版 | 本轮 |
| --- | ---: | ---: |
| 容器启动到本地服务登记 | 2785.73 ms | 2807.57 ms |
| 看板摘要接口 | 4.70 ms | 5.14 ms |
| 交替读取两种数据集详情 | 3.94 ms | 3.93 ms |
| 下载任务首页 | 21.83 ms | 7.86 ms |

每次启动后先预热，再对每个接口执行 20 次请求。表内取各次启动的中位数，再取三次中位数的中位数。接口计时包含回环 HTTP 和 JSON 解析，不含浏览器绘制。样本较小，启动和摘要未测出提速。

`3601f29` 在 Linux x86-64、CPython 3.11 的本地 wheel 为 68,208,449 字节。空环境解析出的 14 个 wheel 共 153,617,405 字节，包含 PyArrow 55,016,622、NumPy 16,918,164 和 Pandas 12,364,446 字节。仅统计安装工件，不含索引和传输开销。离线安装后移除 PATH 中的系统 Java 和 Node.js，验证工作台、任务列表和 SDK 读取六行合成数据。此轮未重新测量 Windows 和 ARM64。
