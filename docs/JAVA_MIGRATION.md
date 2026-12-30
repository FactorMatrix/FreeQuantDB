# 独立 Java 运行

使用 Java 17 和[已验证的 JNI 工件](PYTHON_SUPPORT.md)构建。按需选择一个入口运行。安装包中的 Java 运行环境和 JAR 也能直接使用。

```bash
mvn -f backend/pom.xml -Dfqdb.requirePatchedPeerClasses=true verify
java -jar backend/target/fqdb-core.jar mcp -d ~/.fqdb
java -jar backend/target/fqdb-core.jar provider run -d ~/.fqdb
java -jar backend/target/fqdb-core.jar service run -d ~/.fqdb
```

- MCP 支持状态、数据集、字段、目录条目、刷新、查询和下载。查询默认离线。显式前台下载使用同根的常驻服务，未启动服务时使用当前 JVM。后台下载需要常驻服务。详见 [MCP 使用说明](AI_INTEGRATION.md)。
- `service run` 在前台运行定时任务，启动时读取已有订阅和网络设置，检查已启用的订阅并恢复相应的未完成任务。自动做种遵循 `auto_seed`（全新安装默认开启且上传不限速、不限做种时间与分享率；可通过 `java -jar backend/target/fqdb-core.jar settings --upload-limit <BYTES>` 按服务器带宽调整官方种源限速，建议 5～10 MB/s 即 `5000000`～`10000000`）。该进程同时提供工作台。可在另一终端运行 `java -jar backend/target/fqdb-core.jar gateway --url-only` 获取地址。
- 前台做种读取已有的做种范围、监听地址、限速和已校验的库存。首行 JSON 的 `listen_port` 是实际 BT 端口，`eligible` 是符合条件的包数。按 Ctrl+C 停止。命令本身不开 HTTP 管理端口。
- 一个数据根只允许一个持锁的下载或做种实例。前台模式不会在退出后继续传输。独立 JVM 下载已发布的原包，按 BT 分片和本地安装流程验证。它不在本机从日包或月包合成归档，组网由用户显式开启。
- `fqdb gateway` 通过 SDK 连接或启动 Java 服务。Compose 默认使用 `java-runtime`，无需 Python。需要 Python SDK 时可单独构建 `python-sdk` 目标。

## 独立传输命令

登记外部文件前需先配置数据集索引，`DESCRIPTOR` 为相对 catalog 的描述文件路径，`PARQUET` 为外部文件路径。设置 `ROOT` 为测试数据根，`MIRROR` 为标准目录的本地路径或索引地址，`SCOPE` 为任意合法层级的数据集路径（如 `cn/stock/base/1d` 或 `custom/macro/gdp`）。以下示例会执行下载并保存订阅。

```bash
JAR=backend/target/fqdb-core.jar
java -jar "$JAR" catalog describe "$DESCRIPTOR" --input-file "$PARQUET" -d "$ROOT"
java -jar "$JAR" catalog refresh --source "$MIRROR" -d "$ROOT"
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
| BT 会话 | Java 的 `TorrentSession` 持有准备任务编号、单调时钟计时和接收中的任务集合。`TransferWorker` 统一推进元数据、超时重试、文件验收和做种交接。最后一个接收任务结束或被移除时恢复已配置的上传限速。常驻服务在同一 JVM 内处理授权、轮询和原生错误。 |
| 订阅 | `JobScheduler` 直接调用 `SubscriptionOwner`。在目录同步前检查订阅，选包后再次检查订阅版本，避免停用订阅后仍提交下载。 |
| 网页 | 请求准入、会话、服务登记与撤销、一次性链接、SSE、健康检查、日志、报告、下载计划、查询和导出在 Java 处理。任务列表、数据集和标的读取只向常驻适配器获取会话、授权编号和缓存标识，由 Java 读取、筛选并返回结果。Spring MVC 监听器只在常驻模式启动。 |
| SDK | 外部协议名由 `ManagementController` 绑定到已声明的方法。常驻服务直接调用 Java 模块。模块依赖检查和类型化进度见[代码架构](ARCHITECTURE.md)。 |

### 外部 Parquet 与文件身份

`catalog describe` 调用 Java 的 `AuthoredPackage` 校验并登记标准化文件。Java 负责读取、查询、摘要、分片校验与原文件分发。日包、月包、年包都由 `JobScheduler` 调用 `TransferStaging`，保留对应磁力的历史副本和部分下载。没有原文件的归档须从原磁力获取，旧目录中的 `rollup` 不再触发本地重写。

Python SDK 的 DataFrame 转换，以及显式调用旧发布和聚合 API 时的输入转换与编码，仍使用 PyArrow。下载端不要求复现这些编码器的输出。对于 `sources.fetch(background=True)`，外部适配器读取和发布在调用进程内完成，只有发布后的核验由常驻 JVM 异步执行。

### 复现

```bash
FQDB_AUTOSTART=0 python -m pytest -q tests/test_java_standalone.py tests/test_mcp.py tests/test_resident_workbench.py tests/test_sdk_ranges.py
python scripts/audit_java_migration.py
python -m build --wheel
```

独立传输测试用合成数据启动两个 JVM，验证收到分片、整包 SHA-256 和下载后的查询。测试驱动及准备数据使用 Python。审计脚本统计生产 Java 和 Python 的文件、近似有效行、直接依赖以及显式桥接调用点，同时列出测试与脚本。有效行排除注释和空白，Python 另排除文档字符串。调用点统计不等同于业务迁移百分比。

### 容器重启与接力回归

Linux 开发机需要可用的本地 Docker、已构建的后端 JAR 和安装了测试依赖的 Python 环境。指定本机刚构建的镜像，测试不会拉取其他版本。

```bash
FQDB_TEST_IMAGE=fqdb-java python -m pytest -q tests/docker_recovery.py
```

宿主机准备合成数据并核对结果。容器使用 `--network none`，三个 Java 进程只通过回环地址传输，各自持有独立数据根。测试在订阅任务尚未完成时停止容器，恢复后接入原做种端。第二次重启会结束原做种进程，再从第三个空目录向恢复的节点下载，并核对文件 SHA-256。该测试不覆盖公网或跨主机 EasyTier 连通性。
