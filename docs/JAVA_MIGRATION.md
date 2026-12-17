# 独立 Java 运行

使用 Java 17 和[已验证的 JNI 工件](PYTHON_SUPPORT.md)构建。下列命令分别启动标准输入输出 MCP 服务和前台做种进程。安装包中的 Java 运行环境和 JAR 也能直接使用。

```bash
mvn -f backend/pom.xml -Dfqdb.requirePatchedPeerClasses=true verify
java -jar backend/target/fqdb-core.jar mcp -d ~/.fqdb
java -jar backend/target/fqdb-core.jar provider run -d ~/.fqdb
```

- MCP 支持状态、数据集、字段、目录条目、刷新、查询和下载。查询默认离线。显式前台下载使用同根的常驻服务，未启动服务时使用当前 JVM。后台下载需要常驻服务。详见 [MCP 使用说明](AI_INTEGRATION.md)。
- 前台做种读取已有的做种范围、监听地址、限速和已校验的库存。首行 JSON 的 `listen_port` 是实际 BT 端口，`eligible` 是符合条件的包数。按 Ctrl+C 停止。命令本身不开 HTTP 管理端口。
- 一个数据根只允许一个持锁的下载或做种实例。前台模式不会在退出后继续传输。独立 JVM 下载已发布的原包，按 BT 分片和本地安装流程验证。它不在本机从日包或月包合成归档，也不自动建立 EasyTier 网络。
- `fqdb gateway` 和默认 Compose 镜像仍使用 Python 启动和协调常驻 worker。若需要工作台、订阅、自动接力做种或发布，请使用这些入口。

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
| 下载 | `LocalRangePlan` 计算补包范围。批量入库与任务入队共用 SQLite 事务。前台模式调用 `TransferWorker`、`JobScheduler`、`TorrentSessions` 和 `SnapshotFiles`。SDK、CLI 和 MCP 等待常驻任务时使用 `TransferWait`。 |
| 网页 | 会话、一次性链接、SSE、健康检查、日志、报告、查询和导出在 Java 处理。请求准入、运行状态、部分视图、计划与操作仍经过原 worker。 |
| 待迁移 | 常驻服务、部分 CLI 和定时作业、EasyTier 隔离 worker、发布与校验编排仍有 Python 路径。迁移这些入口后才能移除相应回调和依赖。 |

### 保留 PyArrow 的原因

分片和种子身份取决于文件的全部字节。既有归档采用固定的 PyArrow Parquet 编码参数、Arrow IPC 摘要、行组和分钟索引。不同写入器的页编码、统计信息、页脚元数据或压缩结果发生变化都会影响文件身份。当前没有验证通过的纯 Java 等字节写入器，发布和归档重建仍保留原编码路径。`test_spool_codec_identity.py` 对比当前写入路径和原配方，不能据此认定其他写入器也能生成相同文件。

### 复现

```bash
FQDB_AUTOSTART=0 python -m pytest -q tests/test_java_standalone.py tests/test_mcp.py tests/test_spool_codec_identity.py
python scripts/audit_java_migration.py
python -m build --wheel
```

独立传输测试用合成数据启动两个 JVM，验证收到分片、整包 SHA-256 和下载后的查询。测试驱动及准备数据使用 Python。审计脚本统计生产 Java 和 Python 的文件、近似有效行、直接依赖以及显式桥接调用点，同时列出测试与脚本。有效行排除注释和空白，Python 另排除文档字符串。调用点统计不等同于业务迁移百分比。
