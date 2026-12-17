# Java 核心迁移

目标是 Java 独立运行后台，Python 仅作为 SDK 和必要的数据格式桥接。现有系统尚未达到这一目标；不能仅凭已有 Java 类或测试数量判断功能已迁移。

## 当前调用链中的主要缺口

1. `fqdb.service`、`fqdb.backend.services` 和 `fqdb.backend.repositories` 仍参与后台进程、作业、数据库和任务执行。需要先在 Java 完成服务生命周期、持久化、调度和恢复，再切换入口并删除对应代码。
2. `NativeBridge`、`WorkerTicker`、`JobScheduler`、`WorkerSupervision` 和 `SeedPreparation` 等仍能通过管道回调 Python。应逐个迁移调用及其错误、恢复语义，确认不再调用后删除桥接。
3. `PublicationWriter` 仍依赖编解码回调。必须比较 Parquet 的字节、SHA-256 和种子身份；无法保持身份的旧格式只能保留有明确用途的最小兼容实现。
4. EasyTier 的隔离进程仍可能启动 `fqdb.easytier.worker`；迁移时需保持网络隔离、端口限制和退出清理，并分别验证 Linux 和 Windows。
5. CLI、MCP、打包、数据根和现有 SQLite 的兼容性需要逐项实测。独立 Java 启动、各平台 wheel、Docker 无 Python 运行以及体积和性能目标尚未验收。

迁移顺序以持久化和后台生命周期为基础，随后切换目录、BT、查询与发布，再处理组网、CLI 和 MCP；每一项在真实入口切换及回归通过后才删除旧实现。公开目录、磁力链接、数据格式和用户数据不得因迁移而改写。

运行 `python3 scripts/audit_java_migration.py` 可获取生产 Python 文件、顶层定义、导入和 Java `bridge.invoke` 候选位置的 JSON 清单。该清单辅助逐文件核查；间接调用和不同名称的桥接仍须人工追踪，文件行数也不代表有效代码行数。

## 已切换的细项

- 目录同步及 EasyTier 公共配置读取在 GitHub Raw 网络失败时，由 Java 计算 GitHub 归档回退地址；对应 Python 地址计算已移除。此项不代表目录服务或 EasyTier 已整体完成迁移。
