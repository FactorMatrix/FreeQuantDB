# AI 集成（MCP 与 Agent Skill）

FreeQuantDB 内置标准 **MCP (Model Context Protocol)** stdio 服务端与 **Agent Skill**，让 Claude Code、Codex、Cursor、Antigravity 等 AI 编程与研究助手直接复用统一的 Java 后端和本地 Parquet 数据目录。

## 一、设计原则

- **默认离线只读**：MCP 查询工具 `load_market_data` 默认 `auto_download=false`，先检查与读取本地已校验的数据包，不会在探索式提问时意外触发大规模 BT 下载。
- **按需显式下载**：仅在用户明确调用 `download_market_data`、`refresh_catalog` 或传入 `auto_download=true` 时才拉取目录或数据包。
- **不额外启动后台**：启动 `fqdb mcp` 与 `fqdb skill` 本身不会自动拉起 BitTorrent 后台服务；所有数据校验、时间解析、目录筛选和 Parquet 读取均委托给内嵌 Java 核心（`fqdb-core`）。

## 二、MCP Stdio 服务

通过 `fqdb mcp`（或 `python -m fqdb mcp`）启动标准 JSON-RPC 2.0 stdio 服务，可用 `-d / --data-dir` 指定数据根目录：

```bash
fqdb mcp -d /path/to/fqdb-data
```

也可以[直接运行 JAR 或 Java 容器](JAVA_MIGRATION.md)。两种入口共用 Spring 中的工具定义、参数处理和结果生成。独立运行时，显式前台下载在当前进程内完成。后台下载要求已有同数据根的常驻服务。

### 客户端配置示例

```json
{
  "mcpServers": {
    "fqdb": {
      "command": "fqdb",
      "args": ["mcp", "-d", "/path/to/fqdb-data"]
    }
  }
}
```

若使用独立虚拟环境或 Conda 环境，请将 `command` 设为对应解释器，并把 `args` 设为 `["-m", "fqdb", "mcp", "-d", "/path/to/fqdb-data"]`。

### 提供的 MCP 工具

| 工具 | 说明 | 是否自动下载 |
| --- | --- | --- |
| `status` | 查看当前数据根目录、服务运行状态及本地数据集计数 | 否 |
| `list_datasets` | 列出可用的完整数据集 `scope` 与时间列 | 否 |
| `dataset_schema` | 按 `scope` 查看数据集字段定义、类型与契约元数据 | 否 |
| `catalog_entries` | 按 `scope`（或前缀）与 `start_date`/`end_date` 筛选本地目录包 | 否 |
| `load_market_data` | 按 `scope`、`start_date`/`end_date`、`instruments`、`fields` 读取数据并分页返回 JSON（默认 `limit=200`） | 默认否（`auto_download=false`） |
| `download_market_data` | 按 `scope` 与 `start_date`/`end_date` 显式下载已发布数据包 | 是 |
| `refresh_catalog` | 从配置源同步磁力目录清单 | 是 |

MCP 服务同时暴露只读资源 `fqdb://skill`，返回内置 Skill 文档内容。

## 三、Agent Skill

仓库内置标准 Skill 定义：[skills/fqdb/SKILL.md](../skills/fqdb/SKILL.md)，打包后的 Python wheel 也会一并包含。

```bash
# 查看内置 Skill 内容
fqdb skill

# 查看 Skill 文件路径
fqdb skill --path

# 安装到 Agent 技能目录（如 ~/.agents/skills/fqdb/SKILL.md）
fqdb skill --install ~/.agents/skills
```
