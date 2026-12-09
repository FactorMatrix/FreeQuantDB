# FreeQuantDB 代码架构

FreeQuantDB 交付一个 Python 包 `fqdb`。浏览器加载前端静态文件，通过同源 HTTP 请求访问 Python 后端。SDK 和 CLI 调用同一套业务服务。Docker Compose 仅启动一个 `fqdb` 容器，由数据根的 worker 同时提供工作台、API 和 BT 后台。[业务规则](BUSINESS_RULES.md) · [Docker 启动配置](../compose.yaml)

## 代码放在哪里

以 `src/fqdb/` 为起点。后台按控制器、业务服务和存储职责分层，行情、发布和传输等能力按业务划分。

| 层次 | 维护入口 | 职责 |
| --- | --- | --- |
| 前端 | [frontend/static](../src/fqdb/frontend/static/) | `routes.js` 注册页面，`pages/` 组织页面，`components/` 承载交互，CSS、字体和图标随 Python 包交付。 |
| Python 和 CLI 入口 | [api.py](../src/fqdb/api.py)、[cli](../src/fqdb/cli/)、[web](../src/fqdb/web/) | `import fqdb` 的公开接口、`fqdb` 命令和 `fqdb.web.run` 从这里进入。`startup.py` 处理数据根选择与后台激活。 |
| HTTP 控制器 | [backend/controllers](../src/fqdb/backend/controllers/) | `app.py` 装配 FastAPI 与静态目录。`access.py` 校验访问权限和数据根。`gateway.py` 管理网页会话，`console.py` 接收视图和查询请求，`actions.py` 处理操作请求。 |
| 看板读取 | [backend/dashboard](../src/fqdb/backend/dashboard/) | `Dashboard` 注册视图。`catalog.py` 汇总数据集、包和本地查询结果，`coverage.py` 计算逐日状态与封档覆盖，`operations.py` 提供任务和运行状态。 |
| 业务服务 | [backend/services](../src/fqdb/backend/services/) | `core.py` 中的 `Owner` 为每个数据根装配服务。`actions.py` 声明动作、加锁和 worker 要求。`catalogs.py` 选包，`transfers.py` 运行下载，`seeding.py` 管理做种，`checks.py` 检查与修复，`subscriptions.py` 和 `jobs.py` 调度订阅与作业。 |
| 存储访问 | [backend/repositories](../src/fqdb/backend/repositories/) | `metadata.py` 提供按数据根使用的 `Store`。`database.py` 管理 SQLite 连接与建表，`registry.py` 管理数据集和订阅，`entries.py` 读写包版本，`snapshots.py` 管理活动文件与切换恢复。`tasks.py` 和 `jobs.py` 分别保存传输任务及后台作业。`market.py` 和 `descriptor_query.py` 读取 Parquet。 |
| 目录、契约与发布 | [catalog](../src/fqdb/catalog/)、[schema](../src/fqdb/schema/)、[publish](../src/fqdb/publish/)、[validation](../src/fqdb/validation/) | 解析和核对公开目录，定义字段、交易日与标的契约，生成包、描述和归档，复检本机文件。`planning/` 按范围选择包。 |
| 传输和系统接口 | [bt](../src/fqdb/bt/)、[easytier](../src/fqdb/easytier/)、[adapters](../src/fqdb/adapters/) | `bt/` 调用 libtorrent 的原生接口，`easytier/` 处理可选组网，`adapters/` 提供标准化输入接口。 |

## 跟踪一次请求

| 操作 | 经过的模块 | 落点 |
| --- | --- | --- |
| 在看板点开某一天 | 覆盖组件 → `GET /api/console/coverage` → `Dashboard` → `CatalogViews` | 目录提供逐日条数，本机文件和传输任务提供覆盖状态。 |
| 预览并下载数据包 | 控制器预览、动作请求 → `Catalogs` → `Transfers` → libtorrent | 计划可先查看。执行下载后，在暂存区校验文件，再通过 `Store` 启用相应版本。SDK 和 CLI 也使用服务动作。 |
| 按标的查询 | `POST /api/query` → `CatalogViews.query` → 行情或自定义 Parquet 查询 | 按数据集、频率、日期和字段读取本机文件，返回一页记录或本页 CSV。SDK 的 `fqdb.load` 按日期核对同一数据根的覆盖，按需下载后读取行情。 |
| 发布一份标准行情 | CLI 或 `fqdb.jobs` 作业 → `Owner.publish` → `Publisher` | 校验契约和交易日，生成文件与原生 BT 元数据，登记版本。导出目录和向网络提供文件各有单独操作。 |

## 运行与持久化

[service/daemon.py](../src/fqdb/service/daemon.py) 负责启动 worker、装配 HTTP 应用和释放数据根锁，`service/client.py` 供 SDK 和 CLI 连接当前数据根。Docker 入口 `python -m fqdb.service.daemon --container` 启动一个常驻 worker。浏览器通过 Gateway 获取访问会话，FastAPI 在同一端口提供页面和 API。BT 使用自己的监听端口，原生会话按需建立。[Dockerfile](../Dockerfile)

独立安装的 EasyTier 种源桥通过固定的 Python 导入入口读取公开配置和节点地址，桥脚本与工作台可以分别升级。

本机每个数据根同一时间只有一个 worker 持有运行锁。`Client` 复用已有 worker，部分有限操作也可在获得数据根锁后就地执行。服务运行锁保护共享的任务与原生会话，存储锁协调发布和文件切换。关闭网页释放管理会话，后台按下载、共享和订阅状态继续工作。显式启动的前台做种随调用进程退出。[工作台与后台](DASHBOARD.md)

公开 `catalog/` 保存索引和包说明，`data/` 按相对路径保存 Parquet。数据根的 `.state/` 保存 SQLite 元数据、验证与续传证据、修订历史、暂存文件和日志。修改磁力目录时应核对已有包的内容身份，切换数据根时应核对记录的存储身份。[数据共享标准](DATA_SHARING_STANDARD.md)

看板启动时先显示当前数据根最近一次成功的汇总。后台从 `.state/state/dashboard-overview.json` 恢复快照，校验目录和文件后读取一次任务历史，再原子保存新结果。首次使用时，页面显示校验进度。多个浏览器和手动点击共用进行中的校验。目录同步、发布、下载落盘或本地删除发生在校验开始之后时，后台再排一次校验，合并这段时间内的变更。外部直接改盘由定期核验或「校验本地数据」发现。

看板每轮用一个请求读取当前下载标记、可见失败数和快照版本。只有版本变化时，服务才随这个响应附上新汇总。静态脚本和样式使用浏览器缓存校验，文本资源和完整汇总按客户端支持的方式压缩传输。详情和查询按选定范围读取文件证据。

## 扩展入口

- **增加操作**。先在所属业务服务实现规则，再在服务动作表声明是否需要 worker、运行锁及本机权限。按需接入控制器或 CLI，复用相同的服务方法。
- **增加看板读接口**。在 `backend/dashboard/` 生成响应并注册视图。前端使用现有同源接口读取结果。纯展示变更在 `frontend/static/` 处理。
- **增加存储能力**。在负责该记录的仓储中定义查询与事务。多个记录必须同步生效时，共用同一事务。新的持久化规则同时验证重启恢复和并发读写。
- **增加数据契约**。通用数据按数据集索引声明标的列、时间列和字段。新增内置行情类型时同时核对 `schema/`、发布、离线查询和质量检查，使用合成数据验收。[行情契约](MARKET_DATA.md)
