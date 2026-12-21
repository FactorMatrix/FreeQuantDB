# FreeQuantDB 数据共享标准

准备允许再次分发的标准化 Parquet，然后生成包描述、导出静态目录、启动做种。把公开目录的 `index.json` 地址发给下载者。目录站点提供 JSON，Parquet 由 BitTorrent 节点传输。数据的字段含义、单位、时区和使用许可可随目录放在单独的 README。

内置格式的行情可用 `fqdb publish`。自定义行情、财报、预估和公告等数据可用 `fqdb catalog describe`，由作者声明列定义。两种方式都生成逐日条数、文件 SHA-256 和磁力链接。发布者和下载者应使用支持本文标准的 FQDB，例如当前源码版。[Python 安装说明](PYTHON_SUPPORT.md)

## 两条基础规则

1. **发布按日包、月包、年包逐级归档。** 每个自然日都要交代。该月结束且日包和无增量声明齐全后封月包。该年结束且各月都已封档或确认无增量后封年包。[分包与封档规则](#分包与封档规则)
2. **覆盖依据公开逐日声明和本地可用性。** 看板显示「就绪」「未下载」「正在下载」「需替换」「无增量」「无数据」。月、年覆盖的颜色和条数以完整归档为准。[覆盖状态规则](#覆盖状态规则)

## 发布接口与工作台

| 提供的内容 | 工作台如何使用 |
| --- | --- |
| 公开根索引 `index.json` | 列出需要同步的数据集和数据包。 |
| 可选的 `labels.json` | 提供各层目录标识的显示名，适用于目录树和数据集标题。 |
| 可选的 `easytier.json` | 为当前数据根提供可替换的公开 EasyTier 配置。 |
| 数据集索引 `index.json` | 从路径读取市场、资产、数据类型和频率的标识，从 JSON 读取记录列和日期声明。看板、数据集、查询和下载管理共用这些信息。 |
| 可选的 `schema.json` | 位于数据集 `index.json` 同级，提供机器可读的字段定义、逻辑类型、嵌套结构、单位和展示分组。 |
| 可选的 `state.json` | 位于数据集 `index.json` 同级，提供布尔状态列的默认初始状态。 |
| 可选的 `README.md` | 位于数据集 `index.json` 同级，记录数据来源、许可、使用说明和日期口径。 |
| 数据包描述 `*.parquet.json` | 读取年月日周期、逐日条数、文件大小、磁力链接和校验值，生成覆盖日历、下载和校验操作。 |
| 对应的本地 Parquet | 查询使用数据集索引声明的标的列和时间列，其余查询列及物理类型来自 Parquet。 |

各文件职责独立，不重复维护同一信息。自建的数据集用自己的标识、频率和列名，按照同一个目录格式接入。工作台可在只有目录时展示数据集、包、字段说明和覆盖状态。本地具备与目录一致的 Parquet 后，可查询实际记录。

第三方发布者可提供根 `index.json` 的地址，也可交付一个目录或单份 JSON 供导入。工作台以本地 `catalog/` 中实际存在的文件为准，完成同步后重读目录。删除数据集索引会移除对应范围，删除数据包描述后，日历按其他仍存在的声明重新计算。可通过 `fqdb catalog import` 单独替换 `labels.json` 和 `easytier.json`。[EasyTier 配置](EASYTIER.md)

自定义数据的查询日期包含首尾两天，标的留空时查询所有标的。时间列为带时区的时间戳时，还可按带时区的开始和结束时间筛选。查询接口将日期和时间序列化成 ISO 文本，将十进制值及超出 JavaScript 精确范围的整数以字符串返回。嵌套值在查询接口中保留 JSON 结构，在 CSV 中保存为 JSON 文本。

## 数据集及提供范围

同一个数据集使用稳定的 `市场/资产/数据类型` 标识，每个频率单独设目录。四段路径各为 1 至 64 个字符，以小写字母或数字开头，其余字符可用小写字母、数字、下划线和连字符。独立发布的数据使用自己的标识，便于下载者区分不同来源或口径的数据。频率描述记录本身的频率，分包周期决定一份文件装多少日期。日线封成月包后仍是日线。

```text
catalog/index.json
catalog/demo-venue/otc-note/disclosures/by-event/index.json
catalog/demo-venue/otc-note/disclosures/by-event/2025/03/20250303.parquet.json
data/demo-venue/otc-note/disclosures/by-event/2025/03/20250303.parquet
```

年、月、日包的路径固定。包描述的相对路径从数据集标识开始。

| 包周期 | 相对于 `catalog/demo-venue/otc-note/disclosures/by-event/` 的包描述路径 |
| --- | --- |
| 日 `YYYYMMDD` | `2025/03/20250303.parquet.json` |
| 月 `YYYYMM` | `2025/03/202503.parquet.json` |
| 年 `YYYY` | `2025/2025.parquet.json` |

根索引使用 `schema_version: 5`。`datasets` 列出数据集索引，`packages` 列出包描述，均为相对于公开目录根的路径。同步时只读取根索引列出的文件，每份包描述的所属数据集必须也在根里。导出命令会生成根索引。

每个数据集及频率有一份数据集索引。自行编写 JSON 时使用以下字段。

| 字段 | 规则 |
| --- | --- |
| `schema_version` | 必填，整数 `5`。 |
| `name` | 必填，数据集的描述性名称。 |
| `fields` | 必填，按 Parquet 实际顺序列出全部列名，列名互不重复。 |
| `instrument_column`、`time_column` | 必填，分别指向 `fields` 中的标的列和时间列，两者需为不同列。 |
| `kind` | 行情用 `market`，按事件记录的数据用 `event`，省略时按 `market` 处理。 |
| `provided_range` | 可选，用 `start_date` 和 `end_date` 声明提供范围，含两端。 |
| `period_states` | 可选，按自然日声明 `empty`，表示已确认无增量，详见[每天怎样声明](#每天怎样声明)。 |

新增市场或频率时，建立相应目录和数据集索引，再把索引路径加入根索引。任意合法标识均可使用。下载、订阅和本地路径以目录标识为准。目录标签只影响显示。不允许将 `field_descriptions`、`event_types`、`groups` 等字段说明属性加入 `index.json`。

## 数据集字段定义标准（`schema.json`）

`schema.json` 位于对应数据集 `index.json` 同级（`catalog/<market>/<asset>/<data_type>/<frequency>/schema.json`），独立使用 `schema_version: 1`，不影响 `index.json` 的版本（`5`），也不参与磁力身份、数据包哈希或文件命名计算。

根对象属性：

| 属性 | 类型 | 要求 |
| --- | --- | --- |
| `schema_version` | integer | 必填，固定为 `1` |
| `fields` | object | 必填，字段定义 |
| `groups` | object | 可选，字段展示分组键到显示名称的映射 |

字段定义对象属性：

| 属性 | 类型 | 要求 |
| --- | --- | --- |
| `type` | string | 必填，字段数据类型 |
| `logical_type` | string | 可选，逻辑数据类型 |
| `description` | string | 可选，字段含义（普通文本，禁止作为可执行代码或 HTML 注入） |
| `unit` | string | 可选，字段单位 |
| `nullable` | boolean | 可选，是否允许空值；省略表示未声明，不得推断为 `true` 或 `false` |
| `group` | string | 可选，所属展示分组，必须引用已定义的 `groups` 键 |
| `fields` | object | 可选，递归子字段定义（适用于 `struct` 或 `logical_type: "json"` / `type: "object"`） |
| `items` | object | 可选，数组元素定义（适用于 `list` 或 `type: "array"`） |

核心规则：

1. 顶层 `fields` 的键必须与同级 `index.json.fields` 声明的列名集合一致，展示顺序以 `index.json.fields` 为准。
2. `fields` 允许递归嵌套，支持多层 JSON 对象、Parquet `struct` 等复合数据；`items` 用于定义数组元素，元素可以是基础类型或复合对象。
3. `groups` 仅用于展示分类，不代表实际数据层级；同一分组内按实际字段顺序展示，未声明 `group` 的字段直接展示。分组与字段嵌套可同时使用。
4. 嵌套字段必须对应真实数据内容，不得虚构字段；不在 `schema.json` 中重复定义状态默认值。
5. 字段可缺失与字段值为 `null` 是不同概念；在事件 JSON 中，缺失字段表示当天未发生对应事件，`null` 不得自动解释为 `false`。

### 数据类型与逻辑类型

顶层字段 `type` 应与实际 Parquet/Arrow 物理类型对应：

- 标量：`string`、`boolean`、`int8`、`int16`、`int32`、`int64`、`uint8`、`uint16`、`uint32`、`uint64`、`float32`、`float64`、`decimal`、`date32`、`date64`、`timestamp`、`binary`
- 复合：`struct`、`list`、`map`

JSON 内部字段可使用逻辑类型（不无依据地声明特定物理位宽）：`string`、`boolean`、`integer`、`number`、`object`、`array`。

对于字符串承载 JSON 的列，顶层声明为 `type: "string"`、`logical_type: "json"`，并在 `fields` 中描述内部结构。时间精度、时区、Decimal 精度/小数位等参数化类型优先与现有 Parquet/Arrow 类型系统保持一致。

### 示例：普通平铺、嵌套事件、分组与第三方自定义数据

普通行情数据集可保持平铺字段定义：

```json
{
  "schema_version": 1,
  "fields": {
    "instrument": { "type": "string", "description": "标的代码", "nullable": false },
    "trading_date": { "type": "date32", "description": "交易日期", "nullable": false },
    "close": { "type": "float64", "description": "收盘价" }
  }
}
```

事件数据集可用 `logical_type: "json"` 递归描述嵌套事件与单字段状态：

```json
{
  "schema_version": 1,
  "fields": {
    "instrument": { "type": "string", "description": "标的代码", "nullable": false },
    "date": { "type": "date32", "description": "事件记录日期", "nullable": false },
    "events": {
      "type": "string",
      "logical_type": "json",
      "description": "事件集合",
      "nullable": false,
      "fields": {
        "is_flagged": { "type": "boolean", "description": "标记状态变更" },
        "adjustment": {
          "type": "object",
          "description": "调整事件",
          "fields": {
            "ratio": { "type": "number", "description": "调整比例" },
            "effective_date": { "type": "string", "logical_type": "date", "description": "生效日期" }
          }
        }
      }
    }
  }
}
```

宽表数据集可使用 `groups` 对字段做展示分类（分组键由发布者自行定义，系统不硬编码具体分类名）：

```json
{
  "schema_version": 1,
  "groups": {
    "basic": "基础信息",
    "metrics": "指标"
  },
  "fields": {
    "instrument": { "type": "string", "description": "标的代码", "group": "basic" },
    "value": { "type": "float64", "description": "指标值", "unit": "unit", "group": "metrics" },
    "tags": { "type": "list", "description": "标签列表", "items": { "type": "string" } }
  }
}
```

### 日期与事件的一般性规范

- `date` 为事件记录日期，具体口径由数据集在其 `README.md` 与字段说明中明确。
- 历史初始化日期不得伪装为真实公告日期；公告日期与生效日期不同且具有实际意义时，应在事件内部保留对应日期字段。
- 同日同标的允许多条事件记录，同日同类多事件不得被覆盖或丢失。

### 同级可选文件发现、同步、校验与容错

- 发现顺序：从根 `index.json` 发现数据集索引后，自动探测同级可选文件 `schema.json`、`state.json`、`README.md`，无需修改根或数据集 `index.json` 的 v5 属性。
- 同步规则：同级可选文件不存在（本地缺失或 HTTP 404）时正常跳过；必须区分 HTTP 404 与临时网络错误/权限错误，不得把临时错误视为远端删除；同一来源更新时按受管规则更新，确认远端删除时清理受管文件；不覆盖用户手工维护的本地文件；不允许不同来源静默覆盖彼此的字段定义；导出数据集时携带其有效的同级可选文件，删除数据集时按受管规则处理其同级文件。
- 安全边界：所有同步与导入路径严格限定在合法 Catalog 数据集目录内，防止路径穿越和任意文件覆盖；限制文件大小、递归深度与字段数量。
- 校验与回退：校验 `schema_version`、根/字段属性、顶层字段集合与 `index.json.fields` 一致性、`type` / `logical_type` 合法性、`group` 引用有效性、`fields`/`items` 与复合类型匹配、`state.json` 引用字段存在且为 `boolean`；本地存在 Parquet 时进一步核对顶层物理类型一致性，无本地 Parquet 时仅展示目录声明并不得声称已校验物理类型。校验失败或版本不支持时保留上一份有效文件、明确提示并回退到 `index.json` 基础字段展示，不影响标准数据集的识别、下载和分发。

### 重放布尔状态事件

布尔状态事件可以在数据集 `index.json` 同级发布 `state.json`。重放程序从发布目录单独读取此文件。数据集类型为 `event`，同级索引通过 `provided_range` 声明覆盖范围。

```json
{
  "schema_version": 1,
  "default_state": {"is_st": false}
}
```

`default_state` 为非空对象，值为 JSON 布尔值。键支持两种形式：

1. Parquet 顶层布尔状态列（例如 `is_st`）。
2. JSON 或 `struct` 内部的布尔状态字段，使用点分完整字段路径无歧义引用（例如 `events.is_st`）。不得依赖特定业务名称猜测状态字段位置，也不得静默匹配多个同名字段。

状态默认值仅在 `state.json` 维护，工作台根据字段路径自动关联展示。

每只标的从 `provided_range.start_date` 和上市日中较晚的一天使用 `default_state`。状态事件在对应日期生效；缺失状态事件时延续上一状态；显式 `false` 表示状态解除；`null` 不得解释为 `false`；已确认无增量的日期延续状态；未确认覆盖的日期不能推断状态有效；上市前、退市后及覆盖范围外不适用状态。同日不同状态字段可同时更新，同日同一状态字段冲突时须有确定规则。

### 目录显示名对照表

工作台按「市场 / 资产 / 数据类型 / 频率」组成完整的数据集标题，目录树使用相同的逐层显示名。把可选的 `labels.json` 放在公开根索引旁边。它是唯一的名称对照表，四组键依次为 `market`、`asset`、`data_type` 和 `frequency`。每一段查对应组，查不到就保留该段目录原名。已有 `name` 或内嵌 `labels` 的数据集索引也按同一套路径与字典规则生成标题。

```json
{
  "market": {"demo-venue": "示例市场"},
  "asset": {"otc-note": "场外票据"},
  "data_type": {"quotes": "报价", "disclosures": "披露"},
  "frequency": {"15m": "15 分钟", "by-event": "按事件"}
}
```

例如 `demo-venue/otc-note/disclosures/by-event/index.json` 显示为「示例市场 / 场外票据 / 披露 / 按事件」。省略 `by-event` 的映射时，末段显示 `by-event`。

默认源和手动导入的单个数据集索引使用数据根下当前的 `catalog/labels.json`。默认源的根索引、公开组网配置和随附说明也保存在该数据根的 `catalog/` 中。默认数据根为 `~/.fqdb`，也可选择其他数据根。默认源刷新时更新随源同步且未手工修改的名称表，手工修改过的本地表会保留。更改本地名称表后，工作台重新读取目录时采用新名称。

同步第三方数据源或导入整份目录时，使用该目录根的 `labels.json`。解析后的名称保存在本地同步元数据中，数据集索引保持原样。第三方字典删除后，再次同步或导入时相关路径段使用原目录名。

## 多来源同步与订阅

在「设置 → 磁力链接源」中逐个添加本地目录、HTTP(S) 静态站点或 GitHub Raw 地址。可以填写根目录或它的 `index.json`。例如 `https://raw.githubusercontent.com/<owner>/<repo>/<branch>/catalog/index.json`。网页预览地址不提供原始 JSON。要在独立环境里替换内置默认源，在启动进程前将 `FQDB_DEFAULT_CATALOG_SOURCE` 设为自己的目录或 URL。已经保存的源和订阅仍使用各自的配置。

- 一个数据根中，同一路径只对应一份索引或包描述。两个来源可提供字节一致的索引和互补的分期包。相同内容再次同步时保留原来源和名称。另一来源试图用不同内容覆盖受管路径时，整个快照会被拒绝，并报告 `Catalog source conflict` 与冲突路径。两套数据若会独立演进，应从一开始使用不同的数据集标识。
- 新订阅未指定来源时，优先跟随数据集索引所属的源。若由多个来源补齐不同周期，需要分别刷新相应来源。已手工修改的文件会保留，已手动隐藏的内容不会因为刷新而自动出现。
- 同一来源修订包时更新描述和磁力。订阅按新身份校验，旧版本不能证明新版本已就绪。声明了 `provided_range` 的增量目录可省略范围内未变化的描述。发布月包或年包并从索引移除细分包后，同步会清理被取代的受管描述，保留已下载的 Parquet。
- 导出时会从本地名称表选择所导出数据集用到的名称。建议每次导出到新目录，避免残留已下线的文件。附加源的名称仅用于对应数据集，附加源不能接管数据根的 EasyTier 配置。

## 一条命令验证独立发布和接力

在安装了当前源码版 fqdb、PyArrow 和时区数据库的环境中，从仓库根目录运行 [catalog_v5.py](../examples/catalog_v5.py)。可在命令末尾指定一个尚不存在的目录，省略时会创建并打印临时目录。

```bash
python examples/catalog_v5.py
```

脚本生成合成雨量记录，声明自定义列、按观测频率和无增量日，导出目录并在回环地址运行三个独立的数据根。发布端先给读者传包，读者再向第三端做种。两次下载都核对原文件 SHA-256，最后按东京时间筛选并读取 `millimeters`，预期结果是 `2.5`。脚本会关闭测试服务，保留输出供检查。对外提供目录时只发布 `public/` 里的内容。实际分发还需要在线的可达做种端。

## 从空目录自建与验证

### 生成示例数据集索引和 Parquet

每份 Parquet 的列名和顺序须与 `fields` 一致。标的列使用非空字符串，时间列使用非空日期或带时区的时间戳。日期按时间列的时区分组。事件数据中同一天、同一标的的多条记录均计入逐日条数。

下面的 Bash 示例需要已安装 `fqdb` 的 Python 环境。示例生成两份合成数据，分别是 15 分钟债券报价和按事件记录的披露评分。两个数据集在 3 月 3 日各有两条记录，4 日确认无增量，5 日起未声明。在同一个终端按顺序执行各段命令。`FQDB_USER_CONFIG` 将示例的数据根选择保存在临时目录。

```bash
demo_dir=$(mktemp -d)
export FQDB_USER_CONFIG="$demo_dir/user.json"
export FQDB_AUTOSTART=0
quote_scope=demo-venue/otc-note/quotes/15m
event_scope=demo-venue/otc-note/disclosures/by-event
quote_package="$quote_scope/2025/03/20250303.parquet.json"
event_package="$event_scope/2025/03/20250303.parquet.json"

python - "$demo_dir" <<'PY'
from datetime import UTC, date, datetime
import json
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

root = Path(sys.argv[1])


def write_example(stem, name, kind, columns):
    table = pa.table(columns)
    instrument, time, *_ = table.column_names
    index = {
        "schema_version": 5,
        "name": name,
        "kind": kind,
        "fields": table.column_names,
        "instrument_column": instrument,
        "time_column": time,
        "provided_range": {"start_date": "2025-03-03", "end_date": "2025-03-07"},
        "period_states": {"2025-03-04": "empty"},
    }
    (root / f"{stem}-index.json").write_text(
        json.dumps(index, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    pq.write_table(table, root / f"{stem}.parquet")


write_example("quotes", "示例债券报价", "market", {
    "note_code": ["NOTE-A", "NOTE-A"],
    "observed_at": [datetime(2025, 3, 3, 9, 0, tzinfo=UTC), datetime(2025, 3, 3, 9, 15, tzinfo=UTC)],
    "yield_estimate": [1.25, 1.30],
})
write_example("disclosures", "示例披露评分", "event", {
    "issuer_code": ["ISSUER-A", "ISSUER-A"],
    "reported_on": [date(2025, 3, 3), date(2025, 3, 3)],
    "score": [4, 7],
})
PY
```

### 生成包描述和公开目录

`--relative` 指定索引在目录里的标准相对路径。`catalog describe` 从已标准化的文件创建本地做种快照，同步生成包描述。每个示例日包的 `rows` 是 `2`，`daily_rows` 是 `{"2025-03-03": 2}`。`catalog check` 核对字段、大小、整包行数和日期覆盖等统计。

```bash
fqdb -d "$demo_dir/author" settings --listen 127.0.0.1:0 --discovery off
fqdb -d "$demo_dir/author" catalog import "$demo_dir/quotes-index.json" --relative "$quote_scope/index.json"
fqdb -d "$demo_dir/author" catalog import "$demo_dir/disclosures-index.json" --relative "$event_scope/index.json"
fqdb -d "$demo_dir/author" catalog describe "$quote_package" --input-file "$demo_dir/quotes.parquet"
fqdb -d "$demo_dir/author" catalog describe "$event_package" --input-file "$demo_dir/disclosures.parquet"
fqdb -d "$demo_dir/author" catalog check "$quote_package"
fqdb -d "$demo_dir/author" catalog check "$event_package"
fqdb -d "$demo_dir/author" catalog export "$demo_dir/public-catalog" --execute
cat "$demo_dir/public-catalog/index.json"
cat "$demo_dir/public-catalog/$event_package"
```

导出的根索引包含下面的条目。两个数据集索引由上面的脚本生成，具体包的 SHA-256、磁力链接和字节数以 `catalog describe` 生成的值为准。

```json
{
  "schema_version": 5,
  "datasets": [
    "demo-venue/otc-note/disclosures/by-event/index.json",
    "demo-venue/otc-note/quotes/15m/index.json"
  ],
  "packages": [
    "demo-venue/otc-note/disclosures/by-event/2025/03/20250303.parquet.json",
    "demo-venue/otc-note/quotes/15m/2025/03/20250303.parquet.json"
  ]
}
```

### 在新数据根读取已有的 JSON 和 Parquet

如果已经拿到了公开目录和对应 Parquet，用根索引一次导入所有说明文件，再按同样的相对路径放置对应的原始文件。目录下的 `*.parquet.json` 对应数据目录下的 `*.parquet`。保留 Parquet 原始字节以匹配 SHA-256。

```bash
fqdb -d "$demo_dir/reader" settings --listen 127.0.0.1:0 --discovery off
fqdb -d "$demo_dir/reader" catalog import "$demo_dir/public-catalog/index.json"
for package in "$quote_package" "$event_package"; do
  relative=${package%.json}
  target="$demo_dir/reader/data/$relative"
  mkdir -p "$(dirname "$target")"
  cp "$demo_dir/author/data/$relative" "$target"
done
fqdb -d "$demo_dir/reader" gateway --background --no-browser
```

打开命令输出的工作台地址。在「数据集」可看到两条完整的目录标题和各自的频率。在看板打开 2025 年 3 月，核对 3 日的 `2 条`、4 日的「无增量」和 5 日的「无数据」。在「查询」选择相应数据集和 `2025-03-03`，可查询两个报价或两条同日披露记录。每个包的详情可用「校验本地哈希」核对原始文件。

### 用回环地址试做种和下载

使用另一个空数据根模拟下载者。发布端和下载端都绑定本机回环地址，并关闭自动发现。发布端启动后读取实际 BT 端口，再配置下载端直连。下载端只同步 JSON，通过原磁力接收 Parquet。

```bash
fqdb -d "$demo_dir/author" provider start --dataset "$quote_scope" --dataset "$event_scope" > "$demo_dir/provider.json"
seed_port=$(python -c 'import json, sys; print(json.load(sys.stdin)["listen_port"])' < "$demo_dir/provider.json")
fqdb -d "$demo_dir/receiver" settings --listen 127.0.0.1:0 --discovery off
fqdb -d "$demo_dir/receiver" catalog add "$demo_dir/public-catalog/index.json"
fqdb -d "$demo_dir/receiver" peers add 127.0.0.1 "$seed_port"
fqdb -d "$demo_dir/receiver" catalog download "$quote_package"
fqdb -d "$demo_dir/receiver" catalog download "$event_package"
python - "$demo_dir" "$quote_package" "$event_package" <<'PY'
from hashlib import file_digest
import json
from pathlib import Path
import sys

root = Path(sys.argv[1])
for relative in sys.argv[2:]:
    descriptor = json.loads((root / "public-catalog" / relative).read_bytes())
    path = root / "receiver" / "data" / relative.removesuffix(".json")
    with path.open("rb") as data:
        digest = file_digest(data, "sha256").hexdigest()
    if digest != descriptor["sha256"]:
        raise SystemExit(f"SHA-256 不一致 {relative}")
    print(f"SHA-256 一致 {relative}")
PY
```

验证结束后可用 `fqdb -d "$demo_dir/author" service stop`、`fqdb -d "$demo_dir/reader" service stop` 和 `fqdb -d "$demo_dir/receiver" service stop` 关闭三个示例进程。示例目录的绝对路径可用 `printf '%s\n' "$demo_dir"` 查看。

## 每天怎样声明

| 日期情况 | 声明和客户端行为 |
| --- | --- |
| 有数据 | 对应包的 `daily_rows` 写当天实有条数。覆盖详情显示条数和当前本地状态。当前文件可用时显示「就绪」，正在传输时显示「正在下载」，本机有旧版且新版可下载时显示「需替换」，其余可下载的包显示「未下载」。 |
| 无增量 | 确认休市或当天无新增记录时，在包的 `daily_rows` 写 `0`，或在数据集索引的 `period_states` 写 `empty`。 |
| 无数据 | 当天缺少这两种声明。日历保留该日期，发布覆盖记为缺。 |

`provided_range` 包含两端。`period_states` 用 `YYYY-MM-DD` 作为键，适用于同一数据集和频率的全部包。确认无增量时按日更新索引即可，省去空 Parquet 和空磁力。当天改为有记录时，移除该日的无增量声明，再生成包描述。本地文件、下载、失败和修订任务状态由工作台管理。

## 发布包和封档

用 `YYYY`、`YYYYMM`、`YYYYMMDD` 表示年、月、日包。包描述须记录实际起止日期、行数、标的数、记录日期数、文件字节数和磁力。新版发布命令同时写入文件的 SHA-256。BT info-hash 标识原始种子，SHA-256 标识整份文件字节。

| 包描述字段 | 规则 |
| --- | --- |
| `start_date`、`end_date` | 首尾有记录的日期，使用 `YYYY-MM-DD`。 |
| `rows`、`instruments`、`trading_days`、`size_bytes` | 正整数，依次为总行数、唯一标的数、有记录的日期数、原文件字节数。事件数据的 `trading_days` 同样表示有记录的日期数。 |
| `daily_rows` | 必填，按下文规则声明每日条数。 |
| `sha256` | 原 Parquet 的 64 位小写十六进制 SHA-256。自建数据源应提供这个值，便于校验已经拿到的本地文件。 |
| `magnet` | 与原文件对应的 BitTorrent 磁力链接，包含 `xt=urn:btih:`。发布可下载的数据包时使用 `catalog describe` 或 `publish` 生成。 |
| `rollup` | 可选，记录历史归档使用的子包身份，见[归档与分发](#归档与分发)。 |

包描述的 `daily_rows` 键为 `YYYY-MM-DD`，值为该日的记录条数。日期必须落在文件名所指的年、月或日内，条数之和等于 `rows`，正数日期数等于 `trading_days`，首尾正数日期等于实际 `start_date` 和 `end_date`。已确认无增量的日期可以位于首尾记录日期之前或之后。

```json
{"daily_rows": {"2025-03-03": 2, "2025-03-04": 0, "2025-03-05": 1}}
```

### 分包与封档规则

| 周期 | 更新规则 |
| --- | --- |
| 日包 | 按数据集和频率每天更新。有记录时发布日包并声明条数。确认休市或无增量时，在 `period_states` 写 `empty`，或在归档的 `daily_rows` 写 0。无增量日只发布状态。 |
| 月包 | 当月持续发布日包和无增量声明。月底过后核对每个适用自然日，日包和无增量声明齐全才能封月包。月包保留逐日条数。整月确认无增量时仅保留声明。 |
| 年包 | 本年持续发布日包和已封档的月包。年底过后逐月核对，所有适用月份已封档或确认无增量才能封年包。年包保留全年的逐日条数。全年确认无增量时仅保留声明。 |

完整归档须核对文件名所指周期与 `provided_range` 交集中的每个自然日。省略提供范围时按完整周期核对。缺少证据的日期留空，封档时计作缺口。无增量的周期依据已确认的日期声明交付，无需生成空 Parquet 或磁力。

### 覆盖状态规则

| 状态 | 判断规则 |
| --- | --- |
| 就绪 | 有记录，且与目录当前版本一致的文件已在本机可用。 |
| 未下载 | 有记录且有有效磁力，本机没有可替换的旧版，也没有就绪的当前版本。 |
| 正在下载 | 有记录且有有效磁力，当前包的下载任务正在传输，文件尚未就绪。 |
| 需替换 | 本机有可识别的旧版文件，同一数据包发布了带有效磁力的新版。下载并校验通过后，新版替换本地当前文件。 |
| 无增量 | 已明确确认记录数为 0，来源是 `daily_rows` 中的 0 或数据集索引里的 `empty`。 |
| 无数据 | 缺少日期声明，或目录声明有记录但没有可用文件和有效磁力。 |

同日有多份包声明时，日包优先于月包，月包优先于年包。看板的月、年状态依据已经发布并逐日齐全的相应归档。完整年包也可提供其中月份的覆盖。尚未封档的周期可在展开页选择日期并查看日记录，日期入口留空进度。排队、等待节点、暂停或失败时按本地版本显示「未下载」或「需替换」，具体进度与任务详情在下载管理查看。下载状态由工作台本地判定。

## 发布内置格式的行情

用 `fqdb -d "$PWD/author" datasets` 查看内置本地行情合同模板。从返回数组中取所需数据集对象，保存为 `market-contract.json`。核定该数据的来源、再分发许可、价格与量额单位、K 线时间含义和交易日口径，核定后在本地合同设置 `"units_confirmed": true`。公开目录由程序从本地合同生成所需字段。[行情字段规范](MARKET_DATA.md)

```bash
fqdb -d "$PWD/author" register "$PWD/market-contract.json"
fqdb -d "$PWD/author" publish cn/stock/base/1d "$PWD/daily.parquet" --granularity day
fqdb -d "$PWD/author" publish cn/stock/base/1d --aggregate --granularity month --period 202501 --complete
fqdb -d "$PWD/author" publish cn/stock/base/1d --aggregate --granularity year --period 2025 --complete
```

日线按 `trading_date` 归入日包。分钟线需要可靠的交易日归属，多交易日输入可用 `--trading-dates-file` 提供按 Parquet 行顺序排列的 ISO 日期数组。属于下一交易日的夜盘仍归到其交易日的包中。

使用 `--complete` 封档时，程序核对周期已经结束及适用范围内每个自然日的覆盖证据。用本地行情合同的 `calendars` 提供交易日期，用 `instruments` 提供日期到标的状态和预期条数的映射。确认无增量的日期可在数据集索引中声明。缺少证据的日期会阻止封档。

通过 `catalog describe` 发布的自定义月包、年包也要遵守同样的日期和计数规则。作者准备对应时期的标准化 Parquet，再按该周期的路径生成描述。已有目录中的归档输入信息仍可用于核对子包版本。

## 对外发布、验收和修订

1. 将导出目录里的根索引、数据集索引和包描述按原路径部署到静态站点。需要统一显示名时，将 `labels.json` 放在公开根索引旁边。分享可直接读取的 HTTPS `index.json` 地址。如果将导出目录上传到自己的 GitHub 仓库的 `catalog/`，Raw 地址形如 `https://raw.githubusercontent.com/<owner>/<repo>/<branch>/catalog/index.json`。更换目录快照时先上传新描述，再更新根索引。修改同一路径下的描述时，优先一次性发布整个快照。
2. 在发布端为数据集启动做种，并保留发布时的 Parquet、数据根和相关做种状态。更正文件时重新执行 `publish` 或 `catalog describe`，导出新的目录快照。包路径随数据期保持稳定，文件字节改变会生成新的 BT info-hash。只更新无增量声明时重新导入数据集索引并导出即可。
3. 用另一台设备或独立数据根接入你发布的目录，下载一个明确的包。下载后可在该包详情点击「校验本地哈希」，或比对实际文件的 SHA-256 与目录的 `sha256`。若要验收接力做种，让下载端从自己的副本做种。原提供端下线后，再用一个空数据根下载同一包并核对 SHA-256。

在真实网络上发布时，做种端使用下载者能访问的监听地址。用 `fqdb -d <发布数据根> provider status` 查看运行状态和实际监听端口。下载端用 `fqdb -d <下载数据根> catalog add <目录地址>` 同步，再用 `catalog download <数据包描述相对路径>` 下载。只在局域网内使用时，也可以用局域网的静态 HTTP 站点提供 JSON。连通性和做种操作见[工作台说明](DASHBOARD.md#命令行做种)。

也可以在「设置 → 磁力链接源」添加多个发布者的目录地址。点地址旁的「测试链接」可核对根索引，点「刷新」可把这条来源的目录应用到本地。刷新某个发布者的目录时，已从其他地址同步的独立数据集也能继续查看。同步后可在「数据集」选择下载。验收自建发布时可以用新的数据根模拟下载者。

部署方可在启动 `fqdb` 前设置环境变量 `FQDB_DEFAULT_CATALOG_SOURCE`，让未设置数据源的数据根默认使用自己的目录。已保存的默认数据源优先。GitHub Raw 目录在原链接发生连接错误时，可从同一仓库的 ZIP 快照读取根索引和 JSON 描述。

发布自己的目录后即可分享给别人。希望由 FreeQuantDB 官方目录收录，可在项目仓库提交 PR，附目录地址、数据说明、再分发许可和下载验证结果，供维护者审核。公开提交使用导出的 JSON 元数据。若在 PR 中提交目录文件，需要保留已有的根索引条目，并把新增的数据集和包路径加入对应列表。[官方目录结构](../catalog/README.md)

## 归档与分发

市场父包由实际参加合并的子包生成，月包使用日包，年包优先使用通过校验的月包，其他月份使用已校验的日包。同一个月份使用月包时，配方不会再重复引用该月的日包。父包的 `rollup` 固定这些输入的身份。

| 字段 | 内容 |
| --- | --- |
| `format` | `fqdb-parquet-v1` |
| `pyarrow` | `26.0.1`，PyArrow 与 Arrow C++ 使用同一版本 |
| `piece_size` | `262144` 字节，使用单文件 v1 BitTorrent |
| `inputs` | 依日期排序、互不重叠的子期。每项含 `period`、64 位小写十六进制 `sha256`、40 位小写十六进制 `info_hash`。 |

父包描述同时提供整包 `sha256`、`size_bytes` 和原磁力。其文件名取规范时期路径的文件名。配方不接受外部路径、命令或任意编码器选项。

作者在外部生成标准化 Parquet，再用 `catalog describe` 登记原文件。不同写入器即使输出相同的行，也可能产生不同的文件字节和磁力身份。请保留已发布的原文件及种子元数据。

用户下载月包或年包时，客户端复用该包已有的原文件和续传分片。还缺的分片由 libtorrent 按父包原磁力下载。客户端不会根据 `rollup` 重新编码子包。即使已有全部日包，首次获取月包仍可能需要连接持有该月包的做种节点。

已封档的父包进入新公开根索引，归入该父包的精确子包身份从默认入口省略。原文件保留给已经持有它的用户。子包修订或新增应触发重新验证封档，旧父包不覆盖新子版本。既有磁力描述没有配方时，仍按原磁力下载。

## 规模化 BT 分发与作用域会合

随着全量数据包增长至数万规模，继续让每个 `.parquet` 独立高频宣告 DHT 会压垮家用网络与 DHT 配额。FQDB 采用作用域会合与静默排队机制：

- **作用域会合（`fqdb:rv1:`）**：节点只按数据集范围（`dataset/frequency`，如 `cn/stock/base/1d`）在 DHT 上维护供给会合点 `sha1("fqdb:rv1:supply:" + scope)` 与需求会合点 `sha1("fqdb:rv1:demand:" + scope)`；下载端从需求 BEP 44 槽位（`fqdb:rv1:demand-slot:<scope>:<0..3>`）发布需求，由 NAT 后的做种节点主动唤醒排队种子并出站直连。
- **静默排队与兼容热集合**：默认通过 `hot_set_size = 64` 维持少量最近种子的传统逐文件 DHT 宣告以兼容旧客户端；其余历史种子以 `AUTO_MANAGED | SEED_MODE` 静默排队，平时不触发 DHT 宣告，仅在入站连接或 NAT 需求匹配时按需唤醒。全局 DHT 请求统一受 `DhtBudget` 令牌桶限制。
- **网络档位与可达性自适应**：`root-settings.json` 支持 `network_profile`（`home` / `server`），其中家用默认值限定 `connections_limit = 50`、`dht_upload_rate_limit = 8000`、`active_seeds = 32`、DHT 稳态速率 `0.2 ops/s`。节点根据端口映射、入站连接与配置在 `probing` / `reachable` / `nat` 间自动切换。
- **历史封档合包草案**：当单节点常驻种子超过约 3–5 万个或冷启/内存超出门禁时再按 [封档历史周期 Hybrid 合包规范草案](BUNDLE_STANDARD_DRAFT.md) 实施 BEP 52 Hybrid 多文件合包（当前仅作规范预研，未开启合包编码实现）。
