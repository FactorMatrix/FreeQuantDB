# 数据下载目录

公开目录包含 A 股、ETF、LOF、指数和国内期货的 190 个日线包。各数据集均有 2005 至 2025 年的年包、2026 年 1 至 11 月的月包和 12 月 1 至 4 日及 7、8 日的日包。更新磁力目录后可按数据集和日期范围下载。[根索引](index.json)

| 日线数据集 | 覆盖范围 | 包数 | 记录数 | 最新日包 |
| --- | --- | ---: | ---: | --- |
| [A 股](cn/stock/base/1d/README.md) | 2005-01-04 至 2026-12-08 | 38 | 16,539,600 | [2026-12-08](cn/stock/base/1d/2026/12/20261208.parquet.json) |
| [ETF](cn/etf/base/1d/README.md) | 2005-02-23 至 2026-12-08 | 38 | 1,706,950 | [2026-12-08](cn/etf/base/1d/2026/12/20261208.parquet.json) |
| [LOF](cn/lof/base/1d/README.md) | 2005-01-04 至 2026-12-08 | 38 | 1,029,481 | [2026-12-08](cn/lof/base/1d/2026/12/20261208.parquet.json) |
| [指数](cn/index/base/1d/README.md) | 2005-01-04 至 2026-12-08 | 38 | 24,293,899 | [2026-12-08](cn/index/base/1d/2026/12/20261208.parquet.json) |
| [国内期货](cn/future/base/1d/README.md) | 2005-01-04 至 2026-12-08 | 38 | 2,326,112 | [2026-12-08](cn/future/base/1d/2026/12/20261208.parquet.json) |

12 月 8 日的指数日包收录 3,504 条记录。12 月 7 日有记录的指数中，有 2,272 支缺少 12 月 8 日的记录。12 月 4 日的指数日包仍为 5,309 条记录。

股票分钟线的记录日期为 2000-01-04 至 2026-12-07，共 42 个 Parquet 包，约 39.68 亿条记录。2000 至 2025 年为年包，2026 年 1 至 11 月为月包，12 月已发布交易日为日包。2000 至 2004 年的包只包含 `000409.SZ`。[分钟线索引](cn/stock/base/1m/index.json) · [最新日包](cn/stock/base/1m/2026/12/20261207.parquet.json)

安装支持当前数据共享标准的 FQDB 后，可在看板点「更新磁力链接」，也可用命令行同步。新包和修订继续使用同一个官方地址。PyPI 0.1.2 可使用含原有 105 个包的固定快照。[0.1.2 目录快照](https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB/f0b7c800a6267cea82bd042110b769f376ad4180/catalog/index.json)

```bash
fqdb catalog refresh
fqdb download cn/stock/base --frequency 1d --year 2026
fqdb download cn/stock/base --frequency 1m --start-date 2026-12-07 --end-date 2026-12-07
fqdb download cn/etf/base --frequency 1d --year 2026
fqdb download cn/lof/base --frequency 1d --year 2026
fqdb download cn/index/base --frequency 1d --year 2026
fqdb download cn/future/base --frequency 1d --year 2026
```

同步官方目录时，程序优先读取 GitHub Raw。连接中断时改从同一仓库的 GitHub 官方归档读取完整目录，验证通过后更新同路径的本地 JSON。官方清单之外的本地说明和已手工隐藏的条目按照原状态保留。

同步后，下载使用本地包说明中的磁力链接。新安装默认启用 DHT 发现。如果当前目录曾关闭发现，可用 `fqdb settings --discovery on` 重新启用。也可以用 `fqdb peers add NODE_IP NODE_PORT` 指定已知节点。

独立镜像沿用根索引和相对目录结构。用 `fqdb catalog add MIRROR_URL` 配置并同步镜像，或用 `fqdb catalog import /path/to/catalog` 导入本地说明。已同步的磁力在目录服务离线时仍可使用。

发布自己的行情、财报或预估数据，可按指南创建包描述、导出目录并验证做种。[数据共享与发布指南](../docs/DATA_SHARING_STANDARD.md)

维护目录显示名时，编辑与根索引同级的 [labels.json](labels.json)。新增市场、资产或频率时，在相应路径放置数据集索引和包描述，再更新根索引。只需要改显示名时，更新这份对照表即可。

[easytier.json](easytier.json) 维护 EasyTier 的公共共享节点和可选的公开网络名。节点变更后，用户可在「设置 → EasyTier」刷新公共节点。入网凭据保存在各自设备的本地文件。

```bash
fqdb catalog check cn/stock/base/1d/2025/2025.parquet.json
```

[官方 Raw 目录](https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB/main/catalog/index.json)
