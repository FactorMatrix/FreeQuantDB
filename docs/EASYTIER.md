# EasyTier 组网下载（Linux，可选）

两台设备各运行一个前台实例。加入同一个 EasyTier 网络后，下载端通过 FreeQuantDB 的节点清单连接做种端。两端继续使用原目录、原磁力、libtorrent 元数据及分片校验。下载完成后保持进程在线，即可把下载端的节点文件交给下一位下载者接力。

## 准备

在两端安装带本功能的 fqdb、EasyTier 2.6.4 的 `easytier-core` 和 `easytier-cli`、iproute2、nftables、slirp4netns、util-linux、procps。Linux 内核需要支持网络命名空间、TUN、nftables 和连接跟踪。启动进程需要创建网络命名空间的权限。运行 BT 的普通账户需要能访问 Python 环境、独立工作目录和本地目录清单。组网入口需要接受出站 IPv4 TCP 或 UDP。公共入口的转发权限、可用性和两端的 NAT 会影响连接路径。

以普通用户执行一次：

```sh
umask 077
mkdir -p ~/fqdb-test
cd ~/fqdb-test
fqdb easytier init instance
```

在两端分别创建权限为 `0600` 的 `auth.toml`。里面只放 EasyTier 测试网的 `network_name` 和 `network_secret` 两个字符串。用本地安全渠道分发此文件。所有相对路径都从配置文件所在目录解析。

在「管理 → 设置 → EasyTier」下选择「开启组网」或「加入组网」。做种端使用「开启组网」，下载端使用「加入组网」并填写做种端提供的节点文件。两套配置分别保存在当前数据根目录下的 `.state/easytier-host.toml` 和 `.state/easytier-join.toml`。旧的 `.state/easytier.toml` 会显示在对应入口，保存后使用新配置文件。

凭据栏填写 `auth.toml` 的文件路径。保存后在网关主机执行该入口显示的命令。正在运行的实例会在下次启动时读取修改。

两端都可以点「添加公共备用入口」，在已有入口后追加不同运营者提供的地址。可以逐行删改，重复点击会跳过已有地址。做种端和下载端保存相同的一组备用入口后，EasyTier 可以同时尝试多个入口。对于限制出站端口的网络，列表也提供通过 TCP 443 连接的 WSS 入口。BT 做种端仍使用启动时分配的虚拟网 TCP 端口。社区节点的中继策略和可用性见[公共节点目录](https://ruixuan.online/uptime/easytierv2/)。

## 开启组网示例

```toml
# seed.toml
virtual_ip = "10.77.0.1/24"
bootstrap = [
  "tcp://225284.xyz:11010",
  "tcp://easytier.weiai.org.cn:11010",
  "tcp://et-cn-02.kivotos.online:11010",
  "tcp://et.sumnight.top:11010",
  "tcp://183.230.36.171:11010",
  "wss://eo.w0m.top",
  "wss://et.chinokou.cn",
]
credentials = "auth.toml"
instance_dir = "instance"
catalog = "synthetic-catalog"
```

有自用入口时，可将它添加到 `bootstrap` 列表。每个实例目录第一次使用时必须为空。将已有合成包的目录描述符放在 `synthetic-catalog`，将对应的已发布 Parquet 按目录相对路径放入 `instance/data-root/data/`。若原种子的元数据无法由文件重建，做种端也需要对应的原始 BT 元数据缓存。也可以直接用本模式下载过数据的实例接力。

```sh
sudo /absolute/path/to/venv/bin/fqdb easytier run --config "$PWD/seed.toml" --worker-user "$(id -un)"
```

管理员环境的 PATH 需要包含上述系统工具及 EasyTier。成功后标准输出给出 `namespace`、`node_file`、虚拟 IP 和内核分配的 TCP 端口。把 `node_file` 的当前内容复制到下载端的 `seed-node.json`。该文件只有 `ip` 和 `port` 两项，可以与入网凭据分开发放。重启做种端后重新复制，再用新文件启动下载端。

## 加入组网示例

```toml
# download.toml
virtual_ip = "10.77.0.2/24"
bootstrap = [
  "tcp://225284.xyz:11010",
  "tcp://easytier.weiai.org.cn:11010",
  "tcp://et-cn-02.kivotos.online:11010",
  "tcp://et.sumnight.top:11010",
  "tcp://183.230.36.171:11010",
  "wss://eo.w0m.top",
  "wss://et.chinokou.cn",
]
credentials = "auth.toml"
instance_dir = "instance"
peer_file = "seed-node.json"
catalog = "synthetic-catalog"
package = "cn/stock/base/1d/2097/2097.parquet.json"
```

`catalog` 是本地目录描述符快照，`package` 是其中一个包的相对路径。空目录下载端只接收描述符和节点文件，种子元数据与正文均从 BT 连接取得。重新使用有未完成任务的实例时，保留独立数据目录以供 fqdb 继续使用已校验的数据。

```sh
sudo /absolute/path/to/venv/bin/fqdb easytier run --config "$PWD/download.toml" --worker-user "$(id -un)"
# 另一个终端，用程序输出的 namespace 检查该实例的路由、规则
sudo ip netns exec "$namespace" easytier-cli -o json route
sudo ip netns exec "$namespace" nft list table inet fqdb_easytier
```

`route` 中选择对方虚拟 IP 那一行；比较目的节点和下一跳，并核对路径代价。按 Ctrl-C 停止前台实例。程序撤销测试放行并释放命名空间、节点公告和临时 EasyTier 配置，实例目录保留下载结果及续传状态。

## 网络范围

每个实例有独立的网络命名空间。底层 NAT 只供 EasyTier 发起公网连接并接收回包。入站规则默认丢弃，虚拟接口仅允许当前 BT/TCP 监听，以及对本机显式连接节点的 TCP 回包。更换规则使用 nftables 事务。EasyTier 管理 RPC 仅绑定命名空间内的回环地址。实例停用公网 BT 发现、UDP/uTP、自动端口映射、子网代理、出口和跨网中继。无需更改物理网卡入站规则或家用路由器。

若两端能在路由表里看到对方，但元数据和正文一直为零，先看下一跳。两端无法直连时，需要在本地配置中选用明确允许转发数据的共享入口。只提供节点发现的入口也可能显示两跳路由。
