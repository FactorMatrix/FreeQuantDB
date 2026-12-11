# EasyTier 组网下载（可选）

公开组网沿用原目录和原磁力，继续使用 libtorrent 接收元数据并校验分片。

## Windows 和 Linux 工作台

```powershell
pip install -U fqdb
fqdb gateway
```

在工作台打开「管理 → 设置 → EasyTier」。通过组网共享给其他电脑的工作台也可以编辑，保存的配置作用于运行 FreeQuantDB 的主机。首次使用时，fqdb 可自动获取并校验 [EasyTier v2.7.1](https://github.com/EasyTier/EasyTier/releases/tag/v2.7.1) 的 x64 或 ARM64 运行文件。Windows 和 Linux 使用相同的操作。

- **加入节点**可加入 FreeQuantDB 公开组网，也可保存多份自建组网的连接配置。粘贴管理员给的入网信息，选择单独收到的认证 TOML 即可保存。选择配置并点击加入或切换。面板显示当前网络、虚拟 IP、种源的 BT 地址、路由跳数和 BT 连接。延迟取自 EasyTier 提供的一跳测量。
- **创建节点**可建立多个网络，选择「共享网络密码」或「独立入网凭据」。每个网络有自己的网名、虚拟地址和入网入口。工作台可生成本机认证文件，也可使用已有文件。
- **管理自建节点**可查看、编辑、启停做种。用「复制入网信息」分享连接参数，再单独交付认证 TOML。共享密码模式可下载共享认证。独立凭据模式可对在线组网签发有期限的凭据、查看列表并撤销。

工作台做种使用当前数据根目录中已校验的包。组网与本机管理使用无 TUN 模式。组网入口只放行实际绑定的 BT/TCP 端口，管理 RPC 与转发都绑定本机回环。独立入网凭据需要兼容 Secure Mode 并允许该网络转发的组网入口。

## Linux 实例准备

两台 Linux 设备各运行一个前台实例。在自定义组网中，下载端通过 FreeQuantDB 的节点清单连接做种端。下载完成后保持进程在线，即可把下载端的节点文件交给下一位下载者接力。

在两端安装带本功能的 fqdb、同版本的 `easytier-core` 和 `easytier-cli`，以及 iproute2、nftables、slirp4netns、util-linux、procps。自定义共享密码模式支持 EasyTier 2.6.4。公开自动加入及独立入网凭据使用 [EasyTier v2.7.1](https://github.com/EasyTier/EasyTier/releases/tag/v2.7.1) 验证。Linux 内核需要支持网络命名空间、TUN、nftables 和连接跟踪。启动进程需要创建网络命名空间的权限。运行 BT 的普通账户需要能访问 Python 环境、独立工作目录和本地目录清单。组网入口需要接受出站 IPv4 TCP 或 UDP。公共入口的转发权限、可用性和两端的 NAT 会影响连接路径。

以普通用户执行一次：

```sh
umask 077
mkdir -p ~/fqdb-test
cd ~/fqdb-test
fqdb easytier init instance
```

## Linux 独立实例配置

Linux 宿主机可通过「管理 → 设置 → EasyTier → 加入节点 → 独立实例设置」配置隔离实例。容器部署可由宿主按下文使用 Linux 命令行和本机配置文件管理。

- 独立加入配置保存在当前数据根目录的 `.state/easytier-join.toml`。公开模式自动发现做种端，自定义模式读取本机凭据文件和做种端提供的节点文件。
- 已保存的独立做种配置仍可在「管理自建节点」查看并复制启动命令。

| 认证方式 | 用户怎么加入 | 管理特点 |
| --- | --- | --- |
| 共享网络密码 | 使用相同的 `network_name` 和 `network_secret`。 | 配置简单。更换共享密码时，所有继续使用的成员都需要更新。 |
| 独立入网凭据 | 使用相同的 `network_name` 和管理员发放的 `credential`。 | 每人可持有单独的凭据，可设置有效期并单独撤销。 |

在 Linux 上手动准备凭据 TOML 时设为 `0600`。共享模式的两端和独立模式的管理员使用以下格式。`network_name` 是实际的 EasyTier 网名，工作台中的显示名称可自行命名。

```toml
network_name = "my-easytier-network"
network_secret = "replace-with-network-secret"
```

保存设置后，在网关主机执行对应的启动命令。运行中的实例会在下次启动时读取修改。配置里的相对路径从配置文件所在目录解析。

勾选「使用公共备用节点」，点击「刷新公共节点」，然后保存配置。工作台从默认发布目录读取公共节点清单，在当前数据根的 `catalog/easytier.json` 保存可编辑副本，两种角色共用。启动时读取本地清单，将公共节点追加到手填入口之后；修改清单会在下次启动时生效。刷新失败时沿用上次配置。发布方撤回全部节点后，再刷新会显示零个公共节点，手填入口仍可使用。独立 CLI 配置仍可读取配置文件同级的 `easytier-public.json`。[公共节点配置](../catalog/easytier.json)

用 `fqdb catalog import /path/to/easytier.json` 选用自己的公开组网配置。普通磁力目录同步会保留显式导入的配置，点击「刷新公共节点」会重新读取本地文件。

配置页会显示清单中的节点数量和公共网名。自定义组网使用本地凭据文件中的网名和凭据。WSS 入口可通过 TCP 443 连接。BT 做种端使用启动时分配的虚拟网 TCP 端口。社区节点的中继策略和可用性见[公共节点目录](https://ruixuan.online/uptime/easytierv2/)。

## 加入公开组网

在「加入组网 → 公开组网」指定实例目录，可选填本地目录快照及要下载的数据包。点击保存后，在本机终端执行页面给出的启动命令。首次保存会自动获取公开组网配置，之后可手动刷新。`catalog/easytier.json` 同时发布引导节点、公开网络名、共用入网口令和 IPv4 网段。人人都可以使用该公开口令加入。自定义网络的口令与个人凭据文件请单独保管。

使用 CLI 时，把 `easytier-public.json` 缓存和下面的 `public.toml` 放在同一目录。`catalog` 指向本地描述符快照，`package` 是要下载的描述符。做种实例可省略 `package`。

```toml
public_network = true
instance_dir = "instance"
catalog = "synthetic-catalog"
package = "cn/stock/base/1d/2097/2097.parquet.json"
```

```sh
sudo /absolute/path/to/venv/bin/fqdb easytier run --config "$PWD/public.toml" --worker-user "$(id -un)"
```

实例通过 EasyTier 自动取得虚拟地址，在虚拟地址上绑定 BT 端口，再通过 EasyTier 路由发布实际端口。同网里的 fqdb 实例自动发现这些 BT 节点，按原始磁力校验和下载。已发布的 Parquet 可提前放入实例的数据目录做种。下载完成后，保持此实例在线即可接力做种。中继或直连是否可用取决于实际网络和在线节点。

公开模式沿用独立网络命名空间。发现沿用 EasyTier 已有路由，虚拟网入口只放行当前 BT/TCP 端口，防火墙拒绝访问工作台、SSH、宿主机局域网和 EasyTier 管理口。

## 现有生产做种服务接入公开组网

已有独立运行的 fqdb 种源时，可以在 Linux 上通过 `scripts/easytier_host_peer.py` 和 `scripts/easytier_seed_bridge.py` 接入。宿主桥读取本机 fqdb 已验证的监听端口，在私有 Unix socket 上提供 BT 流。EasyTier 实例运行在单独的容器网络内，通过该 socket 复用已有的 BT 种源与数据目录。

容器只挂载转发脚本、Unix socket 和 EasyTier 运行文件。禁止发布宿主端口，并将容器的入网 ACL 设为拒绝转发、拒绝入站和仅允许实际分配的 BT/TCP 端口。实例通过公开组网路由发布该端口，下载者从 [GitHub 公开配置](../catalog/easytier.json) 直接加入并自动发现种源。

公开入口和自建网络都使用同一套 fqdb。Linux 上可以在「管理 → 设置 → EasyTier → 创建节点」用共享密码或独立凭据建立多个网络。公开组网配置中的入口和网络参数可以由发布者维护。自建共享密码网络可以在自己的 Linux 容器部署中给做种桥指定 `--public-config /path/to/network.json`，该文件使用公开清单相同的结构，私人凭据由管理员本机保管。

### 在 Docker 工作台启停做种

部署方可以在宿主运行 `scripts/easytier_seed_control.py`，用 Unix stream socket 向工作台提供状态和启停。通过 `--service` 和 `--container` 选择自己运行的 Linux systemd 单元和 EasyTier 做种容器。操作范围由宿主部署配置决定。Docker 工作台只需增加下面三项。

1. 创建一个只允许工作台 UID 连接的 Unix socket，并使用 systemd `Accept=yes` 和请求服务的 `StandardInput=socket`。
2. 将 socket 所在目录只读挂到工作台容器，设置 `FQDB_EASYTIER_ADMIN_SOCKET` 为容器中的 socket 绝对路径。工作台会校验现有登录和请求来源。走宿主的 Docker 回环端口映射时，将 `FQDB_EASYTIER_ADMIN_PEER` 设为该容器网络的实际宿主网关地址。
3. 宿主的逐请求服务运行下列命令，路径、UID、单元和容器名按自己的部署修改。控制 socket 和工作台管理端口仅用于本机访问。

```ini
[Service]
StandardInput=socket
ExecStart=/usr/bin/python3 -I -B /opt/fqdb/easytier_seed_control.py --client-uid 10001 --profile /opt/fqdb/network.json --service my-fqdb-seed.service --container my-fqdb-seed-1
```

只有收到工作台有效请求时，控制脚本才会启停指定的做种单元。其他安装的普通用户仍可使用本机工作台自建网络，也可以使用维护者发布的公开入口直接入网。

## 组建组网示例

```toml
# seed.toml
auth_mode = "shared_password"
virtual_ip = "10.77.0.1/24"
bootstrap = ["tcp://bootstrap.example:11010"]
credentials = "auth.toml"
instance_dir = "instance"
catalog = "synthetic-catalog"
```

把示例中的入口换成可用地址。若独立 CLI 配置使用公共节点，可设置 `public_bootstrap = true`，并在配置文件同一目录放置 `easytier-public.json`。每个实例目录第一次使用时必须为空。将已有合成包的目录描述符放在 `synthetic-catalog`，将对应的已发布 Parquet 按目录相对路径放入 `instance/data-root/data/`。若原种子的元数据无法由文件重建，做种端也需要对应的原始 BT 元数据缓存。也可以直接用本模式下载过数据的实例接力。

```sh
sudo /absolute/path/to/venv/bin/fqdb easytier run --config "$PWD/seed.toml" --worker-user "$(id -un)"
```

管理员环境的 PATH 需要包含上述系统工具及 EasyTier。成功后标准输出给出 `namespace`、`node_file`、虚拟 IP 和内核分配的 TCP 端口。把 `node_file` 的当前内容复制到下载端的 `seed-node.json`。该文件只有 `ip` 和 `port` 两项，可以与入网凭据分开发放。重启做种端后重新复制，再用新文件启动下载端。

## 加入组网示例

```toml
# download.toml
auth_mode = "shared_password"
virtual_ip = "10.77.0.2/24"
bootstrap = ["tcp://bootstrap.example:11010"]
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

## 发放和撤销独立入网凭据

组建端和加入端都选择「独立入网凭据」。用 CLI 配置时，两端都设置 `auth_mode = "credential"`。组建端仍使用自己的 `network_name` 和 `network_secret`。启动该网络后，把输出的 `namespace` 值设为下例中的变量，再在网关主机另开一个终端操作。

```sh
namespace='换成该组网输出的 namespace'
umask 077
sudo ip netns exec "$namespace" easytier-cli -o json credential generate --ttl 86400 --reusable false > issued-credential.json
sudo ip netns exec "$namespace" easytier-cli credential list
credential_id='换成待撤销的 credential_id'
sudo ip netns exec "$namespace" easytier-cli credential revoke "$credential_id"
```

上例发放有效期为 24 小时的凭据。发放结果保存在本机私有文件，其中的 `credential_secret` 仅交给对应成员，成员将它填入本机权限为 `0600` 的凭据文件。经过中继时，所用中继须支持 Secure Mode 并允许转发该网络。

```toml
network_name = "my-easytier-network"
credential = "replace-with-issued-credential-secret"
```

加入时还需做种端当前的节点文件。凭据文件和节点文件分别交付。凭据以本机私有文件维护，组建端会持久保存已发放凭据的记录。[EasyTier 安全模式](https://easytier.cn/en/guide/network/secure-mode.html)

## 网络范围

每个实例有独立的网络命名空间。底层 NAT 只供 EasyTier 发起公网连接并接收回包。入站规则默认丢弃，虚拟接口仅允许当前 BT/TCP 监听，以及对本机显式连接节点的 TCP 回包。更换规则使用 nftables 事务。EasyTier 管理 RPC 仅绑定命名空间内的回环地址。实例停用公网 BT 发现、UDP/uTP、自动端口映射、子网代理、出口和跨网中继。无需更改物理网卡入站规则或家用路由器。

若两端能在路由表里看到对方，但元数据和正文一直为零，先看下一跳。两端无法直连时，需要在本地配置中选用明确允许转发数据的共享入口。只提供节点发现的入口也可能显示两跳路由。
