# Python支持与开发环境

目标为标准CPython **3.11及以上**，不设置固定上限。主开发、测试和本机服务使用独立的 `.venvs/FQDB` / CPython3.11；其他解释器只用于兼容验证。包、导入与命令统一为 `fqdb`。

```bash
python3.11 -m venv --prompt FQDB .venvs/FQDB
source .venvs/FQDB/bin/activate
# 先安装下面的原生 Java 工件
python -m pip install '.[dev,bt-test-peer]'
```

从源码打包需 JDK 17 和 Maven 3.6.3 或更高版本。从 [原生库构建](../.github/workflows/jlibtorrent-candidate.yml) 下载已验证的三个平台工件，解压并在同一个目录中保留四个 JAR，再运行 `bash scripts/install_jlibtorrent_artifacts.sh /path/to/native-jars` 和 `mvn -f backend/pom.xml verify`。也可用 `scripts/build_jlibtorrent_peer_classes.sh` 根据固定版本自行构建。Docker 源码构建默认编译固定版本的原生库，可通过 `--build-context native-jars=/path/to/native-jars` 复用这四个 JAR；ARM 开发机直接从源码编译需要启用 amd64 模拟。面向 Windows x86-64、Linux x86-64 和 Linux ARM64 的 wheel 包含 Spring Boot JAR、精简的 Java 17 运行环境和已经构建的网页。pip 按操作系统和架构选择 wheel，首次启动可离线运行。源码包用于开发者自行构建。Docker 镜像也包含运行环境。

修改工作台源码后，用 Node.js 18 或更高版本运行 `npm --prefix scripts/frontend ci` 和 `npm --prefix scripts/frontend run build`，一并提交 `frontend/index.html` 与 `frontend/assets/`。`npm --prefix scripts/frontend run check` 校验产物与源码一致。Python 安装和 Docker 构建直接使用提交的网页产物。

Python 包使用 PyArrow 和 Pandas 作为 SDK 数据接口。BT 由 Java 加载原生库。测试额外选项 `bt-test-peer` 提供独立的 Python libtorrent 对等节点，仅用于回环测试。

使用仓库外的独立目录运行合成数据测试。

```bash
FQDB_TEST_DATA_ROOT=/path/to/fqdb-tests python -m pytest -q
python -m ruff check python libtorrent tests examples scripts
```

安装 wheel 后，可以用 `python scripts/check_python_install.py -d /path/to/fqdb-install-check` 验证已安装的 SDK、CLI 和网页。测试目录须为空或尚未创建。

新增命令、服务动作、页面或资产时，请查阅[架构与扩展入口](ARCHITECTURE.md)。
