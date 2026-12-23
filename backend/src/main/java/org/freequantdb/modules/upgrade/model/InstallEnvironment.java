package org.freequantdb.modules.upgrade.model;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;

/** Detects how the current FreeQuantDB instance was installed and what native upgrade mechanism applies. */
public record InstallEnvironment(
        String mode,
        boolean canSelfUpgrade,
        boolean helperConnected,
        String pythonExecutable,
        String helperSocket,
        String upgradeCommand,
        String detail) {

    public static final String DEFAULT_HELPER_SOCKET = "/run/fqdb-upgrade/upgrade.sock";
    public static final String INSTALL_SCRIPT_COMMAND =
            "curl -fsSL https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB/main/install.sh | bash";

    public static InstallEnvironment detect(Map<String, String> env, Path jarPath, boolean container) {
        if (container) {
            String configured = blankToNull(env.get("FQDB_UPGRADE_SOCKET"));
            Path socket = Path.of(configured != null ? configured : DEFAULT_HELPER_SOCKET);
            if (Files.exists(socket)) {
                return new InstallEnvironment(
                        "docker", true, true, null, socket.toString(), INSTALL_SCRIPT_COMMAND,
                        "Docker 容器已接入宿主机升级助手");
            }
            return new InstallEnvironment(
                    "docker", false, false, null, configured, INSTALL_SCRIPT_COMMAND,
                    "Docker 容器未接入宿主机升级助手，请在宿主机运行升级命令");
        }

        String explicit = blankToNull(env.get("FQDB_INSTALL_MODE"));
        String python = blankToNull(env.get("FQDB_PYTHON"));
        if (explicit != null) {
            String normalized = explicit.toLowerCase(Locale.ROOT);
            if ("pip".equals(normalized) && python != null) {
                return new InstallEnvironment(
                        "pip", true, false, python, null, quoteForHint(python) + " -m pip install -U fqdb",
                        "Python (pip) 安装，可通过独立进程一键升级");
            }
            if ("source".equals(normalized)) {
                return new InstallEnvironment(
                        "source", false, false, python, null,
                        "git pull && mvn -f backend/pom.xml -DskipTests package",
                        "源码运行环境，请使用 Git 更新并重新构建");
            }
        }

        if (jarPath != null) {
            Path normalized = jarPath.toAbsolutePath().normalize();
            String pathText = normalized.toString().toLowerCase(Locale.ROOT).replace('\\', '/');
            boolean inSitePackages = pathText.contains("/site-packages/") || pathText.contains("/dist-packages/");
            if (python != null && inSitePackages && !hasGitAncestor(normalized)) {
                return new InstallEnvironment(
                        "pip", true, false, python, null, quoteForHint(python) + " -m pip install -U fqdb",
                        "Python (pip) 安装，可通过独立进程一键升级");
            }
            if (hasGitAncestor(normalized)) {
                return new InstallEnvironment(
                        "source", false, false, python, null,
                        "git pull && mvn -f backend/pom.xml -DskipTests package",
                        "源码运行环境，请使用 Git 更新并重新构建");
            }
        }

        return new InstallEnvironment(
                "jar", false, false, python, null,
                "请前往 GitHub Releases 下载新版 JAR 并替换后重启",
                "独立 JAR 运行环境");
    }

    private static boolean hasGitAncestor(Path path) {
        Path cursor = Files.isDirectory(path) ? path : path.getParent();
        for (int i = 0; i < 8 && cursor != null; i++, cursor = cursor.getParent()) {
            if (Files.exists(cursor.resolve(".git"))) return true;
        }
        return false;
    }

    private static String blankToNull(String value) {
        if (value == null) return null;
        String stripped = value.strip();
        return stripped.isEmpty() ? null : stripped;
    }

    private static String quoteForHint(String executable) {
        return executable.contains(" ") ? "\"" + executable + "\"" : executable;
    }
}
