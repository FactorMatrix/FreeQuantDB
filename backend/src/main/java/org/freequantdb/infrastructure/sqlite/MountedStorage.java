package org.freequantdb.infrastructure.sqlite;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** Stable Linux mount identity persisted by FQDB. Device numbers only select the current mountinfo row. */
public final class MountedStorage {
    public record MountInfo(String location, String root, String filesystem, boolean network, boolean smb) {
        public Map<String, Object> toMap() {
            return Map.of(
                    "location", location == null ? "" : location,
                    "root", root == null ? "" : root,
                    "filesystem", filesystem == null ? "" : filesystem,
                    "network", network,
                    "smb", smb);
        }
    }

    private static final boolean LINUX = System.getProperty("os.name").equalsIgnoreCase("Linux");
    private static final Pattern ESCAPE = Pattern.compile("\\\\([0-7]{3})");
    private static final Path FSTAB = Path.of("/etc/fstab");
    private static final Path MOUNTS = Path.of("/proc/self/mountinfo");

    private static String decoded(String value) {
        return ESCAPE.matcher(value).replaceAll(match -> java.util.regex.Matcher.quoteReplacement(
                Character.toString(Integer.parseInt(match.group(1), 8))));
    }

    public static void checkConfigured(Path root) throws IOException {
        if (!LINUX) return;
        List<String> configured;
        try { configured = Files.readAllLines(FSTAB); } catch (NoSuchFileException absent) { return; }
        Path expected = configured(root, configured);
        if (expected != null && expected.getParent() != null)
            checkActive(expected, Files.readAllLines(MOUNTS));
    }

    static Path configured(Path root, List<String> lines) {
        Path expected = null;
        for (String line : lines) {
            String[] fields = line.split("#", 2)[0].strip().split("\\s+");
            if (fields.length < 4 || !fields[1].startsWith("/")) continue;
            Path mount = Path.of(decoded(fields[1]));
            if (root.startsWith(mount) && (expected == null || mount.getNameCount() > expected.getNameCount()))
                expected = mount;
        }
        return expected;
    }

    static void checkActive(Path expected, List<String> lines) throws IOException {
        for (String line : lines) {
            String[] fields = line.split(" ", 6);
            if (fields.length >= 6 && expected.equals(Path.of(decoded(fields[4])))) return;
        }
        throw new IOException("the configured mount " + expected + " is not mounted");
    }

    public static Map<String, String> identity(Path root, long device) throws IOException {
        if (!LINUX) return null;
        long major = ((device >> 8) & 0xfff) | ((device >> 32) & 0xfffff000L);
        long minor = (device & 255) | ((device >> 12) & 0xffffff00L);
        String id = major + ":" + minor;
        Path best = null;
        Map<String, String> selected = null;
        for (String line : Files.readAllLines(MOUNTS)) {
            String[] columns = line.split(" - ", 2);
            if (columns.length != 2) continue;
            String[] fields = columns[0].split(" ", 6);
            if (fields.length < 6 || !id.equals(fields[2])) continue;
            Path mount = Path.of(decoded(fields[4]));
            if (root.startsWith(mount) && (best == null || mount.getNameCount() > best.getNameCount())) {
                best = mount;
                selected = Map.of("location", mount.toString(), "root", decoded(fields[3]), "filesystem", columns[1].split(" ", 2)[0]);
            }
        }
        if (selected == null) throw new IOException("Cannot identify mounted storage for " + root);
        return selected;
    }

    /** Inspect the active filesystem backing {@code root} to detect SMB/CIFS or other network mounts. */
    public static MountInfo inspect(Path root) {
        if (!LINUX || root == null) {
            return new MountInfo("", "", "", false, false);
        }
        try {
            Path normalized = root.toAbsolutePath().normalize();
            Path best = null;
            MountInfo selected = null;
            for (String line : Files.readAllLines(MOUNTS)) {
                String[] columns = line.split(" - ", 2);
                if (columns.length != 2) continue;
                String[] fields = columns[0].split(" ", 6);
                if (fields.length < 6) continue;
                Path mount = Path.of(decoded(fields[4]));
                if (normalized.startsWith(mount) && (best == null || mount.getNameCount() > best.getNameCount())) {
                    best = mount;
                    String fs = columns[1].split(" ", 2)[0].toLowerCase(java.util.Locale.ROOT);
                    boolean smb = fs.equals("cifs") || fs.equals("smb3") || fs.equals("smbfs");
                    boolean network = smb || fs.startsWith("nfs") || fs.equals("fuse.sshfs");
                    selected = new MountInfo(mount.toString(), decoded(fields[3]), fs, network, smb);
                }
            }
            return selected != null ? selected : new MountInfo("", "", "", false, false);
        } catch (IOException | RuntimeException ignored) {
            return new MountInfo("", "", "", false, false);
        }
    }
}
