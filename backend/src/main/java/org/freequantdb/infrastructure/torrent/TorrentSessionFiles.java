package org.freequantdb.infrastructure.torrent;

import com.frostwire.jlibtorrent.Entry;
import com.frostwire.jlibtorrent.TorrentInfo;
import com.frostwire.jlibtorrent.swig.bdecode_node;
import com.frostwire.jlibtorrent.swig.byte_vector;
import com.frostwire.jlibtorrent.swig.error_code;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

final class TorrentSessionFiles {
    private TorrentSessionFiles() {}

    static String basename(String name) {
        if (name.isBlank() || name.equals(".") || name.equals("..") || name.indexOf('/') >= 0
                || name.indexOf('\\') >= 0 || name.indexOf(':') >= 0 || name.indexOf(0) >= 0)
            throw new IllegalArgumentException("Unsafe torrent filename: " + name);
        return name;
    }

    static Path inside(Path root, Path configuredRoot, Path child) throws IOException {
        Path expected = child.toAbsolutePath().normalize();
        // Windows can supply a short path for a configured root. Resolve its
        // relative suffix under the same canonical directory used by libtorrent.
        if (expected.startsWith(configuredRoot)) expected = root.resolve(configuredRoot.relativize(expected));
        if (!expected.startsWith(root)) throw new IllegalArgumentException("Torrent path escapes data root");
        for (Path parent = expected; parent != null && parent.startsWith(root); parent = parent.getParent()) {
            if (Files.isSymbolicLink(parent) || (Files.exists(parent) && !parent.toRealPath().startsWith(root)))
                throw new IllegalArgumentException("Torrent path escapes data root");
            if (Files.exists(parent)) break;
        }
        return expected;
    }

    static TorrentInfo read(Path path) throws IOException {
        return read(path, null, null, null);
    }

    static TorrentInfo read(Path path, String identity, String name, Long size) throws IOException {
        try (var input = Files.newInputStream(path)) {
            var bytes = input.readNBytes(TorrentValidation.MAX_METADATA + 1);
            if (bytes.length > TorrentValidation.MAX_METADATA)
                throw new IllegalArgumentException("Torrent metadata too large");
            var info = new TorrentInfo(bytes);
            try {
                if (name != null) {
                    var metadata = Entry.bdecode(bytes);
                    TorrentValidation.validate(info, metadata == null ? null : TorrentValidation.get(metadata, "info"),
                            identity, basename(name), size);
                }
                return info;
            } catch (RuntimeException error) {
                info.close();
                throw error;
            }
        }
    }

    static int validate(TorrentInfo info, byte[] serialized, String identity, String name, Object size) {
        Entry top = Entry.bdecode(serialized);
        if (top == null) throw new IllegalArgumentException("Missing torrent metadata");
        Entry body = TorrentValidation.get(top, "info");
        TorrentValidation.validate(info, body, identity, basename(name), size);
        // Count the original bencoded info bytes without re-encoding their dictionary.
        var bytes = new byte_vector(serialized);
        var root = new bdecode_node();
        var error = new error_code();
        try {
            if (bdecode_node.bdecode(bytes, root, error) != 0 || error.failed())
                throw new IllegalArgumentException("Invalid torrent metadata");
            for (int index = 0; index < root.dict_size(); index++) {
                var entry = root.dict_at_node(index);
                if (entry.getFirst().string_value_s().equals("info")) {
                    long end = index + 1 < root.dict_size()
                            ? root.dict_at_node(index + 1).getFirst().data_offset() : serialized.length - 1;
                    return Math.toIntExact(end - entry.getSecond().data_offset());
                }
            }
        } finally {
            error.delete();
            root.delete();
            bytes.delete();
        }
        throw new IllegalArgumentException("Missing torrent info dictionary");
    }

    static void write(Path destination, byte[] value, boolean immutable) throws IOException {
        Files.createDirectories(destination.getParent());
        var temporary = Files.createTempFile(destination.getParent(), ".fqdb-torrent-", "");
        try {
            Files.write(temporary, value);
            try (var channel = FileChannel.open(temporary, StandardOpenOption.WRITE)) {
                channel.force(true);
            }
            if (immutable) Files.createLink(destination, temporary);
            else Files.move(temporary, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }
}
