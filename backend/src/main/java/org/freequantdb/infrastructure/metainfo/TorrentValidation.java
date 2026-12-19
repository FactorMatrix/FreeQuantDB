package org.freequantdb.infrastructure.metainfo;

import org.freequantdb.common.SdkOperation;

import com.frostwire.jlibtorrent.Entry;
import com.frostwire.jlibtorrent.AddTorrentParams;
import com.frostwire.jlibtorrent.FileStorage;
import com.frostwire.jlibtorrent.InfoHash;
import com.frostwire.jlibtorrent.Sha1Hash;
import com.frostwire.jlibtorrent.TorrentInfo;
import com.frostwire.jlibtorrent.swig.entry;
import com.frostwire.jlibtorrent.swig.libtorrent;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Check the original info dictionary against a trusted single-file manifest. */
@Service
public class TorrentValidation {
    public static String basename(String name) {
        if (name.isBlank() || name.equals(".") || name.equals("..") || name.indexOf('/') >= 0
                || name.indexOf('\\') >= 0 || name.indexOf(':') >= 0 || name.indexOf(0) >= 0)
            throw new IllegalArgumentException("Unsafe torrent filename: " + name);
        return name;
    }

    public static final int MAX_METADATA = 16 * 1024 * 1024;

    @SdkOperation("torrent.validate_info")
    public Object validateInfo(Map<String, Object> args) {
        return torrentValidation(Step.VALIDATE_INFO, args);
    }

    @SdkOperation("torrent.wrap_metadata")
    public Object torrentWrapMetadata(Map<String, Object> args) {
        return torrentValidation(Step.WRAP_METADATA, args);
    }

    @SdkOperation("torrent.make_magnet")
    public Object torrentMakeMagnet(Map<String, Object> args) {
        return torrentValidation(Step.MAKE_MAGNET, args);
    }

    @SdkOperation("torrent.parse_magnet")
    public Object parseMagnet(Map<String, Object> args) {
        return torrentValidation(Step.PARSE_MAGNET, args);
    }

    @SdkOperation("torrent.check_metadata")
    public Object torrentCheckMetadata(Map<String, Object> args) {
        return torrentValidation(Step.CHECK_METADATA, args);
    }

    private enum Step {
        VALIDATE_INFO, WRAP_METADATA, MAKE_MAGNET, PARSE_MAGNET,
        CHECK_METADATA
    }

    private Object torrentValidation(Step operation, Map<String, Object> args) {
        if (operation == Step.WRAP_METADATA) return wrapMetadata(args);
        if (operation == Step.MAKE_MAGNET) return makeMagnet(args);
        if (operation == Step.CHECK_METADATA) return checkMetadata(args);
        if (operation == Step.PARSE_MAGNET) {
            var result = MagnetParser.parse(args.get("uri"));
            return Map.of("normalized", result.normalized(), "identity", result.identity());
        }
        if (!(args.get("info") instanceof String encoded) || !(args.get("identity") instanceof String identity)
                || !(args.get("name") instanceof String expectedName)) {
            throw new IllegalArgumentException("Invalid torrent metadata arguments");
        }
        byte[] raw = Base64.getDecoder().decode(encoded);
        if (raw.length > MAX_METADATA) throw new IllegalArgumentException("Torrent metadata too large");
        byte[] prefix = "d4:info".getBytes(StandardCharsets.US_ASCII);
        byte[] metadata = new byte[prefix.length + raw.length + 1];
        System.arraycopy(prefix, 0, metadata, 0, prefix.length);
        System.arraycopy(raw, 0, metadata, prefix.length, raw.length);
        metadata[metadata.length - 1] = 'e';
        try (TorrentInfo info = new TorrentInfo(metadata)) {
            return Map.of("name", validate(info, Entry.bdecode(raw), identity, expectedName, args.get("size")));
        }
    }

    public static String validate(TorrentInfo info, Entry body, String identity, String expectedName, Object expectedSize) {
        if (body == null || body.swig().type() != entry.data_type.dictionary_t
                || get(body, "files") != null || get(body, "file tree") != null || get(body, "meta version") != null) {
            throw new IllegalArgumentException("Daily torrent must contain exactly one v1 file");
        }
        Entry nameValue = get(body, "name");
        String name;
        try {
            if (!isType(nameValue, entry.data_type.string_t)) throw new IllegalArgumentException();
            name = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(nameValue.bytes())).toString();
        } catch (Exception error) {
            throw new IllegalArgumentException("Invalid torrent filename encoding");
        }
        Entry attr = get(body, "attr");
        if (get(body, "symlink path") != null || (isType(attr, entry.data_type.string_t)
                && new String(attr.bytes(), StandardCharsets.ISO_8859_1).contains("l"))) {
            throw new IllegalArgumentException("Symlinks in torrents are forbidden");
        }
        Entry length = get(body, "length");
        if (!isType(length, entry.data_type.int_t) || length.integer() <= 0
                || (expectedSize != null && (!(expectedSize instanceof Number number) || number.longValue() != length.integer()))) {
            throw new IllegalArgumentException("Torrent metadata does not match trusted daily manifest");
        }
        long size = length.integer();
        Entry pieceLength = get(body, "piece length");
        if (!isType(pieceLength, entry.data_type.int_t) || pieceLength.integer() <= 0 || pieceLength.integer() > MAX_METADATA) {
            throw new IllegalArgumentException("Invalid or unsupported piece length");
        }
        Entry pieces = get(body, "pieces");
        long count = 1 + (size - 1) / pieceLength.integer();
        if (!isType(pieces, entry.data_type.string_t) || count > MAX_METADATA / 20 || count * 20 != pieces.bytes().length) {
            throw new IllegalArgumentException("Invalid daily piece-hash coverage");
        }
        var fs = info.files();
        if (!info.infoHashV1().toHex().equals(identity) || fs.numFiles() != 1 || !name.equals(expectedName)
                || !fs.filePath(0).equals(name) || fs.fileSize(0) != size) {
            throw new IllegalArgumentException("Torrent metadata does not match trusted daily manifest");
        }
        if (fs.fileFlags(0).and_(FileStorage.FLAG_SYMLINK).nonZero()) {
            throw new IllegalArgumentException("Symlinks in torrents are forbidden");
        }
        return name;
    }

    public static void checkCached(Path file, String identity, String expectedName, Object expectedSize) throws IOException {
        checkedMetadata(readMetadata(file), identity, expectedName, expectedSize, false);
    }

    public static byte[] readMetadata(Path file) throws IOException {
        byte[] metadata;
        try (var input = Files.newInputStream(file)) { metadata = input.readNBytes(MAX_METADATA + 1); }
        return metadata;
    }

    private static Map<String, Object> checkMetadata(Map<String, Object> args) {
        if (!(args.get("identity") instanceof String identity) || !(args.get("name") instanceof String name))
            throw new IllegalArgumentException("Invalid torrent metadata arguments");
        byte[] metadata;
        if (args.get("path") instanceof String path) {
            try {
                metadata = readMetadata(Path.of(path));
            } catch (IOException error) {
                throw new IllegalArgumentException("Could not read cached torrent metadata: " + error.getMessage(), error);
            }
        } else if (args.get("metadata") instanceof String encoded) {
            metadata = decodeMetadata(encoded);
        } else {
            throw new IllegalArgumentException("Missing torrent metadata");
        }
        return checkedMetadata(metadata, identity, name, args.get("size"), Boolean.TRUE.equals(args.get("trackers")));
    }

    public static byte[] decodeMetadata(String encoded) {
        if (encoded == null) throw new IllegalArgumentException("Missing torrent metadata");
        if (encoded.length() > (MAX_METADATA + 2) / 3 * 4)
            throw new IllegalArgumentException("Torrent metadata too large");
        return Base64.getDecoder().decode(encoded);
    }

    public static Map<String, Object> checkedMetadata(byte[] metadata, String identity, String expectedName,
                                                       Object expectedSize, boolean trackers) {
        if (metadata.length > MAX_METADATA) throw new IllegalArgumentException("Torrent metadata too large");
        basename(expectedName);
        try (var info = new TorrentInfo(metadata)) {
            Entry body = Entry.bdecode(metadata);
            validate(info, body == null ? null : get(body, "info"), identity, expectedName, expectedSize);
            if (!trackers) return Map.of("size", info.totalSize());
            return Map.of("size", info.totalSize(), "trackers", info.trackers().stream().map(t -> t.url()).toList());
        }
    }

    private Object makeMagnet(Map<String, Object> args) {
        if (!(args.get("identity") instanceof String identity) || !(args.get("name") instanceof String name)
                || !(args.get("trackers") instanceof List<?> values))
            throw new IllegalArgumentException("Invalid magnet metadata arguments");
        byte[] hash = HexFormat.of().parseHex(identity);
        if (hash.length != 20) throw new IllegalArgumentException("Invalid v1 torrent identity");
        var trackers = new LinkedHashSet<String>();
        for (Object value : values) {
            if (!(value instanceof String tracker)) throw new IllegalArgumentException("Invalid tracker");
            trackers.add(tracker);
        }
        var params = new AddTorrentParams();
        params.setInfoHashes(new InfoHash(new Sha1Hash(hash)));
        params.name(name);
        params.trackers(new ArrayList<>(trackers));
        return libtorrent.make_magnet_uri(params.swig());
    }

    private Object wrapMetadata(Map<String, Object> args) {
        if (!(args.get("info") instanceof String encoded) || !(args.get("trackers") instanceof List<?> values))
            throw new IllegalArgumentException("Invalid torrent metadata arguments");
        byte[] raw = Base64.getDecoder().decode(encoded);
        if (raw.length > MAX_METADATA) throw new IllegalArgumentException("Torrent metadata too large");
        byte[] prefix = "d4:info".getBytes(StandardCharsets.US_ASCII);
        byte[] metadata = new byte[prefix.length + raw.length + 1];
        System.arraycopy(prefix, 0, metadata, 0, prefix.length);
        System.arraycopy(raw, 0, metadata, prefix.length, raw.length);
        metadata[metadata.length - 1] = 'e';
        var trackers = new ArrayList<Map<?, ?>>();
        for (Object value : values) {
            if (!(value instanceof Map<?, ?> tracker) || !(tracker.get("url") instanceof String)
                    || !(tracker.get("tier") instanceof Number))
                throw new IllegalArgumentException("Invalid tracker metadata");
            trackers.add(tracker);
        }
        trackers.sort(Comparator.comparingInt(tracker -> ((Number) tracker.get("tier")).intValue()));
        try (TorrentInfo info = new TorrentInfo(metadata)) {
            String identity = info.infoHashV1().toHex();
            for (var tracker : trackers)
                info.addTracker((String) tracker.get("url"), ((Number) tracker.get("tier")).intValue());
            byte[] result = info.bencode();
            try (TorrentInfo restored = new TorrentInfo(result)) {
                if (!identity.equals(restored.infoHashV1().toHex()))
                    throw new IllegalArgumentException("Torrent metadata changed its original info-hash");
            }
            return Map.of("metadata", Base64.getEncoder().encodeToString(result));
        }
    }

    public static Entry get(Entry body, String key) { return body.get(key.getBytes(StandardCharsets.US_ASCII)); }
    private static boolean isType(Entry value, entry.data_type type) { return value != null && value.swig().type() == type; }
}
