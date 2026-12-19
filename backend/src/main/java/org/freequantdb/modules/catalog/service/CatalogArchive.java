package org.freequantdb.modules.catalog.service;

import org.apache.commons.compress.archivers.zip.ZipArchiveEntry;
import org.apache.commons.compress.archivers.zip.ZipFile;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;
import java.util.zip.CRC32;

/** One temporary GitHub ZIP and an exact-name index of catalog members. Never extracts archive paths. */
public final class CatalogArchive implements AutoCloseable {
    private static final long MAX_ARCHIVE_BYTES = 64L * 1024 * 1024;
    private static final long MAX_CATALOG_BYTES = 128L * 1024 * 1024;
    private final Path file;
    private final ZipFile zip;
    private final String prefix;
    private final Map<String, ZipArchiveEntry> members = new HashMap<>();
    private long total;

    private CatalogArchive(Path file, ZipFile zip, String prefix) {
        this.file = file;
        this.zip = zip;
        this.prefix = prefix;
        var entries = zip.getEntries();
        while (entries.hasMoreElements()) {
            var member = entries.nextElement();
            String name = member.getName();
            if (name.startsWith(prefix) && (name.endsWith(".json") || name.equals(prefix + "README.md")))
                members.put(name, members.containsKey(name) ? null : member);
        }
    }

    public static CatalogArchive open(URI uri, String prefix) throws IOException {
        if (prefix.isEmpty() || prefix.startsWith("/") || !prefix.endsWith("/"))
            throw new IllegalArgumentException("Invalid GitHub archive prefix");
        Path file = Files.createTempFile("fqdb-catalog-", ".zip");
        try {
            try (var response = response(uri)) {
                if (!response.successful()) throw new IOException("GitHub archive HTTP " + response.code());
                try (var input = stream(response); var output = FileChannel.open(file, StandardOpenOption.WRITE)) {
                    byte[] bytes = new byte[64 * 1024];
                    long total = 0;
                    for (int n; (n = read(input, bytes)) != -1;) {
                        if ((total += n) > MAX_ARCHIVE_BYTES) throw new IOException("GitHub archive exceeds size limit");
                        var buffer = ByteBuffer.wrap(bytes, 0, n);
                        while (buffer.hasRemaining()) output.write(buffer);
                    }
                    try { response.consumed(total); }
                    catch (IOException error) { throw new NetworkFailure(error); }
                }
            }
            var zip = ZipFile.builder().setPath(file).setUseUnicodeExtraFields(false).get();
            try {
                return new CatalogArchive(file, zip, prefix);
            } catch (RuntimeException error) {
                try { zip.close(); }
                catch (IOException cleanup) { error.addSuppressed(cleanup); }
                throw error;
            }
        } catch (IOException | RuntimeException error) {
            try { Files.deleteIfExists(file); }
            catch (IOException cleanup) { error.addSuppressed(cleanup); }
            throw error;
        }
    }

    public static final class NetworkFailure extends IOException {
        NetworkFailure(IOException cause) { super(cause.getMessage(), cause); }
    }

    private static MirrorHttp response(URI uri) throws IOException {
        try { return MirrorHttp.get(uri, Map.of()); }
        catch (IOException error) { throw new NetworkFailure(error); }
    }

    private static InputStream stream(MirrorHttp response) throws IOException {
        try { return response.stream(); }
        catch (IOException error) { throw new NetworkFailure(error); }
    }

    private static int read(InputStream input, byte[] bytes) throws IOException {
        try { return input.read(bytes); }
        catch (IOException error) { throw new NetworkFailure(error); }
    }

    public synchronized byte[] read(String relative, boolean optional) throws IOException {
        String name = prefix + relative;
        if (optional && !members.containsKey(name)) return null;
        var member = members.get(name);
        if (member == null) throw new IOException("Missing or duplicate GitHub archive member: " + relative);
        if ((member.getExternalAttributes() >>> 16 & 0xf000) == 0xa000
                || (member.getMethod() != 0 && member.getMethod() != 8) || !zip.canReadEntryData(member))
            throw new IOException("Invalid GitHub archive member: " + relative);
        long size = member.getSize();
        if (size < 0 || size > MirrorCatalog.MAX_CATALOG || total + size > MAX_CATALOG_BYTES)
            throw new IOException("GitHub archive catalog objects exceed size limit");
        byte[] payload;
        try (var stream = zip.getInputStream(member)) {
            payload = stream.readNBytes((int) size + 1);
        }
        if (payload.length != size) throw new IOException("Incomplete GitHub archive member: " + relative);
        var crc = new CRC32();
        crc.update(payload);
        if (crc.getValue() != member.getCrc()) throw new IOException("Invalid GitHub archive member checksum: " + relative);
        total += size;
        return payload;
    }

    @Override public synchronized void close() throws IOException {
        try { zip.close(); }
        finally { Files.deleteIfExists(file); }
    }
}
