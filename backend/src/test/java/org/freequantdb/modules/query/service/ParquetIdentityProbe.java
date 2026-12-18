package org.freequantdb.modules.query.service;

import org.freequantdb.infrastructure.parquet.ParquetAccess;

import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;

/** Compare a synthetic recipe with a Java rewrite of the same compressed row groups. */
public final class ParquetIdentityProbe {
    private static String sha(Path file) throws Exception {
        var digest = MessageDigest.getInstance("SHA-256");
        try (var input = Files.newInputStream(file)) {
            byte[] buffer = new byte[65536];
            int n;
            while ((n = input.read(buffer)) != -1) digest.update(buffer,0,n);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 0) throw new IllegalArgumentException("Supply synthetic recipe files");
        for (String arg : args) {
            Path source = Path.of(arg);
            Path folder = Files.createTempDirectory("fqdb-parquet-probe-");
            Path output = folder.resolve("rewritten.parquet");
            try {
                var input = new LocalInputFile(source);
                try (var reader = ParquetAccess.open(source); var stream = input.newStream()) {
                    var meta = reader.getFooter().getFileMetaData();
                    try (var writer = new ParquetFileWriter(new LocalOutputFile(output),meta.getSchema(),
                            ParquetFileWriter.Mode.CREATE,128L << 20,0)) {
                        writer.start();
                        writer.appendRowGroups(stream,reader.getRowGroups(),false);
                        writer.end(meta.getKeyValueMetaData());
                    }
                    try (var rewritten = ParquetAccess.open(output)) {
                        if (reader.getRecordCount()!=rewritten.getRecordCount())
                            throw new IllegalStateException("Record count changed");
                        System.out.printf("rows=%d original=%s rewritten=%s mismatchOffset=%d%n",
                                reader.getRecordCount(),sha(source),sha(output),Files.mismatch(source,output));
                    }
                }
            } finally {
                Files.deleteIfExists(output);
                Files.deleteIfExists(folder);
            }
        }
    }
}
