package org.freequantdb.modules.validation.service;

import org.freequantdb.modules.catalog.service.LocalCatalogFiles;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class CatalogPackageHashTest {
    @TempDir Path root;

    @Test void detectsReplacementOfPayloadOrDeclarationDuringDigest() throws Exception {
        String descriptor = "cn/stock/base/1d/2026.parquet.json";
        String file = "data/sample.parquet";
        Path payload = root.resolve(file);
        Files.createDirectories(payload.getParent());
        Files.writeString(payload, "synthetic");
        Map<String, Object> row = Map.of("file", file, "sha256", "a".repeat(64));
        for (boolean replaceFile : new boolean[]{true, false}) {
            var catalog = mock(LocalCatalogFiles.class);
            when(catalog.visiblePackage(root, descriptor)).thenReturn(row).thenAnswer(call -> {
                if (!replaceFile) return Map.of("file", file, "sha256", "b".repeat(64));
                var replacement = Files.createTempFile(payload.getParent(), "revision", ".parquet");
                Files.copy(payload, replacement, StandardCopyOption.REPLACE_EXISTING);
                Files.move(replacement, payload, StandardCopyOption.REPLACE_EXISTING);
                return row;
            });
            var hashes = new CatalogPackageHash(catalog, null, null, null, new FileIntegrityValidator());
            var failure = assertThrows(IllegalArgumentException.class, () -> hashes.verify(root, descriptor));
            assertTrue(failure.getMessage().contains("重新校验"));
        }
    }
}
