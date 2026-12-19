package org.freequantdb.modules.workbench.service;

import org.junit.jupiter.api.Test;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.assertEquals;

class CatalogMirrorSourceTest {
    @Test void resolvesOnlySafeRawGithubCatalogs() {
        assertEquals(Map.of("archive", "https://codeload.github.com/FactorMatrix/FreeQuantDB/zip/main",
                "prefix", "FreeQuantDB-main/catalog/"), CatalogMirrorSync.githubArchive(
                "https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB/main/catalog"));
        for (String source : new String[] {
                "http://raw.githubusercontent.com/o/r/main/catalog",
                "https://raw.githubusercontent.com.evil.example/o/r/main/catalog",
                "https://raw.githubusercontent.com/o/r/main/../catalog",
                "https://raw.githubusercontent.com/o/r/main/%2e%2e/catalog",
                "https://raw.githubusercontent.com/o/../main/catalog",
                "/local/catalog"}) {
            assertEquals(Map.of(), CatalogMirrorSync.githubArchive(source), source);
        }
    }
}
