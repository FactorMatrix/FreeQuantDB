package org.freequantdb.modules.catalog.model;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import java.util.*;

class InventoryRevisionsTest {
    private final InventoryRevisions revisions = new InventoryRevisions();

    @Test
    void aLocallyAllocatedMagnetSlotRetainsPriorityWhenEnriched() {
        var incoming =
                Map.of(
                        "id",
                        "hash",
                        "key",
                        List.of("market", "1m", "day"),
                        "file",
                        "price.parquet",
                        "version",
                        3,
                        "sparse",
                        false,
                        "magnet",
                        "incoming");
        var prior =
                Map.of(
                        "id",
                        "hash",
                        "key",
                        List.of("market", "1m", "day"),
                        "file",
                        "price.parquet",
                        "version",
                        7,
                        "sparse",
                        true,
                        "magnet",
                        "original");
        var result =
                (Map<?, ?>)
                        revisions.handle(
                                "inventory.resolve", Map.of("incoming", incoming, "prior", prior));
        assertEquals(-7L, result.get("slot"));
        assertEquals(
                Map.of("magnet", "original", "version", 7, "published_version", 3L),
                result.get("changes"));
        assertEquals(1, revisions.handle("inventory.compare", Map.of("left", -7, "right", 7)));
    }

    @Test
    void aDifferentHashCannotClaimTheSamePublishedEdition() {
        var incoming = Map.of("id", "new", "version", 3, "sparse", false);
        var existing =
                Map.of(
                        "id",
                        "old",
                        "version",
                        7,
                        "slot",
                        -7,
                        "published_version",
                        3,
                        "sparse",
                        false);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        revisions.handle(
                                "inventory.resolve",
                                Map.of("incoming", incoming, "partition", List.of(existing))));
    }

    @Test
    void latestEditionIsSelectedOnlyWithinRequestedDatesAndPartition() {
        var olderEdition =
                Map.of(
                        "dataset",
                        "market",
                        "frequency",
                        "1m",
                        "day",
                        "2005",
                        "slot",
                        2,
                        "start",
                        "2005-01-01",
                        "end",
                        "2005-12-31");
        var newerEdition = new HashMap<String, Object>(olderEdition);
        newerEdition.put("slot", -2);
        newerEdition.put("start", "2005-01-02");
        var otherScope = new HashMap<String, Object>(olderEdition);
        otherScope.put("frequency", "1d");
        var all = List.of(olderEdition, newerEdition, otherScope);
        assertEquals(
                List.of(2, 1),
                revisions.handle("inventory.select", Map.of("entries", all, "latest", true)));
        assertEquals(
                List.of(2, 0),
                revisions.handle(
                        "inventory.select",
                        Map.of("entries", all, "latest", true, "last", "2005-01-01")));
    }
}
