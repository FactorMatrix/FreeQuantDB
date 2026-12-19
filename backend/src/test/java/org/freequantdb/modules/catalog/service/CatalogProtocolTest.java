package org.freequantdb.modules.catalog.service;

import org.freequantdb.modules.catalog.controller.CatalogController;
import org.freequantdb.modules.catalog.model.CatalogRequest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class CatalogProtocolTest {
    @Autowired private ObjectMapper mapper;
    @Autowired private CatalogController controller;

    private Object query(String json) throws Exception {
        return controller.handle(mapper.readValue(json, CatalogRequest.class));
    }

    @Test
    void reusesPreparedCatalogOnlyForItsGenerationAndCalendarDate() throws Exception {
        var request = """
                {"operation":"timeline","generation":"synthetic-A","today":"2026-02-01"}
                """.strip();
        var missing = Map.of("needs_snapshot", true);
        assertEquals(missing, query(request));
        var object = mapper.readValue(request, ObjectNode.class);
        object.putObject("index").put("scope", "xx/synthetic/base/1d");
        object.putArray("packages");
        var first = query(mapper.writeValueAsString(object));
        assertNotEquals(missing, first);
        assertEquals(first, query(request));
        assertEquals(missing, query(request.replace("synthetic-A", "synthetic-B")));
        assertEquals(missing, query(request.replace("2026-02-01", "2026-02-02")));
    }
}
