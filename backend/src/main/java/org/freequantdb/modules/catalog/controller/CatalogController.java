package org.freequantdb.modules.catalog.controller;

import org.freequantdb.interfaces.sdk.CoreRequest;
import org.freequantdb.modules.catalog.repository.CatalogRepository;
import org.freequantdb.modules.catalog.service.PackageCatalog;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import org.springframework.stereotype.Controller;

@Controller
public class CatalogController {
    public record Request(String operation, String generation, String dataDir, LocalDate today,
                          Map<String, Object> index, List<Map<String, Object>> packages, Map<Integer, Boolean> activity,
                          Integer firstYear, Integer lastYear, Integer year, Integer month, PackageCatalog.Filters filters) implements CoreRequest {}

    private final CatalogRepository repository;

    public CatalogController(CatalogRepository repository) {
        this.repository = repository;
    }

    public Object handle(Request request) {
        if (request.generation() == null || request.today() == null) {
            throw new IllegalArgumentException("缺少目录版本或日期。");
        }
        if (request.operation() != null && !List.of("timeline", "browse", "scope", "stats").contains(request.operation())) {
            throw new IllegalArgumentException("未知工作台查询。");
        }
        return repository.read(request);
    }
}
