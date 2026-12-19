package org.freequantdb.modules.catalog.controller;

import org.freequantdb.modules.catalog.model.CatalogRequest;
import org.freequantdb.modules.catalog.repository.CatalogRepository;
import java.util.List;
import org.springframework.stereotype.Controller;

@Controller
public class CatalogController {
    private final CatalogRepository repository;

    public CatalogController(CatalogRepository repository) {
        this.repository = repository;
    }

    public Object handle(CatalogRequest request) {
        if (request.generation() == null || request.today() == null) {
            throw new IllegalArgumentException("缺少目录版本或日期。");
        }
        if (request.operation() != null && !List.of("timeline", "browse", "scope", "stats").contains(request.operation())) {
            throw new IllegalArgumentException("未知工作台查询。");
        }
        return repository.read(request);
    }
}
