package org.freequantdb.modules.catalog.model;

import org.freequantdb.modules.catalog.service.PackageCatalog;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

public record CatalogRequest(String operation, String generation, String dataDir, LocalDate today,
                          Map<String, Object> index, List<Map<String, Object>> packages, Map<Integer, Boolean> activity,
                          Integer firstYear, Integer lastYear, Integer year, Integer month, PackageCatalog.Filters filters) {}
