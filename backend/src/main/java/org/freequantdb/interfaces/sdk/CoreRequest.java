package org.freequantdb.interfaces.sdk;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import org.freequantdb.core.catalog.CatalogController;
import org.freequantdb.core.management.ManagementController;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "kind", defaultImpl = CatalogController.Request.class)
@JsonSubTypes(@JsonSubTypes.Type(value = ManagementController.Request.class, name = "management"))
public interface CoreRequest {}
