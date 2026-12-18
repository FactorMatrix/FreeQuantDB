package org.freequantdb.interfaces.sdk;

import org.freequantdb.modules.catalog.controller.CatalogController;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "kind", defaultImpl = CatalogController.Request.class)
@JsonSubTypes(@JsonSubTypes.Type(value = ManagementController.Request.class, name = "management"))
public interface CoreRequest {}
