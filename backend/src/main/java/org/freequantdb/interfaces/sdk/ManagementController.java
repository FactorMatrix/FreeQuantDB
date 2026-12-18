package org.freequantdb.core.management;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.freequantdb.interfaces.sdk.CoreRequest;
import org.springframework.stereotype.Controller;

@Controller
public class ManagementController {
    public record Request(String operation, Map<String, Object> args) implements CoreRequest {}
    private final Map<String, ManagementDomain> services = new HashMap<>();

    public ManagementController(List<ManagementDomain> domains) {
        for (var domain : domains) {
            for (var operation : domain.operations()) {
                if (services.putIfAbsent(operation, domain) != null) {
                    throw new IllegalStateException("Duplicate management operation: " + operation);
                }
            }
        }
    }

    public Object handle(Request request) {
        var domain = services.get(request.operation());
        if (domain == null || request.args() == null) {
            throw new IllegalArgumentException("Invalid management operation");
        }
        return domain.handle(request.operation(), request.args());
    }
}
