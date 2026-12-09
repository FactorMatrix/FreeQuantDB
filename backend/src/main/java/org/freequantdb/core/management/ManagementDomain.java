package org.freequantdb.core.management;

import java.util.Map;
import java.util.Set;

/** Business decisions are pure; the data-root owner applies the resulting native operations. */
public interface ManagementDomain {
    Set<String> operations();
    Object handle(String operation, Map<String, Object> args);
}
