package org.freequantdb.runtime;

import java.io.Closeable;
import java.io.IOException;

/** A listener lives only as long as the root lease that owns its workbench. */
@FunctionalInterface
public interface WorkbenchListener {
    Closeable start(LocalRuntime.Root root, ResidentWorkbench workbench, int port, boolean container) throws IOException;

    default int boundPort() {
        return 0;
    }
}
