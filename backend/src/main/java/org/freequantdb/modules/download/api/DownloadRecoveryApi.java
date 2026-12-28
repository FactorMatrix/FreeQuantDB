package org.freequantdb.modules.download.api;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

/** Public API for recovering unfinished downloads after service restart. */
public interface DownloadRecoveryApi {
    List<String> unfinished(Path root) throws IOException;
}
