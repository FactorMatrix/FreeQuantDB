package org.freequantdb.modules.publication.service;

import java.io.IOException;
import java.util.Map;

/** Optional external encoder supplied by an explicit SDK publication, never by the resident worker. */
@FunctionalInterface
public interface PublicationCodec {
    record Reply(int status, Object value) {}
    Reply invoke(Map<String, ?> arguments) throws IOException;
}
