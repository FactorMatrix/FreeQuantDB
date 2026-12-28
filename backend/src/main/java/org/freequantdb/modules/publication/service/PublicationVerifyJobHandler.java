package org.freequantdb.modules.publication.service;

import org.freequantdb.modules.jobs.JobContext;
import org.freequantdb.modules.jobs.JobHandler;
import org.freequantdb.modules.jobs.JobScheduler;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

/** Owns {@code verify_publication} background job execution within {@code modules.publication}. */
@Component
public class PublicationVerifyJobHandler implements JobHandler {
    private final PublicationVerifier verifier;

    public PublicationVerifyJobHandler(PublicationVerifier verifier) {
        this.verifier = verifier;
    }

    @Override
    public String kind() {
        return JobScheduler.Kind.verify_publication.name();
    }

    @Override
    public Object execute(JobContext context, Map<String, Object> payload) throws Exception {
        if (!(payload.get("identities") instanceof List<?> raw)) {
            throw new IllegalArgumentException("Invalid publication identities");
        }
        var ids = raw.stream().map(String.class::cast).toList();
        return Map.of("published", verifier.verify(context.root(), context.database(), ids));
    }
}
