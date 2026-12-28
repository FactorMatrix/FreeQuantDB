package org.freequantdb.modules.download.service;

import org.freequantdb.modules.jobs.JobContext;
import org.freequantdb.modules.jobs.JobHandler;
import org.freequantdb.modules.jobs.JobScheduler;
import org.springframework.stereotype.Component;

import java.util.Map;

/** Owns {@code transfer_prepare} background job execution within {@code modules.download}. */
@Component
public class TransferPrepareJobHandler implements JobHandler {
    private final TransferStaging staging;

    public TransferPrepareJobHandler(TransferStaging staging) {
        this.staging = staging;
    }

    @Override
    public String kind() {
        return JobScheduler.Kind.transfer_prepare.name();
    }

    @Override
    public boolean invalidatesInventory() {
        return false;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Object execute(JobContext context, Map<String, Object> payload) throws Exception {
        if (!(payload.get("entry") instanceof Map<?, ?> entry)) {
            throw new IllegalArgumentException("Invalid transfer_prepare entry payload");
        }
        var prepared = staging.prepare(context.root().checked(), (Map<String, Object>) entry);
        return Map.of("save_path", prepared.get("save_path"));
    }
}
