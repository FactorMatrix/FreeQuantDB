package org.freequantdb.modules.jobs;

import org.freequantdb.common.SdkOperation;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.stereotype.Service;

@Service
public class JobManagement {
    private static final Set<String> UNFINISHED = Set.of("queued", "running");

    @SdkOperation("jobs.wait_states")
    public Object waitStates(Map<String, Object> args) {
        return Set.of("complete", "failed", "cancelled", "paused");
    }

    public List<Map<String, Object>> project(List<Map<String, Object>> rows, Set<String> authorized) {
        List<Map<String, Object>> projected = new ArrayList<>();
        for (Map<String, Object> job : rows) {
            if (UNFINISHED.contains(job.get("status")) && !authorized.contains(job.get("id"))) {
                Map<String, Object> paused = new LinkedHashMap<>(job);
                paused.put("status", "paused");
                paused.put("detail", "manual_resume_required");
                projected.add(paused);
            } else {
                projected.add(job);
            }
        }
        return projected;
    }

}
