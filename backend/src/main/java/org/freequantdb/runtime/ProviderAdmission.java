package org.freequantdb.runtime;

import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.download.service.DownloadManagement;

import org.springframework.stereotype.Service;

import java.util.*;

/** Eligibility of a local file for admission as a verified provider package. */
@Service
public class ProviderAdmission implements ManagementDomain {
    private static final Set<String> EXPECTED =
            Set.of(
                    "pending_units",
                    "missing_torrent_metadata",
                    "invalid_torrent_metadata",
                    "file_changed_during_check");

    public Set<String> operations() {
        return Set.of(
                "provider.discover",
                "provider.task",
                "provider.metadata",
                "provider.work",
                "provider.scan_interval",
                "provider.fresh",
                "provider.provenance",
                "provider.issue");
    }

    @SuppressWarnings("unchecked")
    public Object handle(String op, Map<String, Object> args) {
        return switch (op) {
            case "provider.discover" -> {
                var known = new HashSet<>((List<?>) args.get("known"));
                var scopes = new HashSet<>((List<?>) args.get("scopes"));
                var rows = (List<Map<String, Object>>) args.get("packages");
                var selected = new ArrayList<Integer>();
                for (int i = 0; i < rows.size(); i++) {
                    var p = rows.get(i);
                    Object id = p.get("id");
                    if (id != null
                            && !known.contains(id)
                            && (scopes.isEmpty() || scopes.contains(p.get("scope"))))
                        selected.add(i);
                }
                yield selected;
            }
            case "provider.metadata" -> {
                if (!Objects.equals(args.get("expected"), args.get("actual")))
                    throw new IllegalArgumentException(
                            "missing_torrent_metadata: original info-hash cannot be reconstructed");
                yield true;
            }
            case "provider.work" ->
                    Boolean.TRUE.equals(args.get("verifying"))
                            || Boolean.TRUE.equals(args.get("enabled"))
                                    && (!Boolean.TRUE.equals(args.get("automatic"))
                                            || Boolean.TRUE.equals(args.get("pending"))
                                            || Boolean.TRUE.equals(args.get("uploads")));
            case "provider.scan_interval" ->
                    Boolean.TRUE.equals(args.get("enabled"))
                                    || Boolean.TRUE.equals(args.get("activated"))
                                            && Boolean.TRUE.equals(args.get("gateway"))
                            ? (Boolean.TRUE.equals(args.get("automatic")) ? 60 : 2)
                            : 0;
            case "provider.task" ->
                    DownloadManagement.permitsLocalVerification(args.get("status"));
            case "provider.fresh" ->
                    args.get("visible") != null
                            && args.get("visible").equals(args.get("snapshot"))
                            && args.get("visible").equals(args.get("recorded"))
                            && Boolean.TRUE.equals(args.get("size_matches"));
            case "provider.provenance" -> {
                if (!Boolean.TRUE.equals(args.get("units")))
                    throw new IllegalArgumentException("pending_units");
                for (String key : List.of("timezone", "source", "license", "synthetic", "schema")) {
                    if (!Boolean.TRUE.equals(args.get(key)))
                        throw new IllegalArgumentException(
                                "data_invalid: manifest provenance differs from the dataset"
                                        + " description");
                }
                yield true;
            }
            case "provider.issue" ->
                    EXPECTED.contains(args.get("code")) ? args.get("code") : "data_invalid";
            default -> throw new IllegalArgumentException("Unknown provider admission operation");
        };
    }
}
