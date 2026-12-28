package org.freequantdb.modules.download.repository;

import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.modules.download.api.DownloadRecoveryApi;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.stereotype.Repository;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/** Resume explicit downloads only. SubscriptionOwner checks saved subscription permissions separately. */
@Repository
public class DownloadRecoveryRepository implements DownloadRecoveryApi {
    public List<String> unfinished(Path root) throws IOException {
        Path db = LocalFileEvidence.checked(root, ".state/state/index.sqlite3");
        return SqliteAccess.transaction(db.toString(), true, connection -> {
            var jdbc = new NamedParameterJdbcTemplate(new SingleConnectionDataSource(connection, true));
            return jdbc.queryForList("""
                    SELECT id FROM tasks
                    WHERE status IN (:states)
                      AND json_extract(body, '$.subscription_id') IS NULL
                      AND coalesce(json_extract(body, '$.origin'), '') <> 'subscription'
                    ORDER BY updated_at, id
                    """, Map.of("states", DownloadManagement.workStates()), String.class);
        });
    }
}
