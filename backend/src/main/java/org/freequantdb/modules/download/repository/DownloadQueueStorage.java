package org.freequantdb.modules.download.repository;

import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.modules.download.service.DownloadManagement;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Plan authorized task launches and retry transitions without sending the stored queue to the SDK. */
final class DownloadQueueStorage {
    private static final int PAGE = 32;
    private static final int MAX_OWNERS = 32;
    private static final long RETAIN = TimeUnit.MINUTES.toNanos(5);
    private static final Set<String> ACTIVE = DownloadManagement.activeStates();
    private static final List<String> OBSERVED = java.util.stream.Stream.concat(ACTIVE.stream(), java.util.stream.Stream.of("retry_wait")).toList();
    private static final String STATES = String.join(",", java.util.Collections.nCopies(OBSERVED.size(), "?"));
    private static final Comparator<Row> ORDER = Comparator.comparing(Row::updated, Comparator.nullsFirst(Comparator.naturalOrder()))
            .thenComparing(Row::id);
    private final ObjectMapper mapper;
    private final Map<Key, Owner> owners = new LinkedHashMap<>(16, 0.75f, true);

    DownloadQueueStorage(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    private record Key(String database, UUID owner) {}

    private static final class Owner {
        volatile Set<String> ids;
        String idsJson;
        Plan plan;
        long touched;
    }

    private record Row(String id, String status, String updated, boolean pending) {
        Row queued() { return new Row(id, "queued", updated, pending); }
        boolean required() { return pending || status.equals("preparing"); }

        Map<String, Object> action() {
            return Map.of("id", id, "status", status, "pending", pending);
        }
    }

    private record Snapshot(int slots, List<Row> rows, boolean due) {}

    private record Plan(UUID generation, List<Row> rows, int lastRequired) {
        Plan(List<Row> rows) {
            this(UUID.randomUUID(), rows, lastRequiredRow(rows));
        }

        private static int lastRequiredRow(List<Row> rows) {
            for (int i = rows.size() - 1; i >= 0; i--) if (rows.get(i).required()) return i;
            return -1;
        }
    }

    Map<String, Object> start(Map<String, Object> args) {
        Key key = key(args);
        Owner owner = owner(key, args.containsKey("ids"));
        if (owner == null) return Map.of("need_authorization", true);
        if (!(args.get("timestamp") instanceof Number clock) || !Double.isFinite(clock.doubleValue())) {
            throw new IllegalArgumentException("Invalid scheduler clock");
        }
        int capacity = nonnegative(args.get("max_active"), "Invalid download capacity");
        synchronized (owner) {
            if (args.containsKey("ids") || args.containsKey("add_ids") || args.containsKey("remove_ids")) {
                updateAuthorization(owner, args);
            }
            Set<String> pending = new HashSet<>(identities(args.get("pending")));
            pending.retainAll(owner.ids);
            // A ready retry seldom changes the database. Normal scheduler ticks
            // take a read snapshot and acquire no SQLite write reservation.
            var snapshot = (Snapshot) SqliteAccess.transaction(key.database(), true,
                    db -> snapshot(db, owner, pending, clock.doubleValue(), capacity, false));
            if (snapshot.due()) {
                snapshot = (Snapshot) SqliteAccess.transaction(key.database(), false,
                        db -> snapshot(db, owner, pending, clock.doubleValue(), capacity, true));
            }
            Plan plan = new Plan(snapshot.rows());
            owner.plan = plan;
            var result = slice(plan, 0, snapshot.slots());
            result.put("slots", snapshot.slots());
            if (!result.containsKey("cursor")) owner.plan = null;
            return result;
        }
    }

    Map<String, Object> page(Map<String, Object> args) {
        Owner owner = owner(key(args), false);
        if (owner == null) return emptyPage();
        int cursor = nonnegative(args.get("cursor"), "Invalid scheduler cursor");
        int slots = nonnegative(args.get("slots"), "Invalid download capacity");
        UUID generation = uuid(args.get("generation"));
        synchronized (owner) {
            Plan plan = owner.plan;
            if (plan == null || !plan.generation().equals(generation)) return emptyPage();
            var result = slice(plan, cursor, slots);
            if (!result.containsKey("cursor")) owner.plan = null;
            return result;
        }
    }

    private static Map<String, Object> emptyPage() {
        return Map.of("actions", List.of());
    }

    private static LinkedHashMap<String, Object> slice(Plan plan, int cursor, int slots) {
        List<Row> rows = plan.rows();
        if (cursor > rows.size()) throw new IllegalArgumentException("Invalid scheduler cursor");
        var actions = new ArrayList<Map<String, Object>>(PAGE);
        int at = cursor;
        while (at < rows.size() && actions.size() < PAGE) {
            Row row = rows.get(at++);
            if (slots > 0 || row.required()) actions.add(row.action());
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("actions", actions);
        if (at < rows.size()) {
            result.put("cursor", at);
            result.put("generation", plan.generation().toString());
            result.put("tail_required", plan.lastRequired() >= at);
        }
        return result;
    }

    private synchronized Owner owner(Key key, boolean create) {
        long time = System.nanoTime();
        owners.entrySet().removeIf(item -> time - item.getValue().touched > RETAIN);
        Owner active = owners.get(key);
        if (active == null && create) {
            active = new Owner();
            active.ids = Set.of();
            active.idsJson = "[]";
            if (owners.size() >= MAX_OWNERS) owners.remove(owners.keySet().iterator().next());
            owners.put(key, active);
        }
        if (active != null) active.touched = time;
        return active;
    }

    synchronized void release(Map<String,Object> args) {
        owners.remove(key(args));
    }

    synchronized Set<String> authorized(Path database) {
        long time = System.nanoTime();
        var result = new HashSet<String>();
        owners.forEach((key, owner) -> {
            if (time - owner.touched <= RETAIN && Path.of(key.database()).toAbsolutePath().normalize().equals(database))
                result.addAll(owner.ids);
        });
        return result;
    }

    private void updateAuthorization(Owner owner, Map<String, Object> args) {
        if (args.containsKey("ids") && (args.containsKey("add_ids") || args.containsKey("remove_ids"))) {
            throw new IllegalArgumentException("Invalid download authorization update");
        }
        Set<String> selected;
        if (args.containsKey("ids")) {
            selected = identities(args.get("ids"));
        } else {
            selected = new HashSet<>(owner.ids);
            if (args.containsKey("remove_ids")) selected.removeAll(identities(args.get("remove_ids")));
            if (args.containsKey("add_ids")) selected.addAll(identities(args.get("add_ids")));
        }
        try {
            owner.idsJson = mapper.writeValueAsString(selected);
            owner.ids = Set.copyOf(selected);
        } catch (JsonProcessingException error) {
            throw new IllegalArgumentException("Invalid download authorization update", error);
        }
    }

    private static Key key(Map<String, Object> args) {
        if (!(args.get("path") instanceof String path) || path.isEmpty()) {
            throw new IllegalArgumentException("Invalid scheduler database");
        }
        return new Key(path, uuid(args.get("owner")));
    }

    private static UUID uuid(Object value) {
        if (!(value instanceof String token)) throw new IllegalArgumentException("Invalid scheduler identity");
        return UUID.fromString(token);
    }

    private static Set<String> identities(Object value) {
        if (!(value instanceof List<?> items)) throw new IllegalArgumentException("Invalid task identities");
        Set<String> selected = new HashSet<>();
        for (Object item : items) {
            if (!(item instanceof String id) || id.isEmpty()) throw new IllegalArgumentException("Invalid task identity");
            selected.add(id);
        }
        return selected;
    }

    private static int nonnegative(Object value, String message) {
        if (!(value instanceof Integer count) || count < 0) throw new IllegalArgumentException(message);
        return count;
    }

    private Snapshot snapshot(Connection db, Owner owner, Set<String> pinned, double now, int max, boolean write)
            throws SQLException, JsonProcessingException {
        int active = 0;
        var due = new ArrayList<Row>();
        var actions = new ArrayList<Row>();
        try (var request = db.prepareStatement("SELECT id,status,updated_at,next_retry FROM tasks WHERE status IN (" + STATES + ")"
                + " AND (status<>'retry_wait' OR coalesce(next_retry,0)<=? OR id IN (SELECT value FROM json_each(?)))")) {
            for (int i = 0; i < OBSERVED.size(); i++) request.setString(i + 1, OBSERVED.get(i));
            request.setDouble(OBSERVED.size() + 1, now);
            request.setString(OBSERVED.size() + 2, pinned.isEmpty() ? "[]" : mapper.writeValueAsString(pinned));
            try (var rows = request.executeQuery()) {
                while (rows.next()) {
                    String id = rows.getString(1);
                    if (!owner.ids.contains(id)) continue;
                    String status = rows.getString(2);
                    if (ACTIVE.contains(status)) active++;
                    if (status.equals("retry_wait") && rows.getDouble(4) <= now) {
                        if (!write) return new Snapshot(0, List.of(), true);
                        due.add(new Row(id, status, rows.getString(3), pinned.contains(id)));
                    } else if (status.equals("preparing") || (status.equals("retry_wait") && pinned.contains(id))) {
                        actions.add(new Row(id, status, rows.getString(3), pinned.contains(id)));
                    }
                }
            }
        }
        int slots = Math.max(0, max - active);
        if (slots > 0 || !pinned.isEmpty()) {
            String selected = slots > 0 ? owner.idsJson : mapper.writeValueAsString(pinned);
            try (var request = db.prepareStatement("""
                    SELECT t.id,t.updated_at FROM json_each(?) AS selected
                    CROSS JOIN tasks AS t ON t.id=selected.value WHERE t.status='queued'
                    """)) {
                request.setString(1, selected);
                try (var rows = request.executeQuery()) {
                    while (rows.next()) {
                        String id = rows.getString(1);
                        actions.add(new Row(id, "queued", rows.getString(2), pinned.contains(id)));
                    }
                }
            }
        }
        if (!due.isEmpty()) {
            due.sort(ORDER);
            requeue(db, due);
            for (Row task : due) if (slots > 0 || task.pending()) actions.add(task.queued());
        }
        actions.sort(ORDER);
        return new Snapshot(slots, actions, false);
    }

    private static void requeue(Connection db, List<Row> due) throws SQLException {
        var time = Instant.now().truncatedTo(ChronoUnit.MICROS);
        try (var update = db.prepareStatement("UPDATE tasks SET status='queued',updated_at=? WHERE id=? AND status='retry_wait'");
             var unhide = db.prepareStatement("DELETE FROM hidden_task_history WHERE id=?")) {
            for (Row task : due) {
                update.setString(1, SqliteAccess.timestamp(time));
                update.setString(2, task.id());
                update.addBatch();
                unhide.setString(1, task.id());
                unhide.addBatch();
                time = time.plus(1, ChronoUnit.MICROS);
            }
            update.executeBatch();
            unhide.executeBatch();
        }
    }
}
