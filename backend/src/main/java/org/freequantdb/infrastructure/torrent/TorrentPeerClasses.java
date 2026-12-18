package org.freequantdb.infrastructure.torrent;

import com.frostwire.jlibtorrent.LibTorrent;
import com.frostwire.jlibtorrent.swig.session_handle;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

/** Native peer-class controls provided by the FreeQuantDB jlibtorrent build. */
final class TorrentPeerClasses {
    private static final String MISSING = "This jlibtorrent build does not expose native peer-class scheduling";
    private final session_handle session;
    private final Method create;
    private final Method delete;
    private final Method global;
    private final Method upload;
    private final Method setUpload;

    TorrentPeerClasses(session_handle session) {
        this.session = session;
        try {
            create = method("fqdb_create_peer_class", String.class);
            delete = method("fqdb_delete_peer_class", int.class);
            global = method("fqdb_global_peer_class");
            upload = method("fqdb_upload_priority", int.class);
            setUpload = method("fqdb_set_upload_priority", int.class, int.class);
        } catch (NoSuchMethodException error) {
            throw new IllegalStateException(MISSING, error);
        }
    }

    static boolean available() {
        try {
            method("fqdb_create_peer_class", String.class);
            method("fqdb_delete_peer_class", int.class);
            method("fqdb_global_peer_class");
            method("fqdb_upload_priority", int.class);
            method("fqdb_set_upload_priority", int.class, int.class);
            // The loader verifies the native build version against the Java jar.
            // A damaged candidate must not quietly start the other engine.
            LibTorrent.jlibtorrentVersion();
            return true;
        } catch (NoSuchMethodException error) {
            return false;
        } catch (LinkageError error) {
            throw new IllegalArgumentException("The packaged Java BitTorrent library could not be loaded", error);
        }
    }

    int create(String name) { return (int) invoke(create, name); }
    void delete(int id) { invoke(delete, id); }
    int global() { return (int) invoke(global); }
    int uploadPriority(int id) { return (int) invoke(upload, id); }
    void configureHighPriority(int id) { invoke(setUpload, id, 8); }

    private static Method method(String name, Class<?>... parameters) throws NoSuchMethodException {
        return session_handle.class.getMethod(name, parameters);
    }

    private Object invoke(Method method, Object... args) {
        try {
            return method.invoke(session, args);
        } catch (IllegalAccessException error) {
            throw new IllegalStateException(MISSING, error);
        } catch (InvocationTargetException error) {
            if (error.getCause() instanceof RuntimeException cause) throw cause;
            if (error.getCause() instanceof Error cause) throw cause;
            throw new IllegalStateException(MISSING, error.getCause());
        }
    }
}
