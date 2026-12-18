package org.freequantdb.modules.catalog.service;

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.ArrayList;
import java.util.Collection;

/** Honor the mirror process's optional CA settings without changing other HTTPS clients. */
final class MirrorTls {
    private static SSLSocketFactory sockets;

    static void configure(HttpsURLConnection connection) throws IOException {
        String file = System.getenv("SSL_CERT_FILE"), directory = System.getenv("SSL_CERT_DIR");
        if ((file == null || file.isBlank()) && (directory == null || directory.isBlank())) return;
        connection.setSSLSocketFactory(factory(file, directory));
    }

    private static synchronized SSLSocketFactory factory(String file, String directory) throws IOException {
        if (sockets != null) return sockets;
        try {
            var certificates = CertificateFactory.getInstance("X.509");
            var trusted = new ArrayList<Certificate>();
            if (file != null && !file.isBlank()) {
                trusted.addAll(read(certificates, Path.of(file)));
            } else {
                try (var entries = Files.list(Path.of(directory))) {
                    for (Path entry : entries.filter(Files::isRegularFile).toList()) {
                        try { trusted.addAll(read(certificates, entry)); }
                        catch (GeneralSecurityException ignored) {
                            // A CA directory can also contain text manifests and links.
                        }
                    }
                }
            }
            if (trusted.isEmpty()) throw new IOException("No certificates found in the configured mirror CA");
            var store = KeyStore.getInstance(KeyStore.getDefaultType());
            store.load(null);
            for (int i = 0; i < trusted.size(); i++) store.setCertificateEntry("mirror-ca-" + i, trusted.get(i));
            var managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            managers.init(store);
            var context = SSLContext.getInstance("TLS");
            context.init(null, managers.getTrustManagers(), null);
            sockets = context.getSocketFactory();
            return sockets;
        } catch (GeneralSecurityException error) {
            throw new IOException("Unable to load the configured mirror CA", error);
        }
    }

    private static Collection<? extends Certificate> read(CertificateFactory factory, Path path)
            throws IOException, GeneralSecurityException {
        try (var stream = Files.newInputStream(path)) { return factory.generateCertificates(stream); }
    }
}
