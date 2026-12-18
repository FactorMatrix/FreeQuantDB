package org.freequantdb.infrastructure.torrent;

import com.frostwire.jlibtorrent.Sha1Hash;
import com.frostwire.jlibtorrent.Vectors;
import com.frostwire.jlibtorrent.swig.libtorrent;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.concurrent.ConcurrentHashMap;

/** Deterministic DHT keys for scope-level supply/demand rendezvous and BEP 44 slots. */
final class RendezvousKey {
    static final int DEMAND_SLOTS = 4;
    private static final String PREFIX = "fqdb:rv1:";
    private static final HexFormat HEX = HexFormat.of();

    record DemandSlot(String scope, int index, byte[] publicKey, byte[] secretKey, byte[] salt) {}
    private record SlotId(String scope, int index) {}

    private static final ConcurrentHashMap<SlotId, DemandSlot> SLOTS = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, DemandSlot> SLOTS_BY_PUB = new ConcurrentHashMap<>();

    private RendezvousKey() {}

    static Sha1Hash supplyKey(String scope) {
        return sha1(PREFIX + "supply:" + normalizeScope(scope));
    }

    static Sha1Hash demandKey(String scope) {
        return sha1(PREFIX + "demand:" + normalizeScope(scope));
    }

    static DemandSlot demandSlot(String scope, int index) {
        if (index < 0 || index >= DEMAND_SLOTS) throw new IllegalArgumentException("Invalid demand slot: " + index);
        String normalized = normalizeScope(scope);
        return SLOTS.computeIfAbsent(new SlotId(normalized, index), key -> createSlot(key.scope(), key.index()));
    }

    static DemandSlot slotForPublicKey(byte[] publicKey) {
        if (publicKey == null || publicKey.length != 32) return null;
        return SLOTS_BY_PUB.get(HEX.formatHex(publicKey));
    }

    static String normalizeScope(String scope) {
        if (scope == null || scope.isBlank()) throw new IllegalArgumentException("Rendezvous scope cannot be blank");
        return scope.trim();
    }

    private static DemandSlot createSlot(String scope, int index) {
        byte[] seed = digest("SHA-256", PREFIX + "demand-slot:" + scope + ":" + index);
        var seedVec = Vectors.bytes2byte_vector(seed);
        var pair = libtorrent.ed25519_create_keypair(seedVec);
        try {
            byte[] pub = Vectors.byte_vector2bytes(pair.getFirst());
            byte[] sec = Vectors.byte_vector2bytes(pair.getSecond());
            byte[] salt = ("s" + index).getBytes(StandardCharsets.UTF_8);
            var slot = new DemandSlot(scope, index, pub, sec, salt);
            SLOTS_BY_PUB.put(HEX.formatHex(pub), slot);
            return slot;
        } finally {
            seedVec.delete();
            pair.delete();
        }
    }

    private static Sha1Hash sha1(String input) {
        return new Sha1Hash(digest("SHA-1", input));
    }

    private static byte[] digest(String algorithm, String input) {
        try {
            return MessageDigest.getInstance(algorithm).digest(input.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("Missing digest algorithm " + algorithm, error);
        }
    }
}
