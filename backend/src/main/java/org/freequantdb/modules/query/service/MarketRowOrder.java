package org.freequantdb.modules.query.service;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.TreeMap;

import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.WRITE;

/** Record each symbol's incoming chronological positions without retaining market values. */
final class MarketRowOrder {
    private final TreeMap<String, Positions> bySymbol = new TreeMap<>();
    private String previous;
    private boolean ordered = true;

    void add(String symbol, long row) {
        if (ordered && previous != null && previous.compareTo(symbol) > 0) ordered = false;
        previous = symbol;
        bySymbol.computeIfAbsent(symbol, ignored -> new Positions()).add(row);
    }

    boolean write(Path path) throws IOException {
        if (ordered) return false;
        try (var output = FileChannel.open(path, CREATE_NEW, WRITE)) {
            var data = ByteBuffer.allocate(64 * 1024).order(ByteOrder.LITTLE_ENDIAN);
            for (var values : bySymbol.values()) {
                for (int i = 0; i < values.size; i++) {
                    if (!data.hasRemaining()) flush(output, data);
                    data.putLong(values.positions[i]);
                }
            }
            flush(output, data);
        }
        return true;
    }

    private static void flush(FileChannel output, ByteBuffer data) throws IOException {
        data.flip();
        while (data.hasRemaining()) output.write(data);
        data.clear();
    }

    private static final class Positions {
        private long[] positions = new long[16];
        private int size;

        void add(long position) {
            if (size == positions.length)
                positions = Arrays.copyOf(positions, Math.addExact(size, size / 2));
            positions[size++] = position;
        }
    }
}
