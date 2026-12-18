package org.freequantdb.infrastructure.parquet;

import com.github.luben.zstd.Zstd;
import io.airlift.compress.lz4.Lz4Decompressor;
import io.airlift.compress.lz4.Lz4HadoopStreams;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.compression.CompressionCodecFactory;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.brotli.dec.BrotliInputStream;
import org.xerial.snappy.Snappy;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.zip.GZIPInputStream;

/** Decode Parquet pages with local codecs without creating a Hadoop Configuration. */
final class ParquetCompression implements CompressionCodecFactory {
    @Override
    public BytesInputCompressor getCompressor(CompressionCodecName codec) {
        throw new UnsupportedOperationException("Market Parquet scans are read-only");
    }

    @Override
    public BytesInputDecompressor getDecompressor(CompressionCodecName codec) {
        return new BytesInputDecompressor() {
            @Override public BytesInput decompress(BytesInput input, int size) throws IOException {
                if (codec == CompressionCodecName.UNCOMPRESSED) return input;
                return BytesInput.from(decode(codec, input.toByteArray(), size));
            }

            @Override public void decompress(ByteBuffer input, int compressed, ByteBuffer output, int size)
                    throws IOException {
                byte[] data = new byte[compressed];
                input.get(data);
                output.put(decode(codec, data, size));
            }

            @Override public void release() {}
        };
    }

    private static byte[] decode(CompressionCodecName codec, byte[] data, int size) throws IOException {
        byte[] output = new byte[size];
        var source = new ByteArrayInputStream(data);
        long actual = switch (codec) {
            case SNAPPY -> Snappy.uncompress(data, 0, data.length, output, 0);
            case ZSTD -> Zstd.decompress(output, data);
            case LZ4_RAW -> new Lz4Decompressor().decompress(data, 0, data.length, output, 0, size);
            case LZ4 -> read(new Lz4HadoopStreams().createInputStream(source), output);
            case GZIP -> read(new GZIPInputStream(source), output);
            case BROTLI -> read(new BrotliInputStream(source), output);
            case UNCOMPRESSED -> {
                if (data.length != size) throw new IOException("Parquet page length differs from its header");
                yield size;
            }
            case LZO -> throw new IOException("Unsupported Parquet compression: " + codec);
        };
        if (codec == CompressionCodecName.UNCOMPRESSED) return data;
        if (actual != size) throw new IOException("Parquet page length differs from its header: " + codec);
        return output;
    }

    private static int read(InputStream source, byte[] output) throws IOException {
        try (source) {
            int read = source.readNBytes(output, 0, output.length);
            if (source.read() != -1) throw new IOException("Parquet page exceeds its declared length");
            return read;
        }
    }

    @Override public void release() {}
}
