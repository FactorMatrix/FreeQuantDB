package org.freequantdb.infrastructure.parquet;

import org.apache.parquet.example.data.Group;

import java.io.IOException;
import java.util.List;

/** Low-level projected Parquet row sink shared by query readers and Arrow exporters. */
public interface MarketOutput extends AutoCloseable {
    void project(List<String> projection);

    void append(Group row) throws IOException;

    void finish() throws IOException;

    @Override
    void close() throws IOException;
}
