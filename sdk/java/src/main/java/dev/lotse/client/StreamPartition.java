package dev.lotse.client;

import java.util.Objects;

/**
 * A partition of a stream, by the stream's name.
 *
 * @param stream the stream
 * @param partition the partition
 */
public record StreamPartition(String stream, int partition) {
    /** Creates the record. */
    public StreamPartition {
        Objects.requireNonNull(stream);
    }
}
