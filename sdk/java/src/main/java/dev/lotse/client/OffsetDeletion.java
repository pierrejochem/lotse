package dev.lotse.client;

import dev.lotse.proto.ErrorCode;
import java.util.Objects;

/**
 * One partition's outcome of {@link LotseClient#deleteOffsets} (ADR 0154).
 *
 * @param stream the stream
 * @param partition the partition
 * @param error {@link ErrorCode#NONE} once deleted (also when nothing was committed), {@link
 *     ErrorCode#GROUP_SUBSCRIBED_TO_TOPIC} for a stream a member of the group subscribes to
 */
public record OffsetDeletion(String stream, int partition, ErrorCode error) {
    /** Creates the record. */
    public OffsetDeletion {
        Objects.requireNonNull(stream);
        Objects.requireNonNull(error);
    }
}
