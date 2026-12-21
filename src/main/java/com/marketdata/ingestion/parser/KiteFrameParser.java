package com.marketdata.ingestion.parser;

import com.marketdata.ingestion.model.PacketHeader;
import org.springframework.stereotype.Component;

@Component
public class KiteFrameParser {
    private static final int LENGTH_BYTES = 2;
    private static final int MIN_PACKET_BYTES = 8;

    public enum Fault {
        INVALID_SLICE, INVALID_PACKET_COUNT, MISSING_PACKET_LENGTH,
        INVALID_PACKET_LENGTH, TRUNCATED_PACKET, TRAILING_BYTES
    }

    public PacketHeader extractHeader(byte[] data, int offset, int length) {
        if (validate(data, offset, length) != null || length == 1) {
            return new PacketHeader(0, length);
        }
        return new PacketHeader(unsignedShort(data, offset), length);
    }

    /** Check the entire message before any packet allocation or dispatch. Null means structurally valid.
     * Unsupported packet shapes still occupy their declared space in the frame. */
    public static Fault validate(byte[] data, int offset, int length) {
        if (data == null || offset < 0 || length <= 0 || offset > data.length - length) {
            return Fault.INVALID_SLICE;
        }
        if (length == 1) return null; // Kite heartbeat
        int count = unsignedShort(data, offset);
        if (count == 0) return Fault.INVALID_PACKET_COUNT;
        int end = offset + length;
        int cursor = offset + LENGTH_BYTES;
        for (int i = 0; i < count; i++) {
            if (end - cursor < LENGTH_BYTES) return Fault.MISSING_PACKET_LENGTH;
            int size = unsignedShort(data, cursor);
            cursor += LENGTH_BYTES;
            if (size < MIN_PACKET_BYTES) return Fault.INVALID_PACKET_LENGTH;
            if (size > end - cursor) return Fault.TRUNCATED_PACKET;
            cursor += size;
        }
        return cursor == end ? null : Fault.TRAILING_BYTES;
    }

    private static int unsignedShort(byte[] data, int offset) {
        return ((data[offset] & 0xff) << 8) | (data[offset + 1] & 0xff);
    }
}
