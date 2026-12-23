package com.marketdata.rustsidecar.client;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.marketdata.rustsidecar.nativefeed.NativeWire;
import com.marketdata.rustsidecar.protocol.ControlMessage;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class CompactRequestTest {
    @Test void nativeRequestsRetainExactDiscriminatorEscapesAndDelimiter() throws Exception {
        var mapper = new ObjectMapper();
        var compact = mapper.writer().without(SerializationFeature.INDENT_OUTPUT);
        var at = Instant.parse("2025-01-02T13:30:00Z");
        var stamp = new NativeWire.Capture("DHAN", new UUID(0,1), 1, "a".repeat(64), "2025-01-02",
                new UUID(0,2), 1, at.getEpochSecond(), 123, 15, 3, "synthetic", "b".repeat(64));
        var frame = new NativeWire.Frame(stamp, "BQwAAgEAAAABAAAA");
        for (ControlMessage message : List.of(new ControlMessage.Observe("id\n1", stamp, frame.payload()),
                new ControlMessage.ObserveGroup("id\\2", List.of(frame,frame)),
                new ControlMessage.Handshake(ControlMessage.PROTOCOL_VERSION,"offline"),
                new ControlMessage.MappingSnapshot("mapping", 1, List.of()),
                new ControlMessage.Shutdown())) {
            byte[] before = (mapper.valueToTree(message).toString()+"\n").getBytes(UTF_8);
            byte[] after = RustSidecarClient.encodeLine(compact, message);
            assertArrayEquals(before, after);
            assertEquals(1, new String(after, UTF_8).chars().filter(c -> c=='\n').count());
            assertEquals(message, mapper.readValue(after, ControlMessage.class));
        }
    }

    @Test void oversizeIsRejectedBeforeAnyTransportWrite() {
        var compact = new ObjectMapper().writer();
        var request = new ControlMessage.Handshake(3, "x".repeat(16 * 1024 * 1024));
        assertThrows(IOException.class, () -> RustSidecarClient.encodeLine(compact, request));
    }
}
