package com.marketdata.auth.service;

import com.marketdata.connectivity.dhan.DhanTestProperties;
import com.marketdata.rustsidecar.nativefeed.NativeWire;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.mock.env.MockEnvironment;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

class DhanDenialsTest {
    @TempDir Path storage;

    private DhanAuthServiceImpl deploy(String account) {
        var configuration = DhanTestProperties.with(DhanTestProperties.liveDhan("fixture", account,1,12,"FULL"));
        var auth = new DhanAuthServiceImpl(configuration);
        auth.attach(new DhanDenials(configuration, new MockEnvironment()
                .withProperty("marketdata.provider.dhan.pro.receipt-directory", storage.toString())
                .withProperty("marketdata.provider.dhan.pro.entitlement-reviews", storage.resolve("reviews").toString())));
        return auth;
    }

    @Test void deniedAccountRequiresIndependentColdReviewForEachNewDenial() throws Exception {
        var original = deploy("123");
        var sibling = deploy("123");
        original.denyData(original.current().orElseThrow());
        assertTrue(original.dataDenied());
        assertTrue(sibling.checkDataDenied());
        assertFalse(deploy("456").dataDenied());
        var cold = deploy("123");
        assertEquals(806, cold.dataDenialReason());
        assertTrue(cold.hasUsableCredentials());
        assertThrows(IllegalStateException.class, () -> cold.reserve(cold.current().orElseThrow()));
        try (var files = Files.walk(storage.resolve("data-denials"))) {
            var denial = files.filter(Files::isRegularFile).findFirst().orElseThrow();
            assertFalse(Files.readString(denial).contains("fixture"));
            String digest = NativeWire.digest(Files.readAllBytes(denial));
            var path = Files.createDirectory(storage.resolve("reviews")).resolve(digest + ".approved");
            Files.writeString(path,digest + " " + UUID.randomUUID() + " " + Instant.EPOCH);
            assertTrue(deploy("123").dataDenied());
            Files.writeString(path,digest + " " + UUID.randomUUID() + " " + Instant.now());
        }
        assertTrue(cold.checkDataDenied());
        var reviewed = deploy("123");
        assertFalse(reviewed.dataDenied());
        reviewed.denyData(reviewed.current().orElseThrow(), 902);
        assertEquals(902, deploy("123").dataDenialReason());
    }
}
