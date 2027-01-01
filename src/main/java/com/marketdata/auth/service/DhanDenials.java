package com.marketdata.auth.service;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.rustsidecar.nativefeed.NativeWire;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.time.Instant;
import java.util.UUID;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Account-scoped stop evidence on the retained custody volume. Never contains
 * credentials. An owner-controlled, separate review directory supplies
 * attestations on cold start only. An attestation is not a credential or grant.
 */
@Component
final class DhanDenials {
    private final Path directory;
    private final Path reviews;
    private final String binding;
    private final java.util.Set<String> reviewed = new java.util.HashSet<>();

    DhanDenials(ApplicationProperties properties, Environment environment) {
        var config = properties.provider().dhan();
        String receipts = environment.getProperty("marketdata.provider.dhan.pro.receipt-directory", "data/dhan");
        String review = environment.getProperty("marketdata.provider.dhan.pro.entitlement-reviews", "");
        reviews = review.isBlank() ? null : Path.of(review);
        if (reviews != null && !reviews.isAbsolute())
            throw new IllegalArgumentException("Dhan review path must be absolute");
        binding = NativeWire.digest(("DHAN/" + config.clientId()).getBytes(UTF_8));
        directory = config.enabled() || config.liveFeedEnabled() || config.rollingOptionEnabled()
                ? Path.of(receipts).resolve("data-denials").resolve(binding) : null;
    }

    // Failed creation, invalid content and a lost volume all withhold access.
    int check(boolean startup) throws IOException {
        if (directory == null) return 0;
        if (startup) Files.createDirectories(directory);
        try (var entries = Files.newDirectoryStream(directory)) {
            for (var file : entries) {
                String name = file.getFileName().toString();
                if (reviewed.contains(name)) continue;
                byte[] bytes = read(file);
                String digest = NativeWire.digest(bytes);
                if (!name.equals(digest + ".denied")) throw new IOException("Invalid Dhan denial");
                var parts = new String(bytes, UTF_8).split(" ");
                if (parts.length != 5 || !parts[0].equals(binding)
                        || !(parts[1].equals("806") || parts[1].equals("902")))
                    throw new IOException("Unrecognized Dhan denial");
                if (startup && reviews != null) {
                    var approval = reviews.resolve(digest + ".approved");
                    if (Files.isRegularFile(approval, LinkOption.NOFOLLOW_LINKS)) {
                        String[] record = new String(read(approval), UTF_8).strip().split(" ");
                        if (record.length != 3 || !record[0].equals(digest)
                                || !UUID.fromString(record[1]).toString().equals(record[1])
                                || Instant.parse(record[2]).isBefore(Instant.parse(parts[3]))
                                || Instant.parse(record[2]).isAfter(Instant.now()))
                            throw new IOException("Invalid Dhan entitlement review");
                        reviewed.add(name);
                        continue;
                    }
                }
                return Integer.parseInt(parts[1]);
            }
        }
        return 0;
    }

    private static byte[] read(Path file) throws IOException {
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) || Files.size(file) > 512)
            throw new IOException("Unsafe Dhan denial evidence");
        return Files.readAllBytes(file);
    }

    void retain(long generation, int reason) throws IOException {
        if (directory == null) throw new IOException("Dhan denial store unavailable");
        byte[] bytes = (binding + " " + reason + " " + generation + " " + Instant.now() + " " + UUID.randomUUID())
                .getBytes(UTF_8);
        var file = directory.resolve(NativeWire.digest(bytes) + ".denied");
        try (var output = FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            var buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) output.write(buffer);
            output.force(true);
        }
    }
}
