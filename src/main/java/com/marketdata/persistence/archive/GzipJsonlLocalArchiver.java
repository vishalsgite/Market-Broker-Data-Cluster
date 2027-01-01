package com.marketdata.persistence.archive;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.persistence.entity.ArchiveManifestEntity;
import com.marketdata.persistence.entity.ArchiveStatus;
import com.marketdata.persistence.repository.ArchiveManifestRepository;
import com.marketdata.persistence.repository.TimescaleTickRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.BufferedOutputStream;
import java.io.FileOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.LocalDate;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;
import java.util.zip.GZIPOutputStream;

@Component
public class GzipJsonlLocalArchiver implements ColdStorageArchiver {

    private static final Logger log = LoggerFactory.getLogger(GzipJsonlLocalArchiver.class);
    private static final String TARGET_TABLE = "market_ticks";

    private final TimescaleTickRepository tickRepository;
    private final ArchiveManifestRepository manifestRepository;
    private final ObjectMapper objectMapper;
    private final Path archiveStagingDir;

    public GzipJsonlLocalArchiver(
            TimescaleTickRepository tickRepository,
            ArchiveManifestRepository manifestRepository,
            ObjectMapper objectMapper,
            @Value("${marketdata.archive.staging-dir:/tmp/marketdata-archive}") String stagingDir
    ) throws Exception {
        this.tickRepository = tickRepository;
        this.manifestRepository = manifestRepository;
        this.objectMapper = objectMapper;
        this.archiveStagingDir = Paths.get(stagingDir);
        Files.createDirectories(this.archiveStagingDir);
    }

    @Override
    public ArchiveManifestEntity archiveTradingDayTicks(LocalDate tradingDate) {
        Optional<ArchiveManifestEntity> existing = manifestRepository.findVerifiedManifest(tradingDate, TARGET_TABLE);
        if (existing.isPresent()) {
            log.info("Trading date {} already has a VERIFIED remote archive manifest: {}",
                    tradingDate, existing.get().storageUri());
            return existing.get();
        }

        UUID manifestId = UUID.randomUUID();
        Instant startedAt = Instant.now();
        String fileName = String.format("market_ticks_%s.jsonl.gz", tradingDate);
        Path localArchiveFile = archiveStagingDir.resolve(fileName);
        // A retry must not truncate the object referenced by a previous manifest.
        if (Files.exists(localArchiveFile)) {
            localArchiveFile = archiveStagingDir.resolve("market_ticks_" + tradingDate + "_" + manifestId + ".jsonl.gz");
        }
        Path partial = archiveStagingDir.resolve(manifestId + ".partial");
        String localStagingUri = localArchiveFile.toUri().toASCIIString();

        Instant dayStart = tradingDate.atStartOfDay(MarketTimeConstants.IST_ZONE_ID).toInstant();
        Instant dayEnd = tradingDate.plusDays(1).atStartOfDay(MarketTimeConstants.IST_ZONE_ID).toInstant();

        log.info("Starting EOD Cold Archival (Local GZIP JSONL Staging) for {} [{} -> {}]", tradingDate, dayStart, dayEnd);

        try {
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            long recordCount;

            try (FileOutputStream fos = new FileOutputStream(partial.toFile());
                 DigestOutputStream dos = new DigestOutputStream(fos, sha256);
                 GZIPOutputStream gzos = new GZIPOutputStream(new BufferedOutputStream(dos, 65536))) {

                recordCount = writeTicks(dayStart, dayEnd, gzos);
                gzos.finish();
                gzos.flush();
                fos.getFD().sync();
            }

            // No REPLACE_EXISTING. A racing installer leaves a recoverable partial.
            Files.move(partial, localArchiveFile);
            long compressedSize = Files.size(localArchiveFile);
            String checksumHex = HexFormat.of().formatHex(sha256.digest());

            // Strict status: LOCAL_STAGED only. Never mark VERIFIED until remote object storage upload & readback pass.
            ArchiveManifestEntity stagedManifest = new ArchiveManifestEntity(
                    manifestId,
                    tradingDate,
                    TARGET_TABLE,
                    localStagingUri,
                    recordCount,
                    compressedSize,
                    checksumHex,
                    ArchiveStatus.LOCAL_STAGED,
                    null,
                    startedAt,
                    Instant.now()
            );

            manifestRepository.save(stagedManifest);
            log.info("EOD Cold Archival LOCAL_STAGED for {}: Records={}, Size={} bytes, SHA256={}",
                    tradingDate, recordCount, compressedSize, checksumHex);

            return stagedManifest;

        } catch (Exception e) {
            log.error("EOD Cold Archival FAILED for date {}", tradingDate, e);
            ArchiveManifestEntity failedManifest = new ArchiveManifestEntity(
                    manifestId,
                    tradingDate,
                    TARGET_TABLE,
                    localStagingUri,
                    0L,
                    0L,
                    "",
                    ArchiveStatus.FAILED,
                    e.getMessage(),
                    startedAt,
                    Instant.now()
            );
            manifestRepository.save(failedManifest);
            throw new RuntimeException("Cold storage local staging failed: " + e.getMessage(), e);
        }
    }

    private long writeTicks(Instant dayStart, Instant dayEnd, GZIPOutputStream output) {
        return tickRepository.streamTicksByTimeRange(dayStart, dayEnd, tick -> {
            try {
                output.write((objectMapper.writeValueAsString(tick) + "\n").getBytes(StandardCharsets.UTF_8));
            } catch (java.io.IOException e) {
                throw new java.io.UncheckedIOException("Cannot serialize tick for archive", e);
            }
        });
    }

    @Override
    public boolean matchesVerifiedTicks(ArchiveManifestEntity manifest) {
        LocalDate day = manifest.tradingDate();
        Instant start = day.atStartOfDay(MarketTimeConstants.IST_ZONE_ID).toInstant();
        Instant end = day.plusDays(1).atStartOfDay(MarketTimeConstants.IST_ZONE_ID).toInstant();
        // Stream the exact same ordered bytes without staging another file or changing the manifest.
        // A late arrival, an equal-count replacement or an unrepeatable encoding must stop retirement.
        try {
            var checksum = MessageDigest.getInstance("SHA-256");
            long count;
            try (var digest = new DigestOutputStream(java.io.OutputStream.nullOutputStream(), checksum);
                 var gzip = new GZIPOutputStream(digest)) {
                count = writeTicks(start, end, gzip);
            }
            return count == manifest.recordCount()
                    && HexFormat.of().formatHex(checksum.digest()).equalsIgnoreCase(manifest.checksumSha256());
        } catch (java.io.IOException | java.security.NoSuchAlgorithmException failure) {
            throw new IllegalStateException("Cannot verify archive for " + day, failure);
        }
    }
}
