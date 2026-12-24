package com.marketdata.persistence.archive;

import com.marketdata.persistence.entity.ArchiveManifestEntity;
import com.marketdata.persistence.entity.ArchiveStatus;
import com.marketdata.persistence.repository.ArchiveManifestRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.HexFormat;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Batch 7: verifies {@link GarageRemoteArchivePromoter}'s upload-then-checksummed-readback
 * promotion logic without requiring a real Garage/S3 endpoint (the {@link S3Client} is
 * mocked), exercising the exact success, checksum-mismatch, and transport-failure paths that
 * decide whether a manifest ever reaches {@link ArchiveStatus#VERIFIED}.
 */
class GarageRemoteArchivePromoterTest {

    @TempDir
    Path tempDir;

    private static final String BUCKET = "market-data-lake";

    @Test
    void promotesLocalStagedManifestToVerifiedWhenChecksumMatches() throws Exception {
        byte[] content = "tick-archive-content\n".getBytes(StandardCharsets.UTF_8);
        Path localFile = writeLocalFile(content);
        String checksum = sha256Hex(content);

        S3Client s3Client = mock(S3Client.class);
        when(s3Client.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
                .thenReturn(PutObjectResponse.builder().build());
        stubGetObject(s3Client, content);

        ArchiveManifestRepository manifestRepository = mock(ArchiveManifestRepository.class);
        GarageRemoteArchivePromoter promoter = new GarageRemoteArchivePromoter(
                s3Client, manifestRepository, BUCKET, "ticks-archive");

        ArchiveManifestEntity staged = stagedManifest(localFile, checksum);
        ArchiveManifestEntity result = promoter.promote(staged);

        assertThat(result.status()).isEqualTo(ArchiveStatus.VERIFIED);
        assertThat(result.storageUri()).isEqualTo("s3://market-data-lake/ticks-archive/" + localFile.getFileName());
        assertThat(result.errorMessage()).isNull();
        // IN_PROGRESS save, then the final VERIFIED save
        verify(manifestRepository, times(2)).save(any(ArchiveManifestEntity.class));
    }

    @Test
    void marksFailedWhenRemoteChecksumDoesNotMatchLocal() throws Exception {
        byte[] localContent = "original-content\n".getBytes(StandardCharsets.UTF_8);
        byte[] corruptedRemoteContent = "corrupted-content\n".getBytes(StandardCharsets.UTF_8);
        Path localFile = writeLocalFile(localContent);
        String localChecksum = sha256Hex(localContent);

        S3Client s3Client = mock(S3Client.class);
        when(s3Client.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
                .thenReturn(PutObjectResponse.builder().build());
        stubGetObject(s3Client, corruptedRemoteContent);

        ArchiveManifestRepository manifestRepository = mock(ArchiveManifestRepository.class);
        GarageRemoteArchivePromoter promoter = new GarageRemoteArchivePromoter(
                s3Client, manifestRepository, BUCKET, "ticks-archive");

        ArchiveManifestEntity staged = stagedManifest(localFile, localChecksum);
        ArchiveManifestEntity result = promoter.promote(staged);

        assertThat(result.status()).isEqualTo(ArchiveStatus.FAILED);
        assertThat(result.errorMessage()).contains("checksum mismatch");
        // Local file must be left untouched as the fallback source of truth.
        assertThat(Files.exists(localFile)).isTrue();
    }

    @Test
    void marksFailedWithoutThrowingWhenUploadItselfFails() throws IOException {
        byte[] content = "content\n".getBytes(StandardCharsets.UTF_8);
        Path localFile = writeLocalFile(content);

        S3Client s3Client = mock(S3Client.class);
        when(s3Client.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
                .thenThrow(software.amazon.awssdk.core.exception.SdkClientException.create("connection refused"));

        ArchiveManifestRepository manifestRepository = mock(ArchiveManifestRepository.class);
        GarageRemoteArchivePromoter promoter = new GarageRemoteArchivePromoter(
                s3Client, manifestRepository, BUCKET, "ticks-archive");

        ArchiveManifestEntity staged = stagedManifest(localFile, sha256Hex(content));
        ArchiveManifestEntity result = promoter.promote(staged);

        assertThat(result.status()).isEqualTo(ArchiveStatus.FAILED);
        assertThat(result.errorMessage()).contains("connection refused");
    }

    @Test
    void retryAfterInterruptedUploadReusesTheSameObjectKeyIdempotently() throws Exception {
        // Batch 7 residual reliability check (mandate section 4): simulates a crash/restart
        // mid-upload (the first promote() attempt fails during putObject, as a real network
        // interruption would), followed by the next scheduled run retrying the same
        // still-LOCAL_STAGED manifest. The object key is derived deterministically from the
        // manifest's staged file name, so the retry must target the exact same S3 key rather
        // than minting a new one -- this is what makes retrying a crashed upload safe (an S3
        // PUT to the same key overwrites, it never leaves an orphaned duplicate object behind).
        byte[] content = "retry-content\n".getBytes(StandardCharsets.UTF_8);
        Path localFile = writeLocalFile(content);
        String checksum = sha256Hex(content);

        S3Client s3Client = mock(S3Client.class);
        var keyCaptor = org.mockito.ArgumentCaptor.forClass(PutObjectRequest.class);
        when(s3Client.putObject(keyCaptor.capture(), any(RequestBody.class)))
                .thenThrow(software.amazon.awssdk.core.exception.SdkClientException.create("connection reset"))
                .thenReturn(PutObjectResponse.builder().build());
        stubGetObject(s3Client, content);

        ArchiveManifestRepository manifestRepository = mock(ArchiveManifestRepository.class);
        GarageRemoteArchivePromoter promoter = new GarageRemoteArchivePromoter(
                s3Client, manifestRepository, BUCKET, "ticks-archive");

        ArchiveManifestEntity staged = stagedManifest(localFile, checksum);

        ArchiveManifestEntity firstAttempt = promoter.promote(staged);
        assertThat(firstAttempt.status()).isEqualTo(ArchiveStatus.FAILED);
        assertThat(firstAttempt.errorMessage()).contains("connection reset");

        // The scheduler's next run re-claims the manifest (still LOCAL_STAGED/IN_PROGRESS, per
        // ArchiveManifestRepository.claimPendingRemotePromotions) and retries with the original
        // staged manifest state -- the local staged file was never deleted or mutated.
        ArchiveManifestEntity retryResult = promoter.promote(staged);
        assertThat(retryResult.status()).isEqualTo(ArchiveStatus.VERIFIED);

        assertThat(keyCaptor.getAllValues()).hasSize(2);
        String firstKey = keyCaptor.getAllValues().get(0).key();
        String retryKey = keyCaptor.getAllValues().get(1).key();
        assertThat(retryKey).isEqualTo(firstKey);
        assertThat(retryResult.storageUri()).isEqualTo("s3://market-data-lake/ticks-archive/" + localFile.getFileName());
    }

    @Test
    void marksFailedWhenLocalStagedFileNoLongerExists() {
        ArchiveManifestRepository manifestRepository = mock(ArchiveManifestRepository.class);
        S3Client s3Client = mock(S3Client.class);
        GarageRemoteArchivePromoter promoter = new GarageRemoteArchivePromoter(
                s3Client, manifestRepository, BUCKET, "ticks-archive");

        ArchiveManifestEntity staged = new ArchiveManifestEntity(
                UUID.randomUUID(), LocalDate.of(2025, 1, 2), "market_ticks",
                "file:///tmp/does-not-exist-" + UUID.randomUUID() + ".jsonl.gz",
                100L, 500L, "deadbeef", ArchiveStatus.LOCAL_STAGED, null, Instant.now(), Instant.now());

        ArchiveManifestEntity result = promoter.promote(staged);

        assertThat(result.status()).isEqualTo(ArchiveStatus.FAILED);
        assertThat(result.errorMessage()).contains("no longer exists");
        verify(s3Client, never()).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    }

    private Path writeLocalFile(byte[] content) throws IOException {
        Path file = tempDir.resolve("market_ticks_2025-01-02.jsonl.gz");
        Files.write(file, content);
        return file;
    }

    private ArchiveManifestEntity stagedManifest(Path localFile, String checksum) throws IOException {
        return new ArchiveManifestEntity(
                UUID.randomUUID(), LocalDate.of(2025, 1, 2), "market_ticks",
                localFile.toUri().toString(), 42L, Files.size(localFile), checksum,
                ArchiveStatus.LOCAL_STAGED, null, Instant.now(), Instant.now());
    }

    @SuppressWarnings("unchecked")
    private void stubGetObject(S3Client s3Client, byte[] remoteContent) {
        when(s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class)))
                .thenAnswer(invocation -> {
                    ResponseTransformer<GetObjectResponse, ?> transformer = invocation.getArgument(1);
                    return transformer.transform(
                            GetObjectResponse.builder().build(),
                            AbortableInputStream.create(new ByteArrayInputStream(remoteContent)));
                });
    }

    private static String sha256Hex(byte[] content) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(content));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void sameLengthCorruptLocalMemberCannotBePromoted() throws Exception {
        var bytes = new byte[] {1, 2, 3, 4};
        Path local = writeLocalFile(bytes);
        var staged = stagedManifest(local,sha256Hex(bytes));
        Files.write(local,new byte[]{4,3,2,1});
        var client = mock(S3Client.class);
        var promoter = new GarageRemoteArchivePromoter(client,mock(ArchiveManifestRepository.class),BUCKET,"archive");
        var result = promoter.promote(staged);
        assertThat(result.status()).isEqualTo(ArchiveStatus.FAILED);
        assertThat(result.errorMessage()).contains("local archive checksum mismatch");
        Files.delete(local);
        assertThat(promoter.promote(staged).status()).isEqualTo(ArchiveStatus.FAILED);
        org.mockito.Mockito.verifyNoInteractions(client);
        System.out.println("A2 COLD CORRUPT_REFUSED,MISSING_REFUSED,0_UPLOAD");
    }
}
