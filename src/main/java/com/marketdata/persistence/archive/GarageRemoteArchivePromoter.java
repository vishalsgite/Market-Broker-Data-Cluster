package com.marketdata.persistence.archive;

import com.marketdata.persistence.entity.ArchiveManifestEntity;
import com.marketdata.persistence.entity.ArchiveStatus;
import com.marketdata.persistence.repository.ArchiveManifestRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;

/**
 * Batch 7: uploads a locally-staged {@code market_ticks} cold-storage archive (GZIP JSONL,
 * written by {@link GzipJsonlLocalArchiver}) to the existing Garage (S3-compatible) object
 * store, then verifies it byte-for-byte by reading the uploaded object back and recomputing
 * its SHA-256 digest -- only then is the manifest promoted to
 * {@link ArchiveStatus#VERIFIED}, which is the sole gate {@code HypertableLifecycleScheduler}
 * checks before ever dropping TimescaleDB chunks.
 *
 * <p>The local staged file is never deleted or modified by this class: it remains the
 * fallback source of truth if upload or verification fails, and cleanup is left entirely to
 * independent, explicitly-authorized retention policy.</p>
 */
@Component
@ConditionalOnProperty(name = "marketdata.archive.remote.enabled", havingValue = "true")
public class GarageRemoteArchivePromoter implements RemoteArchivePromoter {

    private static final Logger log = LoggerFactory.getLogger(GarageRemoteArchivePromoter.class);

    private final S3Client s3Client;
    private final ArchiveManifestRepository manifestRepository;
    private final String bucket;
    private final String objectKeyPrefix;

    public GarageRemoteArchivePromoter(
            S3Client s3Client,
            ArchiveManifestRepository manifestRepository,
            @Value("${marketdata.archive.remote.bucket}") String bucket,
            @Value("${marketdata.archive.remote.object-key-prefix:ticks-archive}") String objectKeyPrefix
    ) {
        this.s3Client = s3Client;
        this.manifestRepository = manifestRepository;
        this.bucket = bucket;
        this.objectKeyPrefix = objectKeyPrefix;
    }

    @Override
    public ArchiveManifestEntity promote(ArchiveManifestEntity stagedManifest) {
        String localUri = stagedManifest.storageUri();
        if (localUri == null || !localUri.startsWith("file://")) {
            log.warn("Cannot promote manifest {} for {}: storageUri '{}' is not a local file reference",
                    stagedManifest.manifestId(), stagedManifest.tradingDate(), localUri);
            return markFailed(stagedManifest, "storageUri is not a local file:// reference");
        }

        final Path localFile;
        try {
            localFile = Path.of(URI.create(localUri));
        } catch (IllegalArgumentException invalid) {
            return markFailed(stagedManifest, "invalid local archive URI");
        }
        if (!localFile.toFile().exists()) {
            log.error("Cannot promote manifest {} for {}: local staged file {} no longer exists",
                    stagedManifest.manifestId(), stagedManifest.tradingDate(), localFile);
            return markFailed(stagedManifest, "local staged file no longer exists: " + localFile);
        }

        String objectKey = objectKeyPrefix + "/" + localFile.getFileName();
        ArchiveManifestEntity inProgress = withStatus(stagedManifest, ArchiveStatus.IN_PROGRESS, null);
        manifestRepository.save(inProgress);

        try {
            var digest = MessageDigest.getInstance("SHA-256");
            long size;
            try (var input = new DigestInputStream(java.nio.file.Files.newInputStream(localFile),digest)) {
                size = input.transferTo(java.io.OutputStream.nullOutputStream());
            }
            if (size != stagedManifest.compressedSizeBytes()
                    || !HexFormat.of().formatHex(digest.digest()).equalsIgnoreCase(stagedManifest.checksumSha256())) {
                return markFailed(inProgress,"local archive checksum mismatch before upload");
            }
            s3Client.putObject(
                    PutObjectRequest.builder().bucket(bucket).key(objectKey).build(),
                    RequestBody.fromFile(localFile));

            String remoteChecksum = downloadAndDigest(objectKey);
            if (!remoteChecksum.equalsIgnoreCase(stagedManifest.checksumSha256())) {
                log.error("Remote verification FAILED for manifest {} ({}): local SHA-256={}, remote SHA-256={}",
                        stagedManifest.manifestId(), stagedManifest.tradingDate(),
                        stagedManifest.checksumSha256(), remoteChecksum);
                ArchiveManifestEntity failed = markFailed(inProgress,
                        "remote checksum mismatch after upload (local=" + stagedManifest.checksumSha256()
                                + ", remote=" + remoteChecksum + ")");
                return failed;
            }

            String remoteUri = "s3://" + bucket + "/" + objectKey;
            ArchiveManifestEntity verified = new ArchiveManifestEntity(
                    stagedManifest.manifestId(),
                    stagedManifest.tradingDate(),
                    stagedManifest.targetTable(),
                    remoteUri,
                    stagedManifest.recordCount(),
                    stagedManifest.compressedSizeBytes(),
                    stagedManifest.checksumSha256(),
                    ArchiveStatus.VERIFIED,
                    null,
                    stagedManifest.startedAt(),
                    Instant.now());
            manifestRepository.save(verified);
            log.info("Remote archive VERIFIED for {} ({}): {}", stagedManifest.tradingDate(), bucket, remoteUri);
            return verified;
        } catch (Exception e) {
            log.error("Remote promotion FAILED for manifest {} ({})", stagedManifest.manifestId(),
                    stagedManifest.tradingDate(), e);
            return markFailed(inProgress, "remote upload/verification error: " + e.getMessage());
        }
    }

    private String downloadAndDigest(String objectKey) throws IOException {
        try {
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            GetObjectRequest getRequest = GetObjectRequest.builder().bucket(bucket).key(objectKey).build();
            try (InputStream remoteStream = s3Client.getObject(getRequest, ResponseTransformer.toInputStream());
                 DigestInputStream digestStream = new DigestInputStream(remoteStream, sha256)) {
                byte[] buffer = new byte[65536];
                while (digestStream.read(buffer) != -1) {
                    // draining the stream through the DigestInputStream is sufficient to
                    // compute the digest; the bytes themselves are not otherwise needed
                }
            }
            return HexFormat.of().formatHex(sha256.digest());
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }

    private ArchiveManifestEntity markFailed(ArchiveManifestEntity manifest, String errorMessage) {
        ArchiveManifestEntity failed = withStatus(manifest, ArchiveStatus.FAILED, errorMessage);
        manifestRepository.save(failed);
        return failed;
    }

    private ArchiveManifestEntity withStatus(ArchiveManifestEntity manifest, ArchiveStatus status, String errorMessage) {
        return new ArchiveManifestEntity(
                manifest.manifestId(),
                manifest.tradingDate(),
                manifest.targetTable(),
                manifest.storageUri(),
                manifest.recordCount(),
                manifest.compressedSizeBytes(),
                manifest.checksumSha256(),
                status,
                errorMessage,
                manifest.startedAt(),
                status == ArchiveStatus.FAILED || status == ArchiveStatus.VERIFIED ? Instant.now() : manifest.completedAt());
    }
}
