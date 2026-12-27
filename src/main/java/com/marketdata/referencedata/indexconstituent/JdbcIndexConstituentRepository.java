package com.marketdata.referencedata.indexconstituent;

import com.marketdata.referencedata.common.ReferenceAvailabilityStatus;
import com.marketdata.referencedata.common.ReferenceValidationStatus;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcIndexConstituentRepository implements IndexConstituentRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcIndexConstituentRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<IndexConstituentMembership> MEMBERSHIP_ROW_MAPPER = (ResultSet rs, int rowNum) -> {
        try {
            java.sql.Date effTo = rs.getDate("effective_to");
            Timestamp announce = rs.getTimestamp("announcement_timestamp");
            return new IndexConstituentMembership(
                    rs.getLong("id"),
                    rs.getString("index_code"),
                    rs.getObject("constituent_canonical_instrument_id", UUID.class),
                    rs.getString("constituent_symbol"),
                    rs.getDate("effective_from").toLocalDate(),
                    effTo == null ? null : effTo.toLocalDate(),
                    announce == null ? null : announce.toInstant(),
                    rs.getTimestamp("membership_observed_at").toInstant(),
                    rs.getString("source_organization"),
                    rs.getString("source_reference"),
                    rs.getInt("revision"),
                    ReferenceValidationStatus.valueOf(rs.getString("validation_status")),
                    ReferenceAvailabilityStatus.valueOf(rs.getString("availability_status")));
        } catch (RuntimeException e) {
            throw new SQLException("Failed to map index_constituent_membership row", e);
        }
    };

    private static final RowMapper<IndexConstituentWeight> WEIGHT_ROW_MAPPER = (ResultSet rs, int rowNum) -> {
        try {
            return new IndexConstituentWeight(
                    rs.getLong("id"),
                    rs.getString("index_code"),
                    rs.getObject("constituent_canonical_instrument_id", UUID.class),
                    rs.getDate("weight_observation_date").toLocalDate(),
                    rs.getBigDecimal("weight_percent"),
                    rs.getString("source_organization"),
                    rs.getString("source_reference"),
                    rs.getInt("revision"),
                    ReferenceValidationStatus.valueOf(rs.getString("validation_status")));
        } catch (RuntimeException e) {
            throw new SQLException("Failed to map index_constituent_weights row", e);
        }
    };

    @Override
    @Transactional
    public IndexConstituentMembership upsertMembership(
            String indexCode, UUID constituentCanonicalInstrumentId, String constituentSymbol,
            LocalDate effectiveFrom, Instant announcementTimestamp, Instant membershipObservedAt,
            String sourceOrganization, String sourceReference
    ) {
        IndexConstituentMembershipImportRequest.requireExactClocks(announcementTimestamp, membershipObservedAt);
        List<IndexConstituentMembership> existingOpen = jdbcTemplate.query("""
            SELECT * FROM index_constituent_membership
            WHERE index_code = :indexCode AND constituent_canonical_instrument_id = :constituentId
              AND effective_to IS NULL
            ORDER BY effective_from DESC LIMIT 1 FOR UPDATE
        """, new MapSqlParameterSource()
                .addValue("indexCode", indexCode)
                .addValue("constituentId", constituentCanonicalInstrumentId), MEMBERSHIP_ROW_MAPPER);

        if (!existingOpen.isEmpty()) {
            // Already an open member: re-importing the same membership fact is a no-op
            // (idempotent), regardless of the exact effectiveFrom supplied this time.
            return existingOpen.getFirst();
        }

        Long newId = jdbcTemplate.queryForObject("""
            INSERT INTO index_constituent_membership (
                index_code, constituent_canonical_instrument_id, constituent_symbol, effective_from,
                announcement_timestamp, membership_observed_at, source_organization, source_reference
            ) VALUES (
                :indexCode, :constituentId, :symbol, :effFrom, :announcement, :observedAt, :sourceOrg, :sourceRef
            )
            ON CONFLICT (index_code, constituent_canonical_instrument_id, effective_from) DO NOTHING
            RETURNING id
        """, new MapSqlParameterSource()
                .addValue("indexCode", indexCode)
                .addValue("constituentId", constituentCanonicalInstrumentId)
                .addValue("symbol", constituentSymbol)
                .addValue("effFrom", effectiveFrom)
                .addValue("announcement", announcementTimestamp == null ? null : Timestamp.from(announcementTimestamp))
                .addValue("observedAt", Timestamp.from(membershipObservedAt))
                .addValue("sourceOrg", sourceOrganization)
                .addValue("sourceRef", sourceReference), Long.class);

        return new IndexConstituentMembership(newId, indexCode, constituentCanonicalInstrumentId, constituentSymbol,
                effectiveFrom, null, announcementTimestamp, membershipObservedAt, sourceOrganization, sourceReference,
                1, ReferenceValidationStatus.VALID, ReferenceAvailabilityStatus.AVAILABLE);
    }

    @Override
    @Transactional
    public void closeMembership(String indexCode, UUID constituentCanonicalInstrumentId, LocalDate effectiveTo) {
        jdbcTemplate.update("""
            UPDATE index_constituent_membership SET effective_to = :effTo, close_observed_at = clock_timestamp()
            WHERE index_code = :indexCode AND constituent_canonical_instrument_id = :constituentId
              AND effective_to IS NULL
        """, new MapSqlParameterSource()
                .addValue("effTo", effectiveTo)
                .addValue("indexCode", indexCode)
                .addValue("constituentId", constituentCanonicalInstrumentId));
    }

    @Override
    @Transactional
    public IndexConstituentWeight upsertWeight(
            String indexCode, UUID constituentCanonicalInstrumentId, LocalDate weightObservationDate,
            BigDecimal weightPercent, String sourceOrganization, String sourceReference
    ) {
        List<IndexConstituentWeight> existing = jdbcTemplate.query("""
            SELECT * FROM index_constituent_weights
            WHERE index_code = :indexCode AND constituent_canonical_instrument_id = :constituentId
              AND weight_observation_date = :obsDate
            ORDER BY revision DESC LIMIT 1 FOR UPDATE
        """, new MapSqlParameterSource()
                .addValue("indexCode", indexCode)
                .addValue("constituentId", constituentCanonicalInstrumentId)
                .addValue("obsDate", weightObservationDate), WEIGHT_ROW_MAPPER);

        int nextRevision = 1;
        if (!existing.isEmpty()) {
            IndexConstituentWeight current = existing.getFirst();
            if (current.weightPercent().compareTo(weightPercent) == 0) {
                return current;
            }
            nextRevision = current.revision() + 1;
        }

        boolean valid = weightPercent.signum() >= 0 && weightPercent.compareTo(new BigDecimal("100")) <= 0;
        Long newId = jdbcTemplate.queryForObject("""
            INSERT INTO index_constituent_weights (
                index_code, constituent_canonical_instrument_id, weight_observation_date, weight_percent,
                source_organization, source_reference, revision, validation_status
            ) VALUES (
                :indexCode, :constituentId, :obsDate, :weightPercent, :sourceOrg, :sourceRef, :revision, :validationStatus
            ) RETURNING id
        """, new MapSqlParameterSource()
                .addValue("indexCode", indexCode)
                .addValue("constituentId", constituentCanonicalInstrumentId)
                .addValue("obsDate", weightObservationDate)
                .addValue("weightPercent", weightPercent)
                .addValue("sourceOrg", sourceOrganization)
                .addValue("sourceRef", sourceReference)
                .addValue("revision", nextRevision)
                .addValue("validationStatus", (valid ? ReferenceValidationStatus.VALID : ReferenceValidationStatus.INVALID).name()),
                Long.class);

        return new IndexConstituentWeight(newId, indexCode, constituentCanonicalInstrumentId, weightObservationDate,
                weightPercent, sourceOrganization, sourceReference, nextRevision,
                valid ? ReferenceValidationStatus.VALID : ReferenceValidationStatus.INVALID);
    }

    @Override
    public List<IndexConstituentMembership> findMembershipAsOf(String indexCode, LocalDate asOfDate) {
        String sql = """
            SELECT * FROM index_constituent_membership
            WHERE index_code = :indexCode AND validation_status != 'INVALID'
              AND effective_from <= :asOf
              AND (effective_to IS NULL OR effective_to > :asOf)
            ORDER BY constituent_symbol
        """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource()
                .addValue("indexCode", indexCode).addValue("asOf", asOfDate), MEMBERSHIP_ROW_MAPPER);
    }

    @Override
    public Optional<IndexConstituentWeight> findLatestWeightAsOf(String indexCode, UUID constituentCanonicalInstrumentId, LocalDate asOfDate) {
        List<IndexConstituentWeight> result = jdbcTemplate.query("""
            SELECT * FROM index_constituent_weights
            WHERE index_code = :indexCode AND constituent_canonical_instrument_id = :constituentId
              AND validation_status != 'INVALID' AND weight_observation_date <= :asOf
            ORDER BY weight_observation_date DESC, revision DESC LIMIT 1
        """, new MapSqlParameterSource()
                .addValue("indexCode", indexCode)
                .addValue("constituentId", constituentCanonicalInstrumentId)
                .addValue("asOf", asOfDate), WEIGHT_ROW_MAPPER);
        return result.isEmpty() ? Optional.empty() : Optional.of(result.getFirst());
    }

    @Override
    public List<IndexConstituentMembership> findMembershipAsOf(String indexCode, LocalDate asOfDate, Instant knownAt) {
        // A later closure must neither remove the member from an earlier roster nor reveal
        // that future exit date. Legacy closed facts with no recorded exit clock are withheld.
        return jdbcTemplate.query("""
                SELECT id, index_code, constituent_canonical_instrument_id, constituent_symbol, effective_from,
                       CASE WHEN close_observed_at <= :cutoff THEN effective_to END AS effective_to,
                       announcement_timestamp, membership_observed_at, source_organization, source_reference,
                       revision, validation_status, availability_status
                FROM index_constituent_membership
                WHERE index_code = :indexCode AND validation_status != 'INVALID'
                  AND availability_status = 'AVAILABLE'
                  AND effective_from <= :asOf
                  AND GREATEST(membership_observed_at, announcement_timestamp, ingestion_timestamp) <= :cutoff
                  AND (effective_to IS NULL OR
                       (close_observed_at IS NOT NULL AND (close_observed_at > :cutoff OR effective_to > :asOf)))
                ORDER BY constituent_symbol
                """, new MapSqlParameterSource()
                .addValue("indexCode", indexCode).addValue("asOf", asOfDate)
                .addValue("cutoff", Timestamp.from(knownAt.truncatedTo(java.time.temporal.ChronoUnit.MICROS))),
                MEMBERSHIP_ROW_MAPPER);
    }

}
