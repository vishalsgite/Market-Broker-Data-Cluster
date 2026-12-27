package com.marketdata.referencedata.corporateaction;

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
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcCorporateActionRepository implements CorporateActionRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcCorporateActionRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<CorporateAction> ROW_MAPPER = (ResultSet rs, int rowNum) -> {
        try {
            Timestamp announce = rs.getTimestamp("announcement_timestamp");
            java.sql.Date exDate = rs.getDate("ex_date");
            java.sql.Date recordDate = rs.getDate("record_date");
            java.sql.Date paymentDate = rs.getDate("payment_date");
            java.sql.Date effectiveDate = rs.getDate("effective_date");
            return new CorporateAction(
                    rs.getLong("id"),
                    rs.getObject("canonical_instrument_id", UUID.class),
                    CorporateActionType.valueOf(rs.getString("action_type")),
                    announce == null ? null : announce.toInstant(),
                    rs.getTimestamp("source_publication_timestamp").toInstant(),
                    exDate == null ? null : exDate.toLocalDate(),
                    recordDate == null ? null : recordDate.toLocalDate(),
                    paymentDate == null ? null : paymentDate.toLocalDate(),
                    effectiveDate == null ? null : effectiveDate.toLocalDate(),
                    rs.getBigDecimal("dividend_amount"),
                    rs.getString("dividend_currency"),
                    (Integer) rs.getObject("ratio_numerator"),
                    (Integer) rs.getObject("ratio_denominator"),
                    rs.getString("source_organization"),
                    rs.getString("source_reference"),
                    rs.getInt("revision"),
                    CorporateActionCancellationStatus.valueOf(rs.getString("cancellation_status")),
                    ReferenceValidationStatus.valueOf(rs.getString("validation_status")),
                    rs.getString("source_lineage"));
        } catch (RuntimeException e) {
            throw new SQLException("Failed to map corporate_actions row", e);
        }
    };

    @Override
    @Transactional
    public CorporateAction upsertRevision(CorporateActionImportRequest request) {
        String lockSql = """
            SELECT * FROM corporate_actions
            WHERE canonical_instrument_id = :id AND action_type = :actionType
              AND ex_date IS NOT DISTINCT FROM :exDate
            ORDER BY revision DESC LIMIT 1 FOR UPDATE
        """;
        List<CorporateAction> existingRows = jdbcTemplate.query(lockSql, new MapSqlParameterSource()
                .addValue("id", request.canonicalInstrumentId())
                .addValue("actionType", request.actionType().name())
                .addValue("exDate", request.exDate()), ROW_MAPPER);

        int nextRevision = 1;
        if (!existingRows.isEmpty()) {
            CorporateAction current = existingRows.getFirst();
            if (contentEquals(current, request)) {
                return current;
            }
            nextRevision = current.revision() + 1;
            jdbcTemplate.update("""
                UPDATE corporate_actions SET cancellation_status = 'REVISED'
                WHERE id = :rowId AND cancellation_status = 'ACTIVE'
            """, new MapSqlParameterSource().addValue("rowId", current.id()));
        }

        ReferenceValidationStatus status = isStructurallyValid(request)
                ? ReferenceValidationStatus.VALID
                : ReferenceValidationStatus.INVALID;

        String insertSql = """
            INSERT INTO corporate_actions (
                canonical_instrument_id, action_type, announcement_timestamp, source_publication_timestamp,
                ex_date, record_date, payment_date, effective_date, dividend_amount, dividend_currency,
                ratio_numerator, ratio_denominator, source_organization, source_reference, revision,
                validation_status, source_lineage
            ) VALUES (
                :id, :actionType, :announcement, :publication, :exDate, :recordDate, :paymentDate,
                :effectiveDate, :dividendAmount, :dividendCurrency, :ratioNumerator, :ratioDenominator,
                :sourceOrg, :sourceRef, :revision, :validationStatus, :sourceLineage
            ) RETURNING id
        """;
        Long newId = jdbcTemplate.queryForObject(insertSql, new MapSqlParameterSource()
                .addValue("id", request.canonicalInstrumentId())
                .addValue("actionType", request.actionType().name())
                .addValue("announcement", request.announcementTimestamp() == null ? null : Timestamp.from(request.announcementTimestamp()))
                .addValue("publication", Timestamp.from(request.sourcePublicationTimestamp()))
                .addValue("exDate", request.exDate())
                .addValue("recordDate", request.recordDate())
                .addValue("paymentDate", request.paymentDate())
                .addValue("effectiveDate", request.effectiveDate())
                .addValue("dividendAmount", request.dividendAmount())
                .addValue("dividendCurrency", request.dividendCurrency())
                .addValue("ratioNumerator", request.ratioNumerator())
                .addValue("ratioDenominator", request.ratioDenominator())
                .addValue("sourceOrg", request.sourceOrganization())
                .addValue("sourceRef", request.sourceReference())
                .addValue("revision", nextRevision)
                .addValue("validationStatus", status.name())
                .addValue("sourceLineage", request.sourceLineage()), Long.class);

        return new CorporateAction(newId, request.canonicalInstrumentId(), request.actionType(),
                request.announcementTimestamp(), request.sourcePublicationTimestamp(), request.exDate(),
                request.recordDate(), request.paymentDate(), request.effectiveDate(), request.dividendAmount(),
                request.dividendCurrency(), request.ratioNumerator(), request.ratioDenominator(),
                request.sourceOrganization(), request.sourceReference(), nextRevision,
                CorporateActionCancellationStatus.ACTIVE, status, request.sourceLineage());
    }

    private static boolean isStructurallyValid(CorporateActionImportRequest request) {
        if (request.actionType() == CorporateActionType.CASH_DIVIDEND) {
            return request.dividendAmount() != null && request.dividendAmount().signum() > 0;
        }
        if (request.actionType() == CorporateActionType.STOCK_SPLIT || request.actionType() == CorporateActionType.BONUS_ISSUE) {
            return request.ratioNumerator() != null && request.ratioNumerator() > 0
                    && request.ratioDenominator() != null && request.ratioDenominator() > 0;
        }
        return true;
    }

    private static boolean contentEquals(CorporateAction current, CorporateActionImportRequest request) {
        return Objects.equals(current.recordDate(), request.recordDate())
                && Objects.equals(current.paymentDate(), request.paymentDate())
                && Objects.equals(current.effectiveDate(), request.effectiveDate())
                && numericEquals(current.dividendAmount(), request.dividendAmount())
                && Objects.equals(current.dividendCurrency(), request.dividendCurrency())
                && Objects.equals(current.ratioNumerator(), request.ratioNumerator())
                && Objects.equals(current.ratioDenominator(), request.ratioDenominator())
                && current.cancellationStatus() == CorporateActionCancellationStatus.ACTIVE;
    }

    private static boolean numericEquals(BigDecimal a, BigDecimal b) {
        if (a == null || b == null) return a == b;
        return a.compareTo(b) == 0;
    }

    @Override
    public void cancel(UUID canonicalInstrumentId, CorporateActionType actionType, LocalDate exDate) {
        jdbcTemplate.update("""
            UPDATE corporate_actions SET cancellation_status = 'CANCELLED'
            WHERE canonical_instrument_id = :id AND action_type = :actionType
              AND ex_date IS NOT DISTINCT FROM :exDate AND cancellation_status = 'ACTIVE'
        """, new MapSqlParameterSource()
                .addValue("id", canonicalInstrumentId)
                .addValue("actionType", actionType.name())
                .addValue("exDate", exDate));
    }

    @Override
    public List<CorporateAction> findActiveAsOf(UUID canonicalInstrumentId, Instant asOfKnowledgeTimestamp) {
        String sql = """
            SELECT * FROM corporate_actions
            WHERE canonical_instrument_id = :id AND cancellation_status = 'ACTIVE'
              AND validation_status != 'INVALID'
              AND source_publication_timestamp <= :asOf
            ORDER BY ex_date DESC NULLS LAST
        """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource()
                .addValue("id", canonicalInstrumentId)
                // PostgreSQL rounds nanoseconds to the nearest microsecond. Never round a cutoff up.
                .addValue("asOf", Timestamp.from(asOfKnowledgeTimestamp.truncatedTo(ChronoUnit.MICROS))), ROW_MAPPER);
    }

    @Override
    public List<CorporateAction> findHistory(UUID canonicalInstrumentId, CorporateActionType actionType, LocalDate exDate) {
        String sql = """
            SELECT * FROM corporate_actions
            WHERE canonical_instrument_id = :id AND action_type = :actionType
              AND ex_date IS NOT DISTINCT FROM :exDate
            ORDER BY revision DESC
        """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource()
                .addValue("id", canonicalInstrumentId)
                .addValue("actionType", actionType.name())
                .addValue("exDate", exDate), ROW_MAPPER);
    }
}
