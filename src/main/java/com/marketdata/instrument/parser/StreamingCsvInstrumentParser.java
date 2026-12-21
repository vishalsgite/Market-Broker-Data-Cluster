package com.marketdata.instrument.parser;

import com.marketdata.instrument.controller.exception.MasterDownloadFailedException;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.instrument.model.MasterIdentity;
import org.springframework.stereotype.Component;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

@Component
public class StreamingCsvInstrumentParser implements InstrumentParser {

    private static final String HEADER = "instrument_token,exchange_token,tradingsymbol,name,last_price,"
            + "expiry,strike,tick_size,lot_size,instrument_type,segment,exchange";

    @Override
    public ParsedMasterResult parse(InputStream inputStream, UUID versionId) {
        Objects.requireNonNull(versionId, "versionId");
        List<Instrument> instruments = new ArrayList<>();
        List<DerivativeContract> derivatives = new ArrayList<>();
        try (var reader = new BufferedReader(new InputStreamReader(inputStream, StandardCharsets.UTF_8.newDecoder()))) {
            if (!HEADER.equals(reader.readLine())) {
                throw new MasterDownloadFailedException("Invalid Kite master header");
            }
            int lineNumber = 1;
            String line;
            while ((line = reader.readLine()) != null) {
                lineNumber++;
                if (line.isBlank()) continue;
                try {
                    parseRow(splitCsvLine(line), versionId, instruments, derivatives);
                } catch (IllegalArgumentException invalid) {
                    // Never log a source row or include provider-controlled conversion messages.
                    throw new MasterDownloadFailedException("Invalid Kite master row " + lineNumber
                            + ": " + invalid.getMessage());
                }
            }
            return new ParsedMasterResult(List.copyOf(instruments), List.copyOf(derivatives), instruments.size());
        } catch (IOException e) {
            throw new MasterDownloadFailedException("Failed reading Kite master", e);
        }
    }

    private void parseRow(String[] cells, UUID versionId, List<Instrument> instruments,
                          List<DerivativeContract> derivatives) {
        if (cells.length != 12) throw new IllegalArgumentException("column count");
        String segment = cells[10];
        InstrumentType type = InstrumentType.fromKiteType(cells[9]);
        if ("INDICES".equals(MasterIdentity.text(segment)) && type == InstrumentType.EQ) type = InstrumentType.INDEX;
        Instrument instrument = new Instrument(
                token(cells[0], "instrument_token"), versionId, token(cells[1], "exchange_token"),
                cells[2], cells[3], decimal(cells[4], "last_price"), decimal(cells[7], "tick_size"),
                lot(cells[8]), type, segment, cells[11], true);
        instrument.validateMasterSegment();

        BigDecimal strike = cells[6].isEmpty() ? null : decimal(cells[6], "strike");
        if (instrument.requiresContract()) {
            OptionType side = OptionType.fromString(cells[9]);
            LocalDate expiry;
            try {
                expiry = LocalDate.parse(cells[5]);
            } catch (DateTimeParseException e) {
                throw new IllegalArgumentException("expiry");
            }
            if (expiry.getYear() < 1 || expiry.getYear() > 9999) throw new IllegalArgumentException("expiry");
            var contract = new DerivativeContract(instrument.instrumentToken(), versionId,
                    instrument.name(), expiry, strike, side, instrument.lotSize(), instrument.tickSize(),
                    side == null ? "FUTURES" : "OPTIONS", instrument.tradingSymbol(), instrument.exchange());
            derivatives.add(contract);
        } else if (!cells[5].isEmpty() || (strike != null && strike.signum() != 0)) {
            throw new IllegalArgumentException("unexpected expiry or strike");
        }
        instruments.add(instrument);
    }

    private static long token(String raw, String field) {
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(field);
        }
    }

    private static int lot(String raw) {
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("lot_size");
        }
    }

    private static BigDecimal decimal(String raw, String field) {
        try {
            return new BigDecimal(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(field);
        }
    }

    private String[] splitCsvLine(String line) {
        List<String> list = new ArrayList<>(14);
        int start = 0;
        boolean inQuotes = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c == '\"') {
                if (inQuotes && i + 1 < line.length() && line.charAt(i + 1) == '"') {
                    i++;
                    continue;
                }
                if ((!inQuotes && i != start)
                        || (inQuotes && i + 1 < line.length() && line.charAt(i + 1) != ',')) {
                    throw new IllegalArgumentException("misplaced CSV quote");
                }
                inQuotes = !inQuotes;
            } else if (c == ',' && !inQuotes) {
                list.add(stripQuotes(line.substring(start, i)));
                start = i + 1;
            }
        }
        if (inQuotes) throw new IllegalArgumentException("unterminated CSV quote");
        list.add(stripQuotes(line.substring(start)));
        return list.toArray(new String[0]);
    }

    private String stripQuotes(String s) {
        String trimmed = s.trim();
        if (trimmed.length() >= 2 && trimmed.startsWith("\"") && trimmed.endsWith("\"")) {
            return trimmed.substring(1, trimmed.length() - 1).replace("\"\"", "\"").trim();
        }
        return trimmed;
    }
}