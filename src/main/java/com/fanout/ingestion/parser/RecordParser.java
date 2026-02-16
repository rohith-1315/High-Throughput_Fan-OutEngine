package com.fanout.ingestion.parser;

import com.fanout.core.config.ApplicationConfig.FixedWidthColumn;
import com.fanout.core.model.Record;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

public class RecordParser {

    private static final Logger log = LoggerFactory.getLogger(RecordParser.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    private final String format;
    private final String[] csvHeaders;
    private final List<FixedWidthColumn> fixedWidthColumns;
    private final AtomicLong lineCounter = new AtomicLong(0);

    public static RecordParser forCsv(String headerLine) {
        String[] headers = headerLine.split(",", -1);
        return new RecordParser("CSV", headers, null);
    }

    public static RecordParser forJsonl() {
        return new RecordParser("JSONL", null, null);
    }

    public static RecordParser forFixedWidth(List<FixedWidthColumn> columns) {
        return new RecordParser("FIXED_WIDTH", null, columns);
    }

    private RecordParser(String format, String[] csvHeaders, List<FixedWidthColumn> fixedWidthColumns) {
        this.format = format;
        this.csvHeaders = csvHeaders;
        this.fixedWidthColumns = fixedWidthColumns;
    }

    public Record parse(String line) {
        long lineNum = lineCounter.incrementAndGet();
        try {
            return switch (format) {
                case "CSV" -> parseCsv(line, lineNum);
                case "JSONL" -> parseJsonl(line, lineNum);
                case "FIXED_WIDTH" -> parseFixedWidth(line, lineNum);
                default -> {
                    log.error("Unsupported format: {}", format);
                    yield null;
                }
            };
        } catch (Exception e) {
            log.warn("Failed to parse line {}: {} — {}", lineNum, line.substring(0, Math.min(line.length(), 80)), e.getMessage());
            return null;
        }
    }

    private Record parseCsv(String line, long lineNum) {
        String[] values = line.split(",", -1);
        Record.Builder builder = Record.builder()
                .id(String.valueOf(lineNum))
                .sourceFormat("CSV");

        int limit = Math.min(csvHeaders.length, values.length);
        for (int i = 0; i < limit; i++) {
            builder.field(csvHeaders[i].trim(), values[i].trim());
        }

        if (limit > 0 && !values[0].isBlank()) {
            builder.id(values[0].trim());
        }

        return builder.build();
    }

    private Record parseJsonl(String line, long lineNum) throws Exception {
        Map<String, String> fields = objectMapper.readValue(line, new TypeReference<Map<String, String>>() {});

        String id = fields.getOrDefault("id", String.valueOf(lineNum));

        return Record.builder()
                .id(id)
                .fields(fields)
                .sourceFormat("JSONL")
                .build();
    }

    private Record parseFixedWidth(String line, long lineNum) {
        Record.Builder builder = Record.builder()
                .id(String.valueOf(lineNum))
                .sourceFormat("FIXED_WIDTH");

        for (FixedWidthColumn col : fixedWidthColumns) {
            int end = Math.min(col.end(), line.length());
            if (col.start() < line.length()) {
                String value = line.substring(col.start(), end).trim();
                builder.field(col.name(), value);
            } else {
                builder.field(col.name(), "");
            }
        }

        if (!fixedWidthColumns.isEmpty()) {
            int end = Math.min(fixedWidthColumns.get(0).end(), line.length());
            String firstVal = line.substring(fixedWidthColumns.get(0).start(), end).trim();
            if (!firstVal.isBlank()) {
                builder.id(firstVal);
            }
        }

        return builder.build();
    }
}
