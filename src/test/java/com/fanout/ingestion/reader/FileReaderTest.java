package com.fanout.ingestion.reader;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class FileReaderTest {

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("CsvFileReader should skip header and return data lines")
    void csvReaderShouldSkipHeader() throws Exception {
        Path csvFile = tempDir.resolve("test.csv");
        Files.writeString(csvFile, """
                id,name,email
                1,Alice,alice@test.com
                2,Bob,bob@test.com
                3,Charlie,charlie@test.com
                """);

        try (CsvFileReader reader = new CsvFileReader()) {
            List<String> lines = reader.readLines(csvFile.toString()).toList();
            assertEquals(3, lines.size());
            assertEquals("1,Alice,alice@test.com", lines.get(0));
            assertEquals("CSV", reader.getSupportedFormat());
        }
    }

    @Test
    @DisplayName("CsvFileReader should handle empty file (header only)")
    void csvReaderShouldHandleHeaderOnly() throws Exception {
        Path csvFile = tempDir.resolve("empty.csv");
        Files.writeString(csvFile, "id,name,email\n");

        try (CsvFileReader reader = new CsvFileReader()) {
            List<String> lines = reader.readLines(csvFile.toString()).toList();
            assertEquals(0, lines.size());
        }
    }

    @Test
    @DisplayName("CsvFileReader should throw on missing file")
    void csvReaderShouldThrowOnMissingFile() {
        CsvFileReader reader = new CsvFileReader();
        assertThrows(IOException.class, () -> reader.readLines("/nonexistent/file.csv"));
    }

    @Test
    @DisplayName("JsonlFileReader should return all non-blank lines")
    void jsonlReaderShouldReturnAllLines() throws Exception {
        Path jsonlFile = tempDir.resolve("test.jsonl");
        Files.writeString(jsonlFile, """
                {"id":"1","name":"Alice"}
                {"id":"2","name":"Bob"}

                {"id":"3","name":"Charlie"}
                """);

        try (JsonlFileReader reader = new JsonlFileReader()) {
            List<String> lines = reader.readLines(jsonlFile.toString()).toList();
            assertEquals(3, lines.size());
            assertEquals("JSONL", reader.getSupportedFormat());
        }
    }

    @Test
    @DisplayName("JsonlFileReader should handle empty file")
    void jsonlReaderShouldHandleEmptyFile() throws Exception {
        Path jsonlFile = tempDir.resolve("empty.jsonl");
        Files.writeString(jsonlFile, "");

        try (JsonlFileReader reader = new JsonlFileReader()) {
            List<String> lines = reader.readLines(jsonlFile.toString()).toList();
            assertEquals(0, lines.size());
        }
    }

    @Test
    @DisplayName("FixedWidthFileReader should return all non-blank lines")
    void fixedWidthReaderShouldReturnLines() throws Exception {
        Path fwFile = tempDir.resolve("test.fw");
        Files.writeString(fwFile, """
                0001      Alice             alice@test.com
                0002      Bob               bob@test.com
                """);

        var columns = List.of(
                new com.fanout.core.config.ApplicationConfig.FixedWidthColumn("id", 0, 10),
                new com.fanout.core.config.ApplicationConfig.FixedWidthColumn("name", 10, 28),
                new com.fanout.core.config.ApplicationConfig.FixedWidthColumn("email", 28, 50)
        );

        try (FixedWidthFileReader reader = new FixedWidthFileReader(columns)) {
            List<String> lines = reader.readLines(fwFile.toString()).toList();
            assertEquals(2, lines.size());
            assertEquals("FIXED_WIDTH", reader.getSupportedFormat());
            assertEquals(3, reader.getColumnDefinitions().size());
        }
    }

    @Test
    @DisplayName("FileReaders should support streaming (lazy evaluation)")
    void fileReadersShouldSupportStreaming() throws Exception {

        Path csvFile = tempDir.resolve("large.csv");
        StringBuilder sb = new StringBuilder("id,data\n");
        for (int i = 0; i < 1000; i++) {
            sb.append(i).append(",data_").append(i).append("\n");
        }
        Files.writeString(csvFile, sb.toString());

        try (CsvFileReader reader = new CsvFileReader()) {
            Stream<String> stream = reader.readLines(csvFile.toString());

            long count = stream.limit(10).count();
            assertEquals(10, count);
        }
    }
}
