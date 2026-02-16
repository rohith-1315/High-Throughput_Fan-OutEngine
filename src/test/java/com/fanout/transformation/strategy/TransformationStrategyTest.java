package com.fanout.transformation.strategy;

import com.fanout.core.model.Record;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class TransformationStrategyTest {

    private Record sampleRecord;

    @BeforeEach
    void setUp() {
        sampleRecord = Record.builder()
                .id("42")
                .field("name", "John Doe")
                .field("email", "john@example.com")
                .field("timestamp", "2024-01-01T10:00:00Z")
                .field("value", "100.50")
                .sourceFormat("CSV")
                .ingestTimestamp(Instant.parse("2024-01-01T10:00:00Z"))
                .build();
    }

    @Test
    @DisplayName("JSON strategy should produce valid JSON with all fields")
    void jsonTransformShouldProduceValidJson() throws Exception {
        JsonTransformationStrategy strategy = new JsonTransformationStrategy();
        byte[] result = strategy.transform(sampleRecord);

        assertNotNull(result);
        assertTrue(result.length > 0);

        String json = new String(result, StandardCharsets.UTF_8);
        ObjectMapper mapper = new ObjectMapper();
        Map<?, ?> parsed = mapper.readValue(json, Map.class);

        assertEquals("42", parsed.get("id"));
        assertNotNull(parsed.get("fields"));
        assertEquals("JSON", strategy.getFormatName());
    }

    @Test
    @DisplayName("JSON strategy should include all record fields in output")
    void jsonTransformShouldIncludeAllFields() throws Exception {
        JsonTransformationStrategy strategy = new JsonTransformationStrategy();
        byte[] result = strategy.transform(sampleRecord);
        String json = new String(result, StandardCharsets.UTF_8);

        assertTrue(json.contains("John Doe"));
        assertTrue(json.contains("john@example.com"));
        assertTrue(json.contains("100.50"));
    }

    @Test
    @DisplayName("Protobuf strategy should produce non-empty binary output")
    void protobufTransformShouldProduceBinaryOutput() {
        ProtobufTransformationStrategy strategy = new ProtobufTransformationStrategy();
        byte[] result = strategy.transform(sampleRecord);

        assertNotNull(result);
        assertTrue(result.length > 0);
        assertEquals("PROTOBUF", strategy.getFormatName());
    }

    @Test
    @DisplayName("Protobuf strategy should produce consistent output for same input")
    void protobufTransformShouldBeConsistent() {
        ProtobufTransformationStrategy strategy = new ProtobufTransformationStrategy();
        byte[] result1 = strategy.transform(sampleRecord);
        byte[] result2 = strategy.transform(sampleRecord);

        assertArrayEquals(result1, result2);
    }

    @Test
    @DisplayName("XML strategy should produce valid XML with record elements")
    void xmlTransformShouldProduceValidXml() {
        XmlTransformationStrategy strategy = new XmlTransformationStrategy();
        byte[] result = strategy.transform(sampleRecord);

        assertNotNull(result);
        String xml = new String(result, StandardCharsets.UTF_8);

        assertTrue(xml.startsWith("<?xml version=\"1.0\""));
        assertTrue(xml.contains("<record>"));
        assertTrue(xml.contains("<id>42</id>"));
        assertTrue(xml.contains("</record>"));
        assertEquals("XML", strategy.getFormatName());
    }

    @Test
    @DisplayName("XML strategy should escape special characters")
    void xmlTransformShouldEscapeSpecialChars() {
        Record recordWithSpecialChars = Record.builder()
                .id("1")
                .field("data", "Tom & Jerry <friends>")
                .sourceFormat("CSV")
                .build();

        XmlTransformationStrategy strategy = new XmlTransformationStrategy();
        byte[] result = strategy.transform(recordWithSpecialChars);
        String xml = new String(result, StandardCharsets.UTF_8);

        assertTrue(xml.contains("&amp;"));
        assertTrue(xml.contains("&lt;friends&gt;"));
        assertFalse(xml.contains("Tom & Jerry <friends>"));
    }

    @Test
    @DisplayName("Avro strategy should produce non-empty binary output")
    void avroTransformShouldProduceBinaryOutput() {
        AvroTransformationStrategy strategy = new AvroTransformationStrategy();
        byte[] result = strategy.transform(sampleRecord);

        assertNotNull(result);
        assertTrue(result.length > 0);
        assertEquals("AVRO", strategy.getFormatName());
    }

    @Test
    @DisplayName("Avro strategy should produce consistent output for same input")
    void avroTransformShouldBeConsistent() {
        AvroTransformationStrategy strategy = new AvroTransformationStrategy();
        byte[] result1 = strategy.transform(sampleRecord);
        byte[] result2 = strategy.transform(sampleRecord);

        assertArrayEquals(result1, result2);
    }

    @Test
    @DisplayName("All strategies should handle record with empty fields")
    void strategiesShouldHandleEmptyFields() {
        Record emptyRecord = Record.builder()
                .id("0")
                .sourceFormat("CSV")
                .build();

        assertDoesNotThrow(() -> new JsonTransformationStrategy().transform(emptyRecord));
        assertDoesNotThrow(() -> new ProtobufTransformationStrategy().transform(emptyRecord));
        assertDoesNotThrow(() -> new XmlTransformationStrategy().transform(emptyRecord));
        assertDoesNotThrow(() -> new AvroTransformationStrategy().transform(emptyRecord));
    }

    @Test
    @DisplayName("All strategies should handle record with many fields")
    void strategiesShouldHandleManyFields() {
        Record.Builder builder = Record.builder().id("multi").sourceFormat("CSV");
        for (int i = 0; i < 100; i++) {
            builder.field("field_" + i, "value_" + i);
        }
        Record largeRecord = builder.build();

        assertDoesNotThrow(() -> new JsonTransformationStrategy().transform(largeRecord));
        assertDoesNotThrow(() -> new ProtobufTransformationStrategy().transform(largeRecord));
        assertDoesNotThrow(() -> new XmlTransformationStrategy().transform(largeRecord));
        assertDoesNotThrow(() -> new AvroTransformationStrategy().transform(largeRecord));
    }
}
