package com.fanout.transformation.strategy;

import com.fanout.core.model.Record;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

public class JsonTransformationStrategy implements TransformationStrategy {

    private static final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    @Override
    public byte[] transform(Record source) throws TransformationException {
        try {
            Map<String, Object> jsonMap = new LinkedHashMap<>();
            jsonMap.put("id", source.getId());
            jsonMap.put("fields", source.getFields());
            jsonMap.put("ingestTimestamp", source.getIngestTimestamp().toString());
            jsonMap.put("sourceFormat", source.getSourceFormat());

            return objectMapper.writeValueAsBytes(jsonMap);
        } catch (Exception e) {
            throw new TransformationException("Failed to transform record " + source.getId() + " to JSON", e);
        }
    }

    @Override
    public String getFormatName() {
        return "JSON";
    }
}
