package com.fanout.core.model;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

public final class Record {

    private final String id;
    private final Map<String, String> fields;
    private final Instant ingestTimestamp;
    private final String sourceFormat;

    private Record(Builder builder) {
        this.id = Objects.requireNonNull(builder.id, "Record id must not be null");
        this.fields = Collections.unmodifiableMap(new LinkedHashMap<>(builder.fields));
        this.ingestTimestamp = builder.ingestTimestamp != null ? builder.ingestTimestamp : Instant.now();
        this.sourceFormat = builder.sourceFormat;
    }

    public String getId() {
        return id;
    }

    public Map<String, String> getFields() {
        return fields;
    }

    public String getField(String key) {
        return fields.get(key);
    }

    public Instant getIngestTimestamp() {
        return ingestTimestamp;
    }

    public String getSourceFormat() {
        return sourceFormat;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Record record = (Record) o;
        return Objects.equals(id, record.id) && Objects.equals(fields, record.fields);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, fields);
    }

    @Override
    public String toString() {
        return "Record{id='" + id + "', fields=" + fields.size() + ", source=" + sourceFormat + "}";
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String id;
        private final Map<String, String> fields = new LinkedHashMap<>();
        private Instant ingestTimestamp;
        private String sourceFormat;

        private Builder() {}

        public Builder id(String id) {
            this.id = id;
            return this;
        }

        public Builder field(String key, String value) {
            this.fields.put(key, value);
            return this;
        }

        public Builder fields(Map<String, String> fields) {
            this.fields.putAll(fields);
            return this;
        }

        public Builder ingestTimestamp(Instant ingestTimestamp) {
            this.ingestTimestamp = ingestTimestamp;
            return this;
        }

        public Builder sourceFormat(String sourceFormat) {
            this.sourceFormat = sourceFormat;
            return this;
        }

        public Record build() {
            return new Record(this);
        }
    }
}
