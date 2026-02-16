package com.fanout.transformation.strategy;

import com.fanout.core.model.Record;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;

import java.io.ByteArrayOutputStream;
import java.util.Map;

public class AvroTransformationStrategy implements TransformationStrategy {

    private static final String SCHEMA_TEMPLATE = """
            {
              "type": "record",
              "name": "FanoutRecord",
              "namespace": "com.fanout",
              "fields": [
                {"name": "id", "type": "string"},
                {"name": "sourceFormat", "type": ["null", "string"], "default": null},
                {"name": "ingestTimestamp", "type": "string"},
                {"name": "data", "type": {"type": "map", "values": "string"}}
              ]
            }
            """;

    private final Schema schema;
    private final GenericDatumWriter<GenericRecord> writer;

    public AvroTransformationStrategy() {
        this.schema = new Schema.Parser().parse(SCHEMA_TEMPLATE);
        this.writer = new GenericDatumWriter<>(schema);
    }

    @Override
    public byte[] transform(Record source) throws TransformationException {
        try {
            GenericRecord avroRecord = new GenericData.Record(schema);
            avroRecord.put("id", source.getId());
            avroRecord.put("sourceFormat", source.getSourceFormat());
            avroRecord.put("ingestTimestamp", source.getIngestTimestamp().toString());

            Map<String, String> fields = source.getFields();
            avroRecord.put("data", new java.util.HashMap<>(fields));

            ByteArrayOutputStream baos = new ByteArrayOutputStream(256);
            BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(baos, null);
            writer.write(avroRecord, encoder);
            encoder.flush();

            return baos.toByteArray();
        } catch (Exception e) {
            throw new TransformationException("Failed to transform record " + source.getId() + " to Avro", e);
        }
    }

    @Override
    public String getFormatName() {
        return "AVRO";
    }
}
