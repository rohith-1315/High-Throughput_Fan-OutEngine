package com.fanout.transformation.strategy;

import com.fanout.core.model.Record;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

public class ProtobufTransformationStrategy implements TransformationStrategy {

    private static final int WIRE_TYPE_LENGTH_DELIMITED = 2;

    @Override
    public byte[] transform(Record source) throws TransformationException {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(256);
            DataOutputStream dos = new DataOutputStream(baos);

            writeField(dos, 1, source.getId());

            int fieldNumber = 2;
            for (Map.Entry<String, String> entry : source.getFields().entrySet()) {
                writeField(dos, fieldNumber, entry.getKey());
                fieldNumber++;
                writeField(dos, fieldNumber, entry.getValue());
                fieldNumber++;
            }

            writeField(dos, fieldNumber, source.getIngestTimestamp().toString());

            dos.flush();
            return baos.toByteArray();
        } catch (Exception e) {
            throw new TransformationException("Failed to transform record " + source.getId() + " to Protobuf", e);
        }
    }

    private void writeField(DataOutputStream dos, int fieldNumber, String value) throws Exception {

        int tag = (fieldNumber << 3) | WIRE_TYPE_LENGTH_DELIMITED;
        writeVarint(dos, tag);

        byte[] bytes = value != null ? value.getBytes(StandardCharsets.UTF_8) : new byte[0];
        writeVarint(dos, bytes.length);
        dos.write(bytes);
    }

    private void writeVarint(DataOutputStream dos, int value) throws Exception {
        while ((value & ~0x7F) != 0) {
            dos.writeByte((value & 0x7F) | 0x80);
            value >>>= 7;
        }
        dos.writeByte(value);
    }

    @Override
    public String getFormatName() {
        return "PROTOBUF";
    }
}
