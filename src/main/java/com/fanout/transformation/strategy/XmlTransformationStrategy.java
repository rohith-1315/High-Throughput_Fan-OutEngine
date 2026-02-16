package com.fanout.transformation.strategy;

import com.fanout.core.model.Record;

import java.nio.charset.StandardCharsets;
import java.util.Map;

public class XmlTransformationStrategy implements TransformationStrategy {

    @Override
    public byte[] transform(Record source) throws TransformationException {
        try {
            StringBuilder xml = new StringBuilder(512);
            xml.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
            xml.append("<record>\n");
            xml.append("  <id>").append(escapeXml(source.getId())).append("</id>\n");
            xml.append("  <sourceFormat>").append(escapeXml(source.getSourceFormat())).append("</sourceFormat>\n");
            xml.append("  <ingestTimestamp>").append(source.getIngestTimestamp().toString()).append("</ingestTimestamp>\n");
            xml.append("  <fields>\n");

            for (Map.Entry<String, String> entry : source.getFields().entrySet()) {
                String safeKey = sanitizeXmlTag(entry.getKey());
                xml.append("    <").append(safeKey).append(">");
                xml.append(escapeXml(entry.getValue()));
                xml.append("</").append(safeKey).append(">\n");
            }

            xml.append("  </fields>\n");
            xml.append("</record>");

            return xml.toString().getBytes(StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new TransformationException("Failed to transform record " + source.getId() + " to XML", e);
        }
    }

    private String escapeXml(String value) {
        if (value == null) return "";
        return value
                .replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;")
                .replace("'", "&apos;");
    }

    private String sanitizeXmlTag(String tag) {

        String sanitized = tag.replaceAll("[^a-zA-Z0-9_]", "_");
        if (sanitized.isEmpty() || Character.isDigit(sanitized.charAt(0))) {
            sanitized = "_" + sanitized;
        }
        return sanitized;
    }

    @Override
    public String getFormatName() {
        return "XML";
    }
}
