package com.fanout.transformation.factory;

import com.fanout.transformation.strategy.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class TransformationFactory {

    private static final Logger log = LoggerFactory.getLogger(TransformationFactory.class);

    private static final Map<String, TransformationStrategy> cache = new ConcurrentHashMap<>();

    private TransformationFactory() {

    }

    public static TransformationStrategy getStrategy(String format) {
        return cache.computeIfAbsent(format.toUpperCase(), TransformationFactory::createStrategy);
    }

    private static TransformationStrategy createStrategy(String format) {
        log.info("Creating transformation strategy for format: {}", format);
        return switch (format) {
            case "JSON" -> new JsonTransformationStrategy();
            case "PROTOBUF" -> new ProtobufTransformationStrategy();
            case "XML" -> new XmlTransformationStrategy();
            case "AVRO" -> new AvroTransformationStrategy();
            default -> throw new IllegalArgumentException("Unsupported transformation format: " + format);
        };
    }

    public static void clearCache() {
        cache.clear();
    }
}
