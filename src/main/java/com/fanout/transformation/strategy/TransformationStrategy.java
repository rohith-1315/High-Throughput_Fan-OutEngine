package com.fanout.transformation.strategy;

import com.fanout.core.model.Record;

public interface TransformationStrategy {

    byte[] transform(Record source) throws TransformationException;

    String getFormatName();
}
