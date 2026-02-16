package com.fanout.distribution.sink;

import com.fanout.core.model.Record;
import com.fanout.core.model.SinkResult;

import java.util.concurrent.CompletableFuture;

public interface Sink extends AutoCloseable {

    CompletableFuture<SinkResult> send(byte[] data, Record original);

    String getSinkType();

    @Override
    void close();
}
