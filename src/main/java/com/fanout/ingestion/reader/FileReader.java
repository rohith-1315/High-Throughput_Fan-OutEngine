package com.fanout.ingestion.reader;

import java.io.IOException;
import java.util.stream.Stream;

public interface FileReader extends AutoCloseable {

    Stream<String> readLines(String filePath) throws IOException;

    String getSupportedFormat();
}
