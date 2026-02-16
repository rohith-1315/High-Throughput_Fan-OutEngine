package com.fanout.ingestion.reader;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

public class JsonlFileReader implements FileReader {

    private static final Logger log = LoggerFactory.getLogger(JsonlFileReader.class);

    private BufferedReader bufferedReader;

    @Override
    public Stream<String> readLines(String filePath) throws IOException {
        log.info("Opening JSONL file for streaming: {}", filePath);
        Path path = Path.of(filePath);
        if (!Files.exists(path)) {
            throw new IOException("File not found: " + filePath);
        }

        bufferedReader = Files.newBufferedReader(path, StandardCharsets.UTF_8);

        return bufferedReader.lines()
                .filter(line -> !line.isBlank());
    }

    @Override
    public String getSupportedFormat() {
        return "JSONL";
    }

    @Override
    public void close() throws Exception {
        if (bufferedReader != null) {
            log.debug("Closing JSONL file reader");
            bufferedReader.close();
        }
    }
}
