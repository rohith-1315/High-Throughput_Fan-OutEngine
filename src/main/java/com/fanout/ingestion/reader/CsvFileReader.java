package com.fanout.ingestion.reader;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

public class CsvFileReader implements FileReader {

    private static final Logger log = LoggerFactory.getLogger(CsvFileReader.class);

    private BufferedReader bufferedReader;

    @Override
    public Stream<String> readLines(String filePath) throws IOException {
        log.info("Opening CSV file for streaming: {}", filePath);
        Path path = Path.of(filePath);
        if (!Files.exists(path)) {
            throw new IOException("File not found: " + filePath);
        }

        bufferedReader = Files.newBufferedReader(path, StandardCharsets.UTF_8);

        return bufferedReader.lines().skip(1);
    }

    @Override
    public String getSupportedFormat() {
        return "CSV";
    }

    @Override
    public void close() throws Exception {
        if (bufferedReader != null) {
            log.debug("Closing CSV file reader");
            bufferedReader.close();
        }
    }
}
