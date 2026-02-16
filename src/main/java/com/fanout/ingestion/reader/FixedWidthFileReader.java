package com.fanout.ingestion.reader;

import com.fanout.core.config.ApplicationConfig.FixedWidthColumn;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

public class FixedWidthFileReader implements FileReader {

    private static final Logger log = LoggerFactory.getLogger(FixedWidthFileReader.class);

    private final List<FixedWidthColumn> columnDefinitions;
    private BufferedReader bufferedReader;

    public FixedWidthFileReader(List<FixedWidthColumn> columnDefinitions) {
        this.columnDefinitions = columnDefinitions;
    }

    @Override
    public Stream<String> readLines(String filePath) throws IOException {
        log.info("Opening fixed-width file for streaming: {} (columns: {})", filePath, columnDefinitions.size());
        Path path = Path.of(filePath);
        if (!Files.exists(path)) {
            throw new IOException("File not found: " + filePath);
        }

        bufferedReader = Files.newBufferedReader(path, StandardCharsets.UTF_8);

        return bufferedReader.lines()
                .filter(line -> !line.isBlank());
    }

    public List<FixedWidthColumn> getColumnDefinitions() {
        return columnDefinitions;
    }

    @Override
    public String getSupportedFormat() {
        return "FIXED_WIDTH";
    }

    @Override
    public void close() throws Exception {
        if (bufferedReader != null) {
            log.debug("Closing fixed-width file reader");
            bufferedReader.close();
        }
    }
}
