package com.kafka.storage;

import com.kafka.model.Message;

import java.io.IOException;
import java.nio.file.*;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

// Append-only log file per partition.
// Each line format: offset|timestamp|base64(payload)
public class PartitionLog {

    private final Path logFile;

    public PartitionLog(String topicName, int partitionId) throws IOException {
        Path dir = Paths.get("logs", topicName);
        Files.createDirectories(dir);
        this.logFile = dir.resolve("partition-" + partitionId + ".log");
    }

    public synchronized void append(Message msg) throws IOException {
        String encoded = Base64.getEncoder().encodeToString(msg.getPayload());
        String line = msg.getOffset() + "|" + msg.getTimestamp() + "|" + encoded + "\n";
        Files.writeString(logFile, line,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND);
    }

    public List<Message> readFrom(long fromOffset) throws IOException {
        if (!Files.exists(logFile)) return Collections.emptyList();
        return Files.lines(logFile)
                .map(this::parseLine)
                .filter(Objects::nonNull)
                .filter(m -> m.getOffset() >= fromOffset)
                .collect(Collectors.toList());
    }

    private Message parseLine(String line) {
        try {
            String[] parts = line.split("\\|", 3);
            long offset = Long.parseLong(parts[0]);
            byte[] payload = Base64.getDecoder().decode(parts[2]);
            return new Message(offset, payload);
        } catch (Exception e) {
            return null;
        }
    }
}
