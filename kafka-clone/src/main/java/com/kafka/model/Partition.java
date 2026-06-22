package com.kafka.model;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

public class Partition {

    private final int partitionId;
    private final List<Message> messages = new ArrayList<>();
    private long nextOffset = 0;

    public Partition(int partitionId) {
        this.partitionId = partitionId;
    }

    public synchronized long append(byte[] payload) {
        Message msg = new Message(nextOffset++, payload);
        messages.add(msg);
        return msg.getOffset();
    }

    public synchronized List<Message> read(long fromOffset) {
        return messages.stream()
                .filter(m -> m.getOffset() >= fromOffset)
                .collect(Collectors.toList());
    }

    public int getPartitionId() {
        return partitionId;
    }

    public synchronized long size() {
        return nextOffset;
    }
}
