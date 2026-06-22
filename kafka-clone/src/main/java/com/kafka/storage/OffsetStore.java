package com.kafka.storage;

import java.util.concurrent.ConcurrentHashMap;

// Tracks per-consumer read position across topic-partitions.
// consumerId -> "topic-partition" -> nextOffset
public class OffsetStore {

    private final ConcurrentHashMap<String, ConcurrentHashMap<String, Long>> offsets =
            new ConcurrentHashMap<>();

    public void commit(String consumerId, String topic, int partition, long offset) {
        offsets.computeIfAbsent(consumerId, k -> new ConcurrentHashMap<>())
               .put(key(topic, partition), offset);
    }

    public long get(String consumerId, String topic, int partition) {
        return offsets
                .getOrDefault(consumerId, new ConcurrentHashMap<>())
                .getOrDefault(key(topic, partition), 0L);
    }

    private String key(String topic, int partition) {
        return topic + "-" + partition;
    }
}
