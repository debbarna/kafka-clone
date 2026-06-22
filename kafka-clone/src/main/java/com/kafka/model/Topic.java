package com.kafka.model;

import java.util.ArrayList;
import java.util.List;

public class Topic {

    private final String name;
    private final List<Partition> partitions;

    public Topic(String name, int numPartitions) {
        this.name = name;
        this.partitions = new ArrayList<>();
        for (int i = 0; i < numPartitions; i++) {
            partitions.add(new Partition(i));
        }
    }

    // Round-robin by partition id
    public Partition getPartition(int id) {
        return partitions.get(id % partitions.size());
    }

    // Key-based: same key always routes to same partition
    public Partition getPartitionByKey(String key) {
        int idx = Math.abs(key.hashCode() % partitions.size());
        return partitions.get(idx);
    }

    public String getName() {
        return name;
    }

    public List<Partition> getPartitions() {
        return partitions;
    }

    public int getPartitionCount() {
        return partitions.size();
    }
}
