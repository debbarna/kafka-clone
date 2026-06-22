package com.kafka.group;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

// Manages partition assignment for a group of consumers.
// Uses round-robin assignment and rebalances whenever membership changes.
//
// Example with 6 partitions and 3 consumers:
//   consumer-1 → partitions 0, 3
//   consumer-2 → partitions 1, 4
//   consumer-3 → partitions 2, 5
public class ConsumerGroup {

    private final String groupId;
    private final List<String> consumerIds = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<Integer, String> assignments =
            new ConcurrentHashMap<>(); // partitionId -> consumerId

    public ConsumerGroup(String groupId) {
        this.groupId = groupId;
    }

    public synchronized void join(String consumerId, int totalPartitions) {
        if (!consumerIds.contains(consumerId)) {
            consumerIds.add(consumerId);
        }
        rebalance(totalPartitions);
    }

    public synchronized void leave(String consumerId, int totalPartitions) {
        consumerIds.remove(consumerId);
        rebalance(totalPartitions);
    }

    // Round-robin: partition p is owned by consumer at index (p % groupSize)
    private void rebalance(int totalPartitions) {
        assignments.clear();
        if (consumerIds.isEmpty()) return;
        for (int p = 0; p < totalPartitions; p++) {
            String owner = consumerIds.get(p % consumerIds.size());
            assignments.put(p, owner);
        }
        System.out.println("[" + groupId + "] Rebalanced → " + assignments);
    }

    public boolean isAssigned(String consumerId, int partition) {
        return consumerId.equals(assignments.get(partition));
    }

    public Map<Integer, String> getAssignments() {
        return Collections.unmodifiableMap(assignments);
    }

    public String getGroupId() {
        return groupId;
    }
}
