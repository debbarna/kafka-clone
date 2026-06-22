package com.kafka.broker;

import com.kafka.model.Message;
import com.kafka.model.Topic;
import com.kafka.storage.OffsetStore;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

public class Broker {

    private final ConcurrentHashMap<String, Topic> topics = new ConcurrentHashMap<>();
    private final OffsetStore offsetStore = new OffsetStore();

    public void createTopic(String name, int numPartitions) {
        topics.putIfAbsent(name, new Topic(name, numPartitions));
        System.out.println("Topic created: " + name + "  partitions=" + numPartitions);
    }

    // Publish to a specific partition by id
    public long publish(String topicName, byte[] payload, int partitionId) {
        return getTopic(topicName).getPartition(partitionId).append(payload);
    }

    // Publish using a message key — same key always hits same partition
    public long publishWithKey(String topicName, String key, byte[] payload) {
        return getTopic(topicName).getPartitionByKey(key).append(payload);
    }

    // Consume up to maxMessages from where this consumer left off
    public List<Message> consume(String consumerId, String topicName,
                                  int partitionId, int maxMessages) {
        long fromOffset = offsetStore.get(consumerId, topicName, partitionId);

        List<Message> all = getTopic(topicName)
                .getPartition(partitionId)
                .read(fromOffset);

        List<Message> batch = all.stream()
                .limit(maxMessages)
                .collect(Collectors.toList());

        if (!batch.isEmpty()) {
            long nextOffset = batch.get(batch.size() - 1).getOffset() + 1;
            offsetStore.commit(consumerId, topicName, partitionId, nextOffset);
        }

        return batch;
    }

    private Topic getTopic(String name) {
        Topic t = topics.get(name);
        if (t == null) throw new RuntimeException("Unknown topic: " + name);
        return t;
    }

    public ConcurrentHashMap<String, Topic> getTopics() {
        return topics;
    }
}
