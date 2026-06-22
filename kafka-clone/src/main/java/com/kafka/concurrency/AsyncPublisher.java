package com.kafka.concurrency;

import com.kafka.broker.Broker;

import java.util.concurrent.*;

// Decouples producers from disk I/O using a per-partition BlockingQueue.
// Producers call publish() and return immediately (non-blocking).
// A background writer thread per partition drains the queue to the broker.
public class AsyncPublisher {

    private final Broker broker;
    private final ConcurrentHashMap<String, BlockingQueue<PublishTask>> queues =
            new ConcurrentHashMap<>();
    private final ExecutorService writers = Executors.newCachedThreadPool();

    public AsyncPublisher(Broker broker) {
        this.broker = broker;
    }

    // Non-blocking publish — returns immediately after enqueuing
    public void publish(String topic, int partition, byte[] payload) {
        String key = topic + "-" + partition;
        BlockingQueue<PublishTask> queue = queues.computeIfAbsent(key, k -> {
            LinkedBlockingQueue<PublishTask> bq = new LinkedBlockingQueue<>(10_000);
            startWriter(topic, partition, bq);
            return bq;
        });
        boolean accepted = queue.offer(new PublishTask(topic, partition, payload));
        if (!accepted) {
            System.err.println("AsyncPublisher queue full — dropping message for "
                    + topic + "-" + partition);
        }
    }

    // Background thread: blocks on queue.take(), writes to broker when available
    private void startWriter(String topic, int partition,
                              BlockingQueue<PublishTask> queue) {
        writers.submit(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    PublishTask task = queue.take();
                    broker.publish(task.topic(), task.payload(), task.partition());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        });
    }

    public void shutdown() {
        writers.shutdownNow();
    }

    // Immutable task record
    record PublishTask(String topic, int partition, byte[] payload) {}
}
