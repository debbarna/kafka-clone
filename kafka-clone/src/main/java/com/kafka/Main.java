package com.kafka;

import com.kafka.broker.Broker;
import com.kafka.concurrency.AsyncPublisher;
import com.kafka.group.ConsumerGroup;
import com.kafka.network.BrokerServer;

public class Main {

    public static void main(String[] args) throws Exception {

        // 1. Create broker
        Broker broker = new Broker();

        // 2. Create a topic with 6 partitions
        broker.createTopic("orders", 6);

        // 3. Set up async publisher (decouples producers from disk writes)
        AsyncPublisher asyncPublisher = new AsyncPublisher(broker);

        // 4. Set up consumer group — 3 consumers share 6 partitions (2 each)
        ConsumerGroup group = new ConsumerGroup("order-processors");
        group.join("consumer-1", 6);
        group.join("consumer-2", 6);
        group.join("consumer-3", 6);

        // 5. Start TCP broker server on port 9092 (blocks forever)
        BrokerServer server = new BrokerServer(broker, 9092);
        server.start();
    }
}
