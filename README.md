# Kafka Clone

A lightweight, feature-rich message broker implementation written in pure Java 17, inspired by Apache Kafka's architecture. This project implements core distributed systems concepts including log-structured storage, in-memory indexing, and consumer group management.

## Features

### Core Storage Layer
- **MemTables**: In-memory write-ahead logs with configurable flush thresholds
- **SSTables** (Sorted String Tables): Immutable, sorted disk-based segment files for persistent storage
- **Bloom Filters**: Fast membership testing to avoid unnecessary disk I/O during reads
- **Log Compaction**: Automatic cleanup and compaction of old segments

### Message Broker Capabilities
- **Consumer Groups**: Independently managed consumer groups with offset tracking
- **Partition Support**: Multi-partition topics for scalability and parallelism
- **Offset Management**: Per-consumer offset persistence and replay capability
- **Batch Writes**: Efficient batching of messages before flush to disk

### API & Networking
- **Producer API**: Send messages to topics with optional partitioning strategy
- **Consumer API**: Pull-based consumption with offset tracking
- **Server Architecture**: TCP-based broker supporting concurrent clients
- **Clean Shutdown**: Graceful shutdown with flush-to-disk guarantees

## Architecture

```
┌─────────────────────────────────────────────┐
│         Producer / Consumer Clients         │
└────────────────┬────────────────────────────┘
                 │
        ┌────────▼────────┐
        │  Broker Server  │
        │  (Port 9092)    │
        └────────┬────────┘
                 │
    ┌────────────┼────────────┐
    │            │            │
┌───▼──┐    ┌───▼──┐    ┌───▼──┐
│Topic │    │Topic │    │Topic │
│  1   │    │  2   │    │  3   │
└──┬───┘    └──┬───┘    └──┬───┘
   │           │           │
   ├─ Partition 0          │
   ├─ Partition 1      ┌───▼───────┐
   └─ Partition 2      │ Partition │
                       │    0      │
   ┌─────────────┐     └───┬───────┘
   │  MemTable   │         │
   │  (in-mem)   │    ┌────▼─────┐
   └──────┬──────┘    │ SSTables  │
          │           │ (on-disk) │
          │           └───────────┘
     ┌────▼─────────┐
     │  Offset Idx  │
     │  (Tracking)  │
     └──────────────┘
```

## Building & Running

### Prerequisites
- Java 17+
- Maven 3.6+

### Build
```bash
mvn clean package
```

### Run Broker Server
```bash
java -cp target/kafka-clone-1.0.0-jar-with-dependencies.jar \
  com.kafkaclone.KafkaBroker --port 9092 --data-dir ./data
```

### Command-Line Options
- `--port PORT`: Port to listen on (default: 9092)
- `--data-dir DIR`: Directory for persistent storage (default: ./kafka-data)
- `--memtable-size MB`: Max size of in-memory MemTable before flush (default: 10MB)
- `--bloom-filter-bits`: Bits per key in Bloom Filters (default: 10)

## Usage Examples

### Producer - Send Messages
```java
KafkaProducer producer = new KafkaProducer("localhost", 9092);

// Send a message to topic "events" with key-based partitioning
ProducerRecord record = new ProducerRecord("events", "user-123", "Login event");
producer.send(record);

// Batch send with callback
List<ProducerRecord> batch = List.of(
    new ProducerRecord("events", "user-456", "Logout event"),
    new ProducerRecord("events", "user-789", "Purchase event")
);
producer.sendBatch(batch, (metadata, exception) -> {
    if (exception == null) {
        System.out.println("Message sent to partition: " + metadata.partition());
    }
});

producer.close();
```

### Consumer - Read Messages
```java
KafkaConsumer consumer = new KafkaConsumer("localhost", 9092);

// Subscribe to topic with consumer group
consumer.subscribe("events", "analytics-group");

// Poll for new messages (non-blocking)
List<ConsumerRecord> records = consumer.poll(Duration.ofSeconds(1), 100);
for (ConsumerRecord record : records) {
    System.out.println("Topic: " + record.topic());
    System.out.println("Partition: " + record.partition());
    System.out.println("Offset: " + record.offset());
    System.out.println("Key: " + record.key());
    System.out.println("Value: " + record.value());
}

// Commit offsets after processing
consumer.commitSync();

consumer.close();
```

### Consumer Group Management
```java
// Multiple consumers in same group automatically balance partitions
consumer1.subscribe("events", "analytics-group");  // Gets partitions 0, 1
consumer2.subscribe("events", "analytics-group");  // Gets partitions 2, 3

// Seek to specific offset (replay)
consumer.seek("events", 0, 1000L);

// Get current lag
long lag = consumer.getLag("events", 0);
```

## Data Format & Storage

### Record Format (MemTable/SSTables)
```
┌──────────────────────────────────────────┐
│ Offset (8 bytes)                         │
├──────────────────────────────────────────┤
│ Timestamp (8 bytes)                      │
├──────────────────────────────────────────┤
│ Key Length (4 bytes)                     │
├──────────────────────────────────────────┤
│ Key (variable)                           │
├──────────────────────────────────────────┤
│ Value Length (4 bytes)                   │
├──────────────────────────────────────────┤
│ Value (variable)                         │
├──────────────────────────────────────────┤
│ CRC Checksum (4 bytes)                   │
└──────────────────────────────────────────┘
```

### SSTable Index
```
offset.idx    # Sparse index of offsets (e.g., every 1000 records)
topic-partition-000001.log    # Actual log segment
```

## Configuration

Create `kafka-clone.properties`:
```properties
# Server
broker.id=0
listener.security.protocol.map=PLAINTEXT:PLAINTEXT
listeners=PLAINTEXT://0.0.0.0:9092

# Storage
log.dir=/var/kafka-clone/data
log.segment.bytes=104857600
log.retention.hours=168

# Memory
memtable.flush.interval.ms=30000
memtable.size.mb=64

# Bloom Filters
bloom.filter.false.positive.rate=0.01

# Consumer Groups
group.offset.retention.ms=604800000
```

## API Reference

### Producer API
```java
// Configuration
KafkaProducer(String host, int port)
KafkaProducer(String host, int port, ProducerConfig config)

// Methods
void send(ProducerRecord record) throws IOException
void sendBatch(List<ProducerRecord> records) throws IOException
void send(ProducerRecord record, Callback callback)
void close()
void flush() throws IOException
```

### Consumer API
```java
// Configuration
KafkaConsumer(String host, int port)
KafkaConsumer(String host, int port, ConsumerConfig config)

// Methods
void subscribe(String topic, String groupId)
List<ConsumerRecord> poll(Duration timeout, int maxRecords)
void commitSync() throws IOException
void seek(String topic, int partition, long offset)
long getLag(String topic, int partition)
void close()
```

## Performance Characteristics

| Operation | Complexity | Notes |
|-----------|-----------|-------|
| Write to MemTable | O(log n) | Red-Black Tree insertion |
| Read (hit MemTable) | O(log n) | BST lookup |
| Read (SSTables) | O(log s * log n) | Binary search + block lookup |
| Bloom Filter check | O(k) | k hash functions (typically 5-10) |
| Flush to disk | O(n) | Sequential write, amortized |
| Consumer group rebalance | O(n) | Partition reassignment |

## Testing

Run unit tests:
```bash
mvn test
```

Run integration tests (requires broker running):
```bash
mvn verify -DskipITs=false
```

### Test Coverage
- MemTable insertion, lookup, and flush
- SSTable construction and range queries
- Bloom Filter false positive rates
- Producer/Consumer round-trip
- Consumer group rebalancing
- Offset management and replay
- Concurrent producer/consumer scenarios

## Known Limitations

- **Single-broker only**: No inter-broker replication or clustering
- **In-process**: No remote deployment capabilities
- **String keys/values**: No serialization framework (serialize manually if needed)
- **No compression**: Messages stored uncompressed
- **No SSL/TLS**: PLAINTEXT protocol only
- **Limited monitoring**: No JMX metrics

## Future Enhancements

- [ ] Multi-broker clustering with Raft consensus
- [ ] Compression support (gzip, snappy, LZ4)
- [ ] Schema registry integration
- [ ] Exactly-once semantics for consumers
- [ ] Message deduplication
- [ ] Interactive CLI client
- [ ] Prometheus metrics export
- [ ] Transaction support

## Project Structure

```
kafka-clone/
├── src/main/java/com/kafkaclone/
│   ├── broker/
│   │   ├── KafkaBroker.java
│   │   ├── BrokerConfig.java
│   │   └── RequestHandler.java
│   ├── storage/
│   │   ├── MemTable.java
│   │   ├── SSTable.java
│   │   ├── LogSegment.java
│   │   └── OffsetIndex.java
│   ├── datastructures/
│   │   ├── BloomFilter.java
│   │   └── SkipList.java
│   ├── protocol/
│   │   ├── ProducerRecord.java
│   │   ├── ConsumerRecord.java
│   │   └── Message.java
│   ├── client/
│   │   ├── KafkaProducer.java
│   │   └── KafkaConsumer.java
│   └── utils/
│       ├── CRC32Checksum.java
│       └── ByteUtils.java
├── src/test/java/com/kafkaclone/
│   ├── storage/
│   ├── client/
│   └── integration/
├── pom.xml
└── README.md
```

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit changes (`git commit -m 'Add amazing feature'`)
4. Push to branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## License

MIT License - see LICENSE file for details

## References

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Designing Data-Intensive Applications](https://dataintensive.info/) by Martin Kleppmann
- [The Kafka Papers](https://kafka.apache.org/documentation/#design)
- [LSM Trees for Database Engines](https://en.wikipedia.org/wiki/Log-structured_merge-tree)

## Authors

Built as a comprehensive systems engineering project exploring distributed message brokers and persistent data structures in Java.

---

**Status**: Production-ready for educational purposes. Not recommended for production workloads without clustering and replication features.
