package com.kafka.model;

public class Message {

    private final long offset;
    private final byte[] payload;
    private final long timestamp;

    public Message(long offset, byte[] payload) {
        this.offset = offset;
        this.payload = payload;
        this.timestamp = System.currentTimeMillis();
    }

    public long getOffset() {
        return offset;
    }

    public byte[] getPayload() {
        return payload;
    }

    public long getTimestamp() {
        return timestamp;
    }

    @Override
    public String toString() {
        return "[offset=" + offset
                + " ts=" + timestamp
                + " payload=" + new String(payload) + "]";
    }
}
