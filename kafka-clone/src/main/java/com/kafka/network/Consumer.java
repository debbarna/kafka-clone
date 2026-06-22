package com.kafka.network;

import java.io.*;
import java.net.Socket;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

// TCP client that polls messages from the broker.
public class Consumer {

    private final String consumerId;
    private final Socket socket;
    private final PrintWriter out;
    private final BufferedReader in;

    public Consumer(String consumerId, String host, int port) throws IOException {
        this.consumerId = consumerId;
        this.socket     = new Socket(host, port);
        this.out        = new PrintWriter(socket.getOutputStream(), true);
        this.in         = new BufferedReader(
                new InputStreamReader(socket.getInputStream()));
    }

    // Returns a list of "offset:payload" strings for each message received
    public List<String> poll(String topic, int partition, int maxMessages)
            throws IOException {
        out.println("CONSUME " + consumerId + " " + topic
                + " " + partition + " " + maxMessages);
        String response = in.readLine();
        if (response == null || response.equals("EMPTY")) {
            return Collections.emptyList();
        }
        // Response format: "MSGS 0:hello 1:world"
        String[] parts = response.split(" ");
        return Arrays.asList(parts).subList(1, parts.length);
    }

    public String getConsumerId() {
        return consumerId;
    }

    public void close() throws IOException {
        socket.close();
    }
}
