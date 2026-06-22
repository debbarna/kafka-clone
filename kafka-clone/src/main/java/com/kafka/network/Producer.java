package com.kafka.network;

import java.io.*;
import java.net.Socket;

// TCP client that publishes messages to the broker.
public class Producer {

    private final Socket socket;
    private final PrintWriter out;
    private final BufferedReader in;

    public Producer(String host, int port) throws IOException {
        this.socket = new Socket(host, port);
        this.out    = new PrintWriter(socket.getOutputStream(), true);
        this.in     = new BufferedReader(
                new InputStreamReader(socket.getInputStream()));
    }

    // Returns the offset assigned to the published message
    public long publish(String topic, int partition, String message)
            throws IOException {
        out.println("PUBLISH " + topic + " " + partition + " " + message);
        String response = in.readLine();
        if (response != null && response.startsWith("OK")) {
            return Long.parseLong(response.split("=")[1]);
        }
        throw new RuntimeException("Publish failed: " + response);
    }

    public void close() throws IOException {
        socket.close();
    }
}
