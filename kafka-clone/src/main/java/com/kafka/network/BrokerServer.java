package com.kafka.network;

import com.kafka.broker.Broker;
import com.kafka.model.Message;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

// TCP server that exposes the Broker over a simple text protocol.
//
// Commands (newline-terminated):
//   CREATE_TOPIC <topic> <numPartitions>
//   PUBLISH <topic> <partitionId> <payload>
//   CONSUME <consumerId> <topic> <partitionId> <maxMessages>
//
// Responses:
//   OK                         (CREATE_TOPIC success)
//   OK offset=<n>              (PUBLISH success)
//   MSGS <offset>:<payload> …  (CONSUME — space-separated entries)
//   EMPTY                      (CONSUME — no new messages)
//   ERROR <message>            (any failure)
public class BrokerServer {

    private final Broker broker;
    private final int port;
    private final ExecutorService pool = Executors.newFixedThreadPool(16);

    public BrokerServer(Broker broker, int port) {
        this.broker = broker;
        this.port = port;
    }

    public void start() throws IOException {
        ServerSocket serverSocket = new ServerSocket(port);
        System.out.println("Broker listening on port " + port);
        while (true) {
            Socket client = serverSocket.accept();
            pool.submit(() -> handleClient(client));
        }
    }

    private void handleClient(Socket socket) {
        try (
            BufferedReader in = new BufferedReader(
                    new InputStreamReader(socket.getInputStream()));
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true)
        ) {
            String line;
            while ((line = in.readLine()) != null) {
                out.println(process(line));
            }
        } catch (IOException e) {
            System.err.println("Client disconnected: " + e.getMessage());
        }
    }

    private String process(String cmd) {
        try {
            String[] p = cmd.split(" ", 5);
            switch (p[0]) {
                case "CREATE_TOPIC":
                    broker.createTopic(p[1], Integer.parseInt(p[2]));
                    return "OK";

                case "PUBLISH":
                    long offset = broker.publish(p[1], p[3].getBytes(),
                            Integer.parseInt(p[2]));
                    return "OK offset=" + offset;

                case "CONSUME":
                    List<Message> msgs = broker.consume(
                            p[1], p[2],
                            Integer.parseInt(p[3]),
                            Integer.parseInt(p[4]));
                    if (msgs.isEmpty()) return "EMPTY";
                    StringBuilder sb = new StringBuilder("MSGS");
                    for (Message m : msgs) {
                        sb.append(" ").append(m.getOffset())
                          .append(":").append(new String(m.getPayload()));
                    }
                    return sb.toString();

                default:
                    return "ERROR unknown command: " + p[0];
            }
        } catch (Exception e) {
            return "ERROR " + e.getMessage();
        }
    }
}
