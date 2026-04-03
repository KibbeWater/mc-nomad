package dev.mcnomad.velocity;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.velocitypowered.api.proxy.ProxyServer;
import org.slf4j.Logger;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/**
 * TCP listener that accepts commands from the mc-nomad coordinator.
 * Protocol: length-prefixed JSON (4-byte big-endian length + JSON payload).
 */
public class CoordinatorLink {

    private final ProxyServer proxy;
    private final Logger logger;
    private final ServerSwitcher switcher;
    private final int port;
    private final Gson gson = new Gson();
    private volatile boolean running = false;
    private ServerSocket serverSocket;
    private Thread listenerThread;

    public CoordinatorLink(ProxyServer proxy, Logger logger, ServerSwitcher switcher, int port) {
        this.proxy = proxy;
        this.logger = logger;
        this.switcher = switcher;
        this.port = port;
    }

    public void start() {
        running = true;
        listenerThread = new Thread(this::listen, "nomad-coordinator-link");
        listenerThread.setDaemon(true);
        listenerThread.start();
    }

    public void stop() {
        running = false;
        try {
            if (serverSocket != null && !serverSocket.isClosed()) {
                serverSocket.close();
            }
        } catch (IOException e) {
            logger.warn("Error closing coordinator link socket", e);
        }
    }

    private void listen() {
        try {
            serverSocket = new ServerSocket(port);
            logger.info("Coordinator link listening on port {}", port);

            while (running) {
                try {
                    Socket client = serverSocket.accept();
                    handleClient(client);
                } catch (IOException e) {
                    if (running) {
                        logger.warn("Error accepting coordinator connection", e);
                    }
                }
            }
        } catch (IOException e) {
            logger.error("Failed to start coordinator link on port {}", port, e);
        }
    }

    private void handleClient(Socket client) {
        try (client) {
            DataInputStream in = new DataInputStream(client.getInputStream());
            DataOutputStream out = new DataOutputStream(client.getOutputStream());

            // Read length-prefixed JSON
            int length = in.readInt();
            byte[] data = new byte[length];
            in.readFully(data);
            String json = new String(data, StandardCharsets.UTF_8);

            logger.debug("Received command: {}", json);

            JsonObject command = gson.fromJson(json, JsonObject.class);
            JsonObject response = processCommand(command);

            // Write length-prefixed response
            byte[] responseBytes = gson.toJson(response).getBytes(StandardCharsets.UTF_8);
            out.writeInt(responseBytes.length);
            out.write(responseBytes);
            out.flush();

        } catch (IOException e) {
            logger.warn("Error handling coordinator command", e);
        }
    }

    private JsonObject processCommand(JsonObject command) {
        String type = command.get("type").getAsString();
        JsonObject response = new JsonObject();

        switch (type) {
            case "SET_ACTIVE" -> {
                String backend = command.get("backend").getAsString();
                switcher.setActiveBackend(backend);
                response.addProperty("type", "OK");
            }
            case "SET_STATUS" -> {
                String statusStr = command.get("status").getAsString();
                ServerSwitcher.ProxyStatus proxyStatus = switch (statusStr.toLowerCase()) {
                    case "online" -> ServerSwitcher.ProxyStatus.ONLINE;
                    case "migrating" -> ServerSwitcher.ProxyStatus.MIGRATING;
                    case "offline" -> ServerSwitcher.ProxyStatus.OFFLINE;
                    case "unstable" -> ServerSwitcher.ProxyStatus.UNSTABLE;
                    default -> ServerSwitcher.ProxyStatus.ONLINE;
                };
                switcher.setStatus(proxyStatus);
                response.addProperty("type", "OK");
            }
            case "GET_STATUS" -> {
                response.addProperty("type", "STATUS");
                response.addProperty("active_backend", switcher.getActiveBackend());
                response.addProperty("player_count", switcher.getPlayerCount());
                response.addProperty("status", switcher.getStatus().name().toLowerCase());
            }
            case "GET_PLAYERS" -> {
                response.addProperty("type", "STATUS");
                response.addProperty("active_backend", switcher.getActiveBackend());
                response.addProperty("player_count", switcher.getPlayerCount());
                response.addProperty("status", switcher.getStatus().name().toLowerCase());
            }
            default -> {
                response.addProperty("type", "ERROR");
                response.addProperty("message", "Unknown command: " + type);
            }
        }

        return response;
    }
}
