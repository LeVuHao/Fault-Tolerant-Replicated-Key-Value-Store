package com.phantan.primary;

import com.google.gson.Gson;
import com.phantan.common.KeyValueRecord;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Helper dùng chung cho các test của SV1 (không phải test class, Surefire bỏ qua).
 */
final class TestSupport {

    static final Gson GSON = new Gson();
    static final HttpClient HTTP = HttpClient.newHttpClient();

    private TestSupport() {
    }

    static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    static String baseUrl(int port) {
        return "http://127.0.0.1:" + port;
    }

    static PrimaryServer startPrimary(int port, List<String> replicas, Path wal, int writeQuorum)
            throws Exception {
        PrimaryServer primary = new PrimaryServer(port, replicas, wal);
        primary.setWriteQuorum(writeQuorum);
        primary.setReplicationTimeoutMillis(2_000L);
        primary.start();
        return primary;
    }

    static HttpResponse<String> postJson(String url, String json) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                .build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    static HttpResponse<String> get(String url) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create(url)).GET().build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    static Map<?, ?> json(HttpResponse<String> response) {
        return GSON.fromJson(response.body(), Map.class);
    }

    static int intOf(Object value) {
        return ((Number) value).intValue();
    }

    static long longOf(Object value) {
        return ((Number) value).longValue();
    }

    static void awaitTrue(BooleanSupplier condition, long timeoutMillis, String message) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("Bi ngat khi dang cho: " + message);
            }
        }
        fail(message);
    }

    static void switchMode(int port, String mode) throws Exception {
        HttpResponse<String> res = postJson(baseUrl(port) + "/api/mode?mode=" + mode, "{}");
        assertEquals(200, res.statusCode());
    }

    /**
     * Backup giả: ghi nhận version nhận được, trả {@code {"status": <status>}} sau {@code delayMillis}.
     */
    static final class FakeReplica implements AutoCloseable {
        private final HttpServer server;
        private final ExecutorService executor;
        private final List<Long> versions = Collections.synchronizedList(new ArrayList<>());
        private final AtomicInteger received = new AtomicInteger();
        private final String status;
        private final long delayMillis;
        private final int port;
        /** M4: epoch ma backup nay bao trong {@code /role}. */
        private final long epoch;
        /** M4: HTTP code tra cho {@code /api/replicate} (409 = tu choi vi epoch cu). */
        private final int replicateStatusCode;
        /** M4: epoch cua ban ghi nhan duoc gan nhat (-1 = chua nhan). */
        private volatile long lastRecordEpoch = -1L;

        FakeReplica(String status, long delayMillis) throws IOException {
            this(status, delayMillis, 0L, 200);
        }

        FakeReplica(String status, long delayMillis, long epoch) throws IOException {
            this(status, delayMillis, epoch, 200);
        }

        FakeReplica(String status, long delayMillis, long epoch, int replicateStatusCode)
                throws IOException {
            this.status = status;
            this.delayMillis = delayMillis;
            this.epoch = epoch;
            this.replicateStatusCode = replicateStatusCode;
            this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            this.port = server.getAddress().getPort();
            this.executor = Executors.newCachedThreadPool();
            server.setExecutor(executor);
            server.createContext("/api/replicate", this::handle);
            server.createContext("/role", this::handleRole);
            server.start();
        }

        /** M4: epoch của bản ghi gần nhất mà backup nhận được. */
        long lastRecordEpoch() {
            return lastRecordEpoch;
        }

        private void handleRole(HttpExchange exchange) throws IOException {
            byte[] bytes = ("{\"role\":\"BACKUP\",\"epoch\":" + epoch + "}")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }

        String url() {
            return "http://127.0.0.1:" + port;
        }

        int receivedCount() {
            return received.get();
        }

        List<Long> versions() {
            synchronized (versions) {
                return new ArrayList<>(versions);
            }
        }

        private void handle(HttpExchange exchange) throws IOException {
            received.incrementAndGet();
            String body;
            try (var in = exchange.getRequestBody()) {
                body = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
            if (delayMillis > 0) {
                try {
                    Thread.sleep(delayMillis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            KeyValueRecord record = GSON.fromJson(body, KeyValueRecord.class);
            if (record != null) {
                lastRecordEpoch = record.getEpoch();
                if (!versions.contains(record.getVersion())) {
                    versions.add(record.getVersion());
                }
            }
            if (replicateStatusCode != 200) {
                byte[] error = ("{\"error\":\"NOT_PRIMARY\",\"epoch\":" + epoch + "}")
                        .getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
                exchange.sendResponseHeaders(replicateStatusCode, error.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(error);
                }
                return;
            }
            byte[] bytes = ("{\"status\":\"" + status + "\"}").getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }

        @Override
        public void close() {
            server.stop(0);
            executor.shutdownNow();
        }
    }
}
