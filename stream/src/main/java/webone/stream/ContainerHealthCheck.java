package webone.stream;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Container health check entrypoint used by the Docker HEALTHCHECK command.
 */
public final class ContainerHealthCheck {
    private static final int DEFAULT_HEALTH_PORT = 18081;

    private ContainerHealthCheck() {
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        int port = healthPort();
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + port + "/health"))
                .timeout(Duration.ofSeconds(2))
                .GET()
                .build();
        HttpResponse<Void> response = HttpClient.newHttpClient()
                .send(request, HttpResponse.BodyHandlers.discarding());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException("health endpoint returned status " + response.statusCode());
        }
    }

    private static int healthPort() {
        String raw = System.getenv("WEBONE_STREAM_HEALTH_PORT");
        if (raw == null || raw.isBlank()) {
            return DEFAULT_HEALTH_PORT;
        }
        try {
            int port = Integer.parseInt(raw);
            if (port > 0 && port <= 65_535) {
                return port;
            }
        } catch (NumberFormatException exc) {
            // Fall through to the default port.
        }
        return DEFAULT_HEALTH_PORT;
    }
}
