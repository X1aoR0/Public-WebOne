package webone.cleaner;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;

/** MySQL access for seed lookup and seed link snapshots. */
public final class SeedFreshnessStore implements SeedFreshnessStateStore, AutoCloseable {
    static final String SNAPSHOT_TABLE_SQL = """
            CREATE TABLE IF NOT EXISTS seed_link_snapshot (
              url_hash VARCHAR(64) PRIMARY KEY,
              normalized_url TEXT NOT NULL,
              domain VARCHAR(255) NOT NULL,
              link_set_hash VARCHAR(64) NOT NULL,
              link_count INT NOT NULL,
              links_json JSON NOT NULL,
              last_fetched_at DOUBLE NOT NULL,
              last_window_end_ms BIGINT NOT NULL,
              updated_at DOUBLE NOT NULL,
              KEY idx_seed_link_snapshot_domain (domain),
              KEY idx_seed_link_snapshot_window (last_window_end_ms)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """;
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final TypeReference<List<String>> STRING_LIST = new TypeReference<>() {
    };

    private final Connection connection;

    public SeedFreshnessStore(Connection connection) throws SQLException {
        this.connection = connection;
        this.connection.setAutoCommit(false);
    }

    public static SeedFreshnessStore connect(String jdbcUrl, String user, String password) throws SQLException {
        Connection connection = DriverManager.getConnection(jdbcUrl, user, password);
        try {
            return new SeedFreshnessStore(connection);
        } catch (SQLException exception) {
            try {
                connection.close();
            } catch (SQLException closeException) {
                exception.addSuppressed(closeException);
            }
            throw exception;
        }
    }

    public void initializeSchema() throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(SNAPSHOT_TABLE_SQL)) {
            statement.execute();
        }
        connection.commit();
    }

    @Override
    public Optional<SeedIdentity> findSeed(String urlHash) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT url_hash, normalized_url, domain FROM seed_url WHERE url_hash=?"
        )) {
            statement.setString(1, urlHash);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return Optional.empty();
                }
                return Optional.of(new SeedIdentity(
                        result.getString("url_hash"),
                        result.getString("normalized_url"),
                        result.getString("domain")
                ));
            }
        }
    }

    @Override
    public Optional<SeedLinkSnapshot> findSnapshot(String urlHash) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                """
                        SELECT url_hash, normalized_url, domain, link_set_hash, link_count, links_json,
                               last_fetched_at, last_window_end_ms, updated_at
                        FROM seed_link_snapshot
                        WHERE url_hash=?
                        """
        )) {
            statement.setString(1, urlHash);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return Optional.empty();
                }
                return Optional.of(new SeedLinkSnapshot(
                        result.getString("url_hash"),
                        result.getString("normalized_url"),
                        result.getString("domain"),
                        result.getString("link_set_hash"),
                        result.getInt("link_count"),
                        decodeLinks(result.getString("links_json")),
                        result.getDouble("last_fetched_at"),
                        result.getLong("last_window_end_ms"),
                        result.getDouble("updated_at")
                ));
            }
        }
    }

    @Override
    public void upsertSnapshot(SeedLinkSnapshot snapshot) throws SQLException {
        String encoded = encodeLinks(snapshot.links());
        try (PreparedStatement statement = connection.prepareStatement(
                """
                        INSERT INTO seed_link_snapshot (
                          url_hash, normalized_url, domain, link_set_hash, link_count, links_json,
                          last_fetched_at, last_window_end_ms, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON DUPLICATE KEY UPDATE
                          normalized_url=VALUES(normalized_url),
                          domain=VALUES(domain),
                          link_set_hash=VALUES(link_set_hash),
                          link_count=VALUES(link_count),
                          links_json=VALUES(links_json),
                          last_fetched_at=VALUES(last_fetched_at),
                          last_window_end_ms=VALUES(last_window_end_ms),
                          updated_at=VALUES(updated_at)
                        """
        )) {
            statement.setString(1, snapshot.urlHash());
            statement.setString(2, snapshot.normalizedUrl());
            statement.setString(3, snapshot.domain());
            statement.setString(4, snapshot.linkSetHash());
            statement.setInt(5, snapshot.linkCount());
            statement.setString(6, encoded);
            statement.setDouble(7, snapshot.lastFetchedAt());
            statement.setLong(8, snapshot.lastWindowEndMs());
            statement.setDouble(9, snapshot.updatedAt());
            statement.executeUpdate();
        }
    }

    @Override
    public void commit() throws SQLException {
        connection.commit();
    }

    @Override
    public void close() throws SQLException {
        connection.close();
    }

    private static String encodeLinks(List<String> links) {
        try {
            return OBJECT_MAPPER.writeValueAsString(links);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("cannot encode seed links", exception);
        }
    }

    private static List<String> decodeLinks(String encoded) {
        try {
            return OBJECT_MAPPER.readValue(encoded, STRING_LIST);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("cannot decode seed links", exception);
        }
    }

    public record SeedIdentity(String urlHash, String normalizedUrl, String domain) {
    }
}
