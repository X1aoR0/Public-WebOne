package webone.cleaner;

import java.sql.SQLException;
import java.util.Optional;

/** State operations needed by seed freshness processing. */
public interface SeedFreshnessStateStore {
    Optional<SeedFreshnessStore.SeedIdentity> findSeed(String urlHash) throws SQLException;

    Optional<SeedLinkSnapshot> findSnapshot(String urlHash) throws SQLException;

    void upsertSnapshot(SeedLinkSnapshot snapshot) throws SQLException;

    void commit() throws SQLException;
}
