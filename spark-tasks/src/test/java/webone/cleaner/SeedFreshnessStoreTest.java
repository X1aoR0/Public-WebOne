package webone.cleaner;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class SeedFreshnessStoreTest {
    @Test
    void disablesAutoCommitForExplicitSnapshotTransactions() throws Exception {
        List<Boolean> autoCommitValues = new ArrayList<>();
        Connection connection = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("setAutoCommit")) {
                        autoCommitValues.add((Boolean) args[0]);
                        return null;
                    }
                    if (method.getName().equals("close")) {
                        return null;
                    }
                    throw new UnsupportedOperationException(method.getName());
                }
        );

        try (SeedFreshnessStore ignored = new SeedFreshnessStore(connection)) {
            assertEquals(List.of(false), autoCommitValues);
        }
    }
}
