from policy_controller.models import (
    DomainPolicy,
    new_seed_policy,
)
from policy_controller.mysql_store import MySQLPolicyStore


def test_mysql_store_initializes_schema() -> None:
    factory = FakeConnectionFactory()

    MySQLPolicyStore(factory)

    statements = [query for query, _ in factory.connections[0].cursor_obj.executed]
    assert any("CREATE TABLE IF NOT EXISTS seed_url" in statement for statement in statements)
    assert any("CREATE TABLE IF NOT EXISTS domain_policy" in statement for statement in statements)
    assert any("ADD COLUMN quality_factor" in statement for statement in statements)
    assert any("INSERT IGNORE INTO domain_policy" in statement for statement in statements)
    assert factory.connections[0].committed is True
    assert factory.connections[0].closed is True


def test_mysql_store_upserts_and_loads_seed() -> None:
    factory = FakeConnectionFactory()
    seed = new_seed_policy("https://example.com/news", now=1000.0, cleaner_interval_seconds=3600.0)
    updated = seed.__class__(
        **{
            **seed.to_dict(),
            "last_fetch_at": 2000.0,
            "revisit_interval_seconds": 7200.0,
            "next_fetch_at": 9200.0,
            "last_feedback_window_end_ms": 2000000,
        }
    )
    store = MySQLPolicyStore(factory, initialize_schema=False)

    store.upsert_seed(updated)
    insert_query, insert_params = factory.connections[-1].cursor_obj.executed[0]
    assert "INSERT INTO seed_url" in insert_query
    assert "ON DUPLICATE KEY UPDATE" in insert_query
    assert updated.url_hash in insert_params

    row = {
        "url_hash": updated.url_hash,
        "normalized_url": updated.normalized_url,
        "domain": updated.domain,
        "revisit_interval_seconds": updated.revisit_interval_seconds,
        "next_fetch_at": updated.next_fetch_at,
        "last_fetch_at": updated.last_fetch_at,
        "last_feedback_window_end_ms": updated.last_feedback_window_end_ms,
        "created_at": updated.created_at,
        "updated_at": updated.updated_at,
    }
    factory.next_fetchone = row

    loaded = store.get_seed(updated.url_hash)

    assert loaded == updated
    select_query, select_params = factory.connections[-1].cursor_obj.executed[0]
    assert "SELECT * FROM seed_url WHERE url_hash=%s" in select_query
    assert select_params == (updated.url_hash,)


def test_mysql_store_lists_due_seeds() -> None:
    factory = FakeConnectionFactory()
    seed = new_seed_policy("https://example.com/news", now=1000.0, cleaner_interval_seconds=3600.0)
    factory.next_fetchall = [
        {
            "url_hash": seed.url_hash,
            "normalized_url": seed.normalized_url,
            "domain": seed.domain,
            "revisit_interval_seconds": seed.revisit_interval_seconds,
            "next_fetch_at": seed.next_fetch_at,
            "last_fetch_at": seed.last_fetch_at,
            "last_feedback_window_end_ms": seed.last_feedback_window_end_ms,
            "created_at": seed.created_at,
            "updated_at": seed.updated_at,
        }
    ]
    store = MySQLPolicyStore(factory, initialize_schema=False)

    due = store.list_due_seeds(now=1000.0, limit=10)

    assert due == [seed]
    query, params = factory.connections[-1].cursor_obj.executed[0]
    assert "WHERE next_fetch_at<=%s" in query
    assert params == (1000.0, 10)


def test_mysql_store_conditionally_schedules_seed_revisit() -> None:
    factory = FakeConnectionFactory()
    factory.next_rowcount = 1
    store = MySQLPolicyStore(factory, initialize_schema=False)

    updated = store.schedule_seed_revisit(
        "seed-hash",
        expected_next_fetch_at=1000.0,
        next_fetch_at=4600.0,
        updated_at=1000.0,
    )

    assert updated is True
    query, params = factory.connections[-1].cursor_obj.executed[0]
    assert "UPDATE seed_url" in query
    assert "AND next_fetch_at=%s" in query
    assert params == (4600.0, 1000.0, "seed-hash", 1000.0)
    assert factory.connections[-1].committed is True


def test_mysql_store_upserts_and_loads_domain_policy() -> None:
    factory = FakeConnectionFactory()
    policy = DomainPolicy(
        domain="example.com",
        weight=2.0,
        qps=10.0,
        token_bucket_cap=8.0,
        quality_factor=0.5,
        qps_multiplier=0.5,
        last_quality_feedback_window_end_ms=1500,
        last_transport_feedback_window_end_ms=2000,
        created_at=1000.0,
        updated_at=1100.0,
    )
    store = MySQLPolicyStore(factory, initialize_schema=False)

    store.upsert_domain_policy(policy)
    insert_query, insert_params = factory.connections[-1].cursor_obj.executed[0]
    assert "INSERT INTO domain_policy" in insert_query
    assert "ON DUPLICATE KEY UPDATE" in insert_query
    assert policy.domain in insert_params

    factory.next_fetchone = {
        "domain": policy.domain,
        "weight": policy.weight,
        "qps": policy.qps,
        "token_bucket_cap": policy.token_bucket_cap,
        "quality_factor": policy.quality_factor,
        "qps_multiplier": policy.qps_multiplier,
        "last_feedback_window_end_ms": policy.last_feedback_window_end_ms,
        "last_quality_feedback_window_end_ms": policy.last_quality_feedback_window_end_ms,
        "last_transport_feedback_window_end_ms": policy.last_transport_feedback_window_end_ms,
        "created_at": policy.created_at,
        "updated_at": policy.updated_at,
    }

    loaded = store.get_domain_policy(policy.domain)

    assert loaded == policy
    select_query, select_params = factory.connections[-1].cursor_obj.executed[0]
    assert "SELECT * FROM domain_policy WHERE domain=%s" in select_query
    assert select_params == (policy.domain,)


class FakeConnectionFactory:
    def __init__(self) -> None:
        self.connections: list[FakeConnection] = []
        self.next_fetchone = None
        self.next_fetchall = []
        self.next_rowcount = 0

    def __call__(self):
        connection = FakeConnection(self)
        self.connections.append(connection)
        return connection


class FakeConnection:
    def __init__(self, factory: FakeConnectionFactory) -> None:
        self.factory = factory
        self.cursor_obj = FakeCursor(factory)
        self.committed = False
        self.closed = False

    def cursor(self):
        return self.cursor_obj

    def commit(self) -> None:
        self.committed = True

    def close(self) -> None:
        self.closed = True


class FakeCursor:
    def __init__(self, factory: FakeConnectionFactory) -> None:
        self.factory = factory
        self.executed = []
        self.rowcount = factory.next_rowcount

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, query, params=None):
        self.executed.append((query, params))

    def fetchone(self):
        return self.factory.next_fetchone

    def fetchall(self):
        return self.factory.next_fetchall
