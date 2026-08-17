from policy_controller.controller import PolicyController
from policy_controller.models import (
    DomainPolicy,
    DomainQualityFeedback,
    SeedCandidateFeedback,
    SeedFreshnessFeedback,
    stable_url_hash,
)
from tests.fakes import FakePolicyStore


def test_register_seed_defaults_to_cleaner_interval() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store, cleaner_interval_seconds=3600.0)

    seed = controller.register_seed("https://example.com/news", now=1000.0)

    assert seed.domain == "example.com"
    assert seed.next_fetch_at == 1000.0
    assert seed.revisit_interval_seconds == 3600.0
    assert controller.due_seeds(now=1000.0) == [seed]


def test_register_seed_accepts_initial_revisit_interval() -> None:
    store = FakePolicyStore()
    controller = PolicyController(
        store,
        cleaner_interval_seconds=3600.0,
        max_revisit_interval_seconds=86400.0,
    )

    seed = controller.register_seed(
        "https://example.com/news",
        revisit_interval_seconds=7200.0,
        now=1000.0,
    )

    assert seed.revisit_interval_seconds == 7200.0
    assert store.get_seed(seed.url_hash) == seed


def test_set_default_domain_policy_replaces_star_policy() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store)

    policy = controller.set_default_domain_policy(
        weight=0.1,
        qps=0.5,
        token_bucket_cap=2.0,
        now=1000.0,
    )

    assert policy.domain == "*"
    assert policy.quality_factor == 1.0
    assert policy.qps_multiplier == 1.0
    assert policy.base_qps == 0.5
    assert policy.effective_qps == 0.5
    assert store.get_domain_policy("*") == policy


def test_set_domain_policy_replaces_specific_domain_policy() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store)

    policy = controller.set_domain_policy(
        "WWW.Example-A.TEST.",
        weight=10.0,
        qps=0.0333,
        token_bucket_cap=1.0,
        now=1000.0,
    )

    assert policy.domain == "example-a.test"
    assert policy.weight == 10.0
    assert policy.qps == 0.0333
    assert policy.token_bucket_cap == 1.0
    assert policy.quality_factor == 1.0
    assert policy.qps_multiplier == 1.0
    assert store.get_domain_policy("example-a.test") == policy


def test_seed_freshness_feedback_shortens_hot_seed_to_min_interval() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store, cleaner_interval_seconds=3600.0)
    seed = controller.register_seed("https://example.com/news", now=1000.0)

    result = controller.apply_seed_freshness(
        SeedFreshnessFeedback(
            event_id="evt-1",
            url_hash=seed.url_hash,
            normalized_url=seed.normalized_url,
            domain=seed.domain,
            fetched_at=2000.0,
            link_count=100,
            new_link_count=40,
            removed_link_count=5,
            stable_link_count=55,
            link_set_hash="links-1",
            window_end_ms=2000000,
        )
    )

    assert result.link_change_rate == 0.45
    assert result.interval_seconds == 3600.0
    assert result.seed.next_fetch_at == 5600.0
    assert result.seed.revisit_interval_seconds == 3600.0
    assert result.seed.last_feedback_window_end_ms == 2000000


def test_seed_freshness_feedback_moves_low_link_seed_to_max_interval() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store, cleaner_interval_seconds=3600.0, min_seed_link_count=20)
    seed = controller.register_seed("https://example.com/about", now=1000.0)

    result = controller.apply_seed_freshness(
        SeedFreshnessFeedback(
            event_id="evt-1",
            url_hash=seed.url_hash,
            normalized_url=seed.normalized_url,
            domain=seed.domain,
            fetched_at=2000.0,
            link_count=3,
            new_link_count=1,
            removed_link_count=0,
            stable_link_count=2,
            link_set_hash="links-1",
            window_end_ms=2000000,
        )
    )

    assert result.seed.revisit_interval_seconds == 30 * 86400.0
    assert result.seed.next_fetch_at == 2000.0 + 30 * 86400.0
    assert controller.due_seeds(now=result.seed.next_fetch_at) == [result.seed]


def test_seed_freshness_feedback_skips_stale_window() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store, cleaner_interval_seconds=3600.0)
    seed = controller.register_seed("https://example.com/news", now=1000.0)
    latest = controller.apply_seed_freshness(
        SeedFreshnessFeedback(
            event_id="evt-new",
            url_hash=seed.url_hash,
            normalized_url=seed.normalized_url,
            domain=seed.domain,
            fetched_at=2000.0,
            link_count=100,
            new_link_count=40,
            removed_link_count=0,
            stable_link_count=60,
            link_set_hash="links-new",
            window_end_ms=2000,
        )
    )

    stale = controller.apply_seed_freshness(
        SeedFreshnessFeedback(
            event_id="evt-old",
            url_hash=seed.url_hash,
            normalized_url=seed.normalized_url,
            domain=seed.domain,
            fetched_at=1500.0,
            link_count=100,
            new_link_count=0,
            removed_link_count=0,
            stable_link_count=100,
            link_set_hash="links-old",
            window_end_ms=1000,
        )
    )

    assert stale.status == "skipped_stale"
    assert stale.seed == latest.seed


def test_cleaner_and_flink_feedback_update_independent_policy_signals() -> None:
    store = FakePolicyStore()
    store.upsert_domain_policy(
        DomainPolicy(
            domain="*",
            weight=0.1,
            qps=2.0,
            token_bucket_cap=3.0,
        )
    )
    controller = PolicyController(store)

    quality = controller.apply_domain_feedback(
        DomainQualityFeedback(
            event_id="evt-1",
            domain="example.com",
            window_start_ms=1000,
            window_end_ms=2000,
            quality_factor=0.5,
            feedback_type="quality_base_qps",
            source="cleaner",
        )
    )
    transport = controller.apply_domain_feedback(
        DomainQualityFeedback(
            event_id="evt-2",
            domain="example.com",
            window_start_ms=2500,
            window_end_ms=3000,
            suggested_qps_multiplier=0.25,
            source="flink",
        )
    )
    stale_quality = controller.apply_domain_feedback(
        DomainQualityFeedback(
            event_id="evt-old",
            domain="example.com",
            window_start_ms=500,
            window_end_ms=1500,
            quality_factor=1.0,
            source="cleaner",
        )
    )

    assert quality.status == "applied"
    assert quality.policy.weight == 0.1
    assert quality.policy.qps == 2.0
    assert quality.policy.base_qps == 1.0
    assert quality.policy.qps_multiplier == 1.0
    assert quality.policy.effective_qps == 1.0
    assert transport.status == "applied"
    assert transport.policy.quality_factor == 0.5
    assert transport.policy.qps_multiplier == 0.25
    assert transport.policy.base_qps == 1.0
    assert transport.policy.effective_qps == 0.25
    assert transport.policy.last_quality_feedback_window_end_ms == 2000
    assert transport.policy.last_transport_feedback_window_end_ms == 3000
    assert stale_quality.status == "skipped_stale"
    assert stale_quality.policy == transport.policy


def test_legacy_cleaner_feedback_cannot_raise_configured_qps() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store)

    result = controller.apply_domain_feedback(
        DomainQualityFeedback(
            event_id="legacy-cleaner",
            domain="example.com",
            window_start_ms=1000,
            window_end_ms=2000,
            suggested_qps_multiplier=1.5,
            source="cleaner",
        )
    )

    assert result.status == "applied"
    assert result.policy.quality_factor == 1.0
    assert result.policy.base_qps == result.policy.qps


def test_seed_feedback_can_create_seed_from_feedback() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store, cleaner_interval_seconds=3600.0)
    url = "https://example.com/news"

    result = controller.apply_seed_freshness(
        SeedFreshnessFeedback(
            event_id="evt-1",
            url_hash=stable_url_hash(url),
            normalized_url=url,
            domain="example.com",
            fetched_at=2000.0,
            link_count=50,
            new_link_count=0,
            removed_link_count=0,
            stable_link_count=50,
            link_set_hash="links-1",
            window_end_ms=2000000,
        )
    )

    assert result.seed.normalized_url == url
    assert result.seed.revisit_interval_seconds == 24 * 3600.0
    assert result.seed.last_feedback_window_end_ms == 2000000


def test_seed_candidate_feedback_registers_new_seed() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store, cleaner_interval_seconds=3600.0, min_seed_link_count=20)
    url = "https://example.com/news"

    result = controller.apply_seed_candidate(
        SeedCandidateFeedback(
            event_id="candidate-1",
            url_hash=stable_url_hash(url),
            normalized_url=url,
            domain="example.com",
            fetched_at=2000.0,
            link_count=50,
            window_end_ms=2000000,
        )
    )

    assert result.status == "registered"
    assert result.seed is not None
    assert result.seed.normalized_url == url
    assert result.seed.next_fetch_at == 2000.0
    assert result.seed.revisit_interval_seconds == 3600.0
    assert store.get_seed(stable_url_hash(url)) == result.seed


def test_seed_candidate_feedback_skips_low_link_and_existing_seed() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store, cleaner_interval_seconds=3600.0, min_seed_link_count=20)
    url = "https://example.com/news"

    low = controller.apply_seed_candidate(
        SeedCandidateFeedback(
            event_id="candidate-low",
            url_hash=stable_url_hash(url),
            normalized_url=url,
            domain="example.com",
            fetched_at=2000.0,
            link_count=5,
            window_end_ms=2000000,
        )
    )
    first = controller.apply_seed_candidate(
        SeedCandidateFeedback(
            event_id="candidate-1",
            url_hash=stable_url_hash(url),
            normalized_url=url,
            domain="example.com",
            fetched_at=2000.0,
            link_count=50,
            window_end_ms=2000000,
        )
    )
    duplicate = controller.apply_seed_candidate(
        SeedCandidateFeedback(
            event_id="candidate-2",
            url_hash=stable_url_hash(url),
            normalized_url=url,
            domain="example.com",
            fetched_at=3000.0,
            link_count=60,
            window_end_ms=3000000,
        )
    )

    assert low.status == "skipped_low_link_count"
    assert low.seed is None
    assert first.status == "registered"
    assert duplicate.status == "skipped_existing"
    assert duplicate.seed == first.seed
