from cleaner_service.config import CleanerServiceConfig


def test_config_reads_sampling_environment(monkeypatch) -> None:
    monkeypatch.setenv("WEBONE_CLEANER_MIN_PREPARED_CHARS", "120")
    monkeypatch.setenv("WEBONE_CLEANER_REVIEW_SAMPLE_RATE", "7")
    monkeypatch.setenv("WEBONE_CLEANER_PRIORITY_DOMAINS", "example-a.test, example-b.test")

    config = CleanerServiceConfig.from_env()

    assert config.min_prepared_chars == 120
    assert config.review_sample_rate == 7
    assert config.priority_domains == ("example-a.test", "example-b.test")


def test_config_defaults_do_not_embed_provider_or_target_domains(monkeypatch) -> None:
    monkeypatch.delenv("WEBONE_LLM_BASE_URL", raising=False)
    monkeypatch.delenv("WEBONE_LLM_MODEL", raising=False)
    monkeypatch.delenv("WEBONE_CLEANER_PRIORITY_DOMAINS", raising=False)

    config = CleanerServiceConfig.from_env()

    assert config.llm_base_url == ""
    assert config.llm_model == ""
    assert config.priority_domains == ()
