from polymarket_trader.config import load_config


def test_config_loads_tag_filters():
    config = load_config("config.example.yaml")

    assert config.market_filter.core_tag_ids == (
        1396,
        933,
        757,
        458,
        238,
        129,
        225,
        702,
        370,
        131,
        993,
        102000,
        101800,
    )
    assert config.market_filter.triage_tag_ids == (2, 144, 100265, 101794, 102620)
    assert (1396, False) in config.market_filter.tag_filters
    assert (2, True) in config.market_filter.tag_filters
