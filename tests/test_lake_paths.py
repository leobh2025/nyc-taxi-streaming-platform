from pathlib import Path


def test_gold_layer_exists():
    gold_path = Path("data/lake/gold")

    assert gold_path.exists()


def test_required_gold_datasets_exist():
    required_paths = [
        Path("data/lake/gold/rides_by_hour"),
        Path("data/lake/gold/rides_by_location"),
        Path("data/lake/gold/daily_revenue"),
    ]

    for path in required_paths:
        assert path.exists()