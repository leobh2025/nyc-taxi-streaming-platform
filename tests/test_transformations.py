import pandas as pd


def apply_basic_quality_rules(df: pd.DataFrame) -> pd.DataFrame:
    return df[
        (df["fare_amount"] > 0)
        & (df["passenger_count"] > 0)
        & (df["pickup_longitude"].notnull())
        & (df["pickup_latitude"].notnull())
        & (df["dropoff_longitude"].notnull())
        & (df["dropoff_latitude"].notnull())
    ]


def test_remove_invalid_fare_amount():
    df = pd.DataFrame(
        [
            {
                "fare_amount": 10.5,
                "passenger_count": 1,
                "pickup_longitude": -73.9,
                "pickup_latitude": 40.7,
                "dropoff_longitude": -73.8,
                "dropoff_latitude": 40.8,
            },
            {
                "fare_amount": -5.0,
                "passenger_count": 1,
                "pickup_longitude": -73.9,
                "pickup_latitude": 40.7,
                "dropoff_longitude": -73.8,
                "dropoff_latitude": 40.8,
            },
        ]
    )

    result = apply_basic_quality_rules(df)

    assert len(result) == 1
    assert result.iloc[0]["fare_amount"] == 10.5


def test_remove_invalid_passenger_count():
    df = pd.DataFrame(
        [
            {
                "fare_amount": 10.5,
                "passenger_count": 1,
                "pickup_longitude": -73.9,
                "pickup_latitude": 40.7,
                "dropoff_longitude": -73.8,
                "dropoff_latitude": 40.8,
            },
            {
                "fare_amount": 10.5,
                "passenger_count": 0,
                "pickup_longitude": -73.9,
                "pickup_latitude": 40.7,
                "dropoff_longitude": -73.8,
                "dropoff_latitude": 40.8,
            },
        ]
    )

    result = apply_basic_quality_rules(df)

    assert len(result) == 1
    assert result.iloc[0]["passenger_count"] == 1