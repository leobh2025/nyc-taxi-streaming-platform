from src.producer.producer import normalize_event


def test_normalize_event_schema():
    row = {
        "key": "ride_001",
        "fare_amount": "12.5",
        "pickup_datetime": "2009-06-15 17:26:21 UTC",
        "pickup_longitude": "-73.844311",
        "pickup_latitude": "40.721319",
        "dropoff_longitude": "-73.841610",
        "dropoff_latitude": "40.712278",
        "passenger_count": "1",
    }

    event = normalize_event(row)

    assert isinstance(event["key"], str)
    assert isinstance(event["fare_amount"], float)
    assert isinstance(event["pickup_datetime"], str)
    assert isinstance(event["pickup_longitude"], float)
    assert isinstance(event["pickup_latitude"], float)
    assert isinstance(event["dropoff_longitude"], float)
    assert isinstance(event["dropoff_latitude"], float)
    assert isinstance(event["passenger_count"], int)


def test_normalize_event_values():
    row = {
        "key": "ride_001",
        "fare_amount": "12.5",
        "pickup_datetime": "2009-06-15 17:26:21 UTC",
        "pickup_longitude": "-73.844311",
        "pickup_latitude": "40.721319",
        "dropoff_longitude": "-73.841610",
        "dropoff_latitude": "40.712278",
        "passenger_count": "1",
    }

    event = normalize_event(row)

    assert event["fare_amount"] == 12.5
    assert event["passenger_count"] == 1