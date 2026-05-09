from fastapi import FastAPI, Query, HTTPException
import duckdb
from pathlib import Path

app = FastAPI(
    title="NYC Taxi Analytics API",
    description="API para consulta analítica dos dados de corridas NYC Taxi processados em Parquet.",
    version="1.0.0",
)

GOLD_PATH = Path("data/lake/gold")


def run_query(query: str):
    try:
        conn = duckdb.connect()
        result = conn.execute(query).fetchdf()
        conn.close()
        return result.to_dict(orient="records")
    except Exception as error:
        raise HTTPException(status_code=500, detail=str(error))


@app.get("/health")
def health_check():
    return {
        "status": "ok",
        "service": "nyc-taxi-analytics-api"
    }


@app.get("/rides/by-date")
def rides_by_date(
    start_date: str = Query(..., example="2009-01-01"),
    end_date: str = Query(..., example="2009-12-31"),
):
    path = GOLD_PATH / "daily_revenue" / "*.parquet"

    query = f"""
        SELECT
            pickup_date,
            total_rides,
            total_revenue,
            avg_fare_amount
        FROM '{path.as_posix()}'
        WHERE pickup_date BETWEEN DATE '{start_date}' AND DATE '{end_date}'
        ORDER BY pickup_date
    """

    return run_query(query)


@app.get("/rides/by-hour")
def rides_by_hour(
    date: str = Query(..., example="2009-01-01"),
):
    path = GOLD_PATH / "rides_by_hour" / "*.parquet"

    query = f"""
        SELECT
            pickup_date,
            pickup_hour,
            total_rides,
            avg_fare_amount,
            total_revenue,
            avg_passenger_count
        FROM '{path.as_posix()}'
        WHERE pickup_date = DATE '{date}'
        ORDER BY pickup_hour
    """

    return run_query(query)


@app.get("/rides/by-location")
def rides_by_location(
    min_lat: float = Query(..., example=40.70),
    max_lat: float = Query(..., example=40.85),
    min_lon: float = Query(..., example=-74.05),
    max_lon: float = Query(..., example=-73.75),
):
    path = GOLD_PATH / "rides_by_location" / "*.parquet"

    query = f"""
        SELECT
            pickup_latitude_round,
            pickup_longitude_round,
            total_rides,
            avg_fare_amount
        FROM '{path.as_posix()}'
        WHERE pickup_latitude_round BETWEEN {min_lat} AND {max_lat}
          AND pickup_longitude_round BETWEEN {min_lon} AND {max_lon}
        ORDER BY total_rides DESC
        LIMIT 100
    """

    return run_query(query)