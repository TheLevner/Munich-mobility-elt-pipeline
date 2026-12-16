import argparse
import json

from src.ingestion.s3_client import get_raw_bucket, get_s3_client
from src.spark.spark_session import get_spark_session


def inspect_json_sources(year_month: str) -> None:
    s3 = get_s3_client()
    bucket = get_raw_bucket()

    print("=== WEATHER JSON ===")
    w_key = f"weather/year_month={year_month}/weather.json"
    weather = json.loads(s3.get_object(Bucket=bucket, Key=w_key)["Body"].read())
    print("Top keys:", list(weather.keys()))
    print("Hourly keys:", list(weather.get("hourly", {}).keys()))
    print("First timestamp:", weather.get("hourly", {}).get("time", [None])[0])

    print("\n=== HOLIDAYS JSON ===")
    holidays = json.loads(s3.get_object(Bucket=bucket, Key="holidays/holidays.json")["Body"].read())
    print("Count:", len(holidays))
    if holidays:
        print("Sample:", json.dumps(holidays[0], ensure_ascii=False))

    print("\n=== DISTRICTS GEOJSON ===")
    geo = json.loads(s3.get_object(Bucket=bucket, Key="geo/munich_districts.geojson")["Body"].read())
    features = geo.get("features", [])
    print("CRS:", geo.get("crs"))
    print("Features count:", len(features))
    if features:
        f0 = features[0]
        print("Properties:", f0.get("properties"))
        print("Geometry type:", f0.get("geometry", {}).get("type"))
        coords = f0.get("geometry", {}).get("coordinates", [])
        # Walk down nested coordinate lists to print the first point
        pt = coords
        while isinstance(pt, list) and pt and isinstance(pt[0], list):
            pt = pt[0]
        print("First coordinate:", pt)


def inspect_parquet_sources(provider: str) -> None:
    bucket = get_raw_bucket()
    spark = get_spark_session(app_name="inspect-raw")
    try:
        for prefix in ("trips", "idling", "vehicles"):
            path = f"s3a://{bucket}/zenodo/{prefix}_{provider}.parquet.gz"
            print(f"\n=== PARQUET: {prefix}_{provider}.parquet.gz ===")
            df = spark.read.parquet(path)
            print("Row count:", df.count())
            df.printSchema()
            df.show(2, truncate=False)
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Inspect raw JSON/GeoJSON/Parquet schemas in MinIO.")
    parser.add_argument("--provider", default="sharenow", help="Provider name to inspect (default: sharenow).")
    parser.add_argument("--year-month", default="2023-06", help="Weather month YYYY-MM (default: 2023-06).")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    inspect_json_sources(year_month=args.year_month)
    inspect_parquet_sources(provider=args.provider)


if __name__ == "__main__":
    main()
