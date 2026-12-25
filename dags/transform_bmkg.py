import json
from pathlib import Path
import pandas as pd

RAW_DIR = Path("/opt/airflow/data/raw_bmkg")
CLEAN_DIR = Path("/opt/airflow/data/clean_bmkg")

def transform_bmkg():
    rows = []
    for f in sorted(RAW_DIR.glob("*.json")):
        payload = json.loads(f.read_text())
        for hari in payload["data"][0]["cuaca"]:
            for p in hari:
                rows.append({
                    "adm4": payload["lokasi"]["adm4"],
                    "desa": payload["lokasi"]["desa"],
                    "analysis_date": p["analysis_date"],
                    "utc_datetime": p["utc_datetime"],
                    "local_datetime": p["local_datetime"],
                    "suhu": p["t"],
                    "kelembapan": p["hu"],
                    "cuaca": p["weather_desc"]
                })
    df = pd.DataFrame(rows)
    df["analysis_date"] = pd.to_datetime(df["analysis_date"])
    df["utc_datetime"] = pd.to_datetime(df["utc_datetime"])
    df["local_datetime"] = pd.to_datetime(df["local_datetime"])
    df = df.drop_duplicates(["adm4", "utc_datetime", "analysis_date"])
    df = df.sort_values(["analysis_date", "utc_datetime", "local_datetime"]).reset_index(drop=True)

    CLEAN_DIR.mkdir(parents=True, exist_ok=True)
    df.to_parquet(CLEAN_DIR / "weather_forecast.parquet", index=False)
    df.to_csv(CLEAN_DIR / "weather_forecast.csv", index=False)     
    return df

if __name__ == "__main__":
    df = transform_bmkg()
    print(len(df))
    print(df.head())