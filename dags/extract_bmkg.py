import json
from extract import get_with_retry
from pathlib import Path
import requests

RAW_DIR = Path("/opt/airflow/data/raw_bmkg")
ADM4 = "34.04.06.2002"
URL = "https://www.bmkg.go.id/publik/cuaca/"

def extract_bmkg(adm4 = ADM4):
    with requests.Session() as session:
        response = get_with_retry(
            session,
            f"{URL}{adm4}",
            {}
        )
    payload = response.json()
    analysis_date = payload["data"][0]["cuaca"][0][0]["analysis_date"]
    safe_analysis_date = analysis_date.replace(":", "")

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    path = RAW_DIR / f"bmkg_{adm4}_{safe_analysis_date}.json"
    if path.exists():
        print(f"{path.name} sudah ada, dilewati")
        return path
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return path

if __name__ == "__main__":
    print(extract_bmkg())