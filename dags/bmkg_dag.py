from airflow.sdk import dag, task
from datetime import timedelta
from extract_bmkg import extract_bmkg
from transform_bmkg import transform_bmkg

@dag(schedule="0 */6 * * *", catchup=False)
def bmkg():
    @task(retries=2, retry_delay=timedelta(minutes=5))
    def extract():
        path = extract_bmkg()
        print(f"Data terbaru: {path.name}")
    @task()
    def build_clean():
        df = transform_bmkg()
        print("Berhasil transform data JSON ke data/clean_bmkg/")
        print(f"rows total: {len(df)}")
    extract() >> build_clean()
bmkg()