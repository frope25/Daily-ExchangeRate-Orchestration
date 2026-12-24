from airflow.sdk import dag, task
from datetime import timedelta
from extract import catch_up, extract_latest
from transform import transform

@dag(schedule="17 17 * * 1-5", catchup=False) # 17:17 UTC, Senin-Jumat
def kurs():
    @task(retries=2, retry_delay=timedelta(minutes=5))
    def extract():
        path = extract_latest()
        print(f"Data terbaru: {path.name}")
        patched, failed = catch_up()
        if failed:
            raise RuntimeError(f"Gagal memproses tanggal: {failed}")
        print("Berhasil Catch-Up")
    @task(trigger_rule="all_done")
    def build_clean():
        df = transform()
        print("Berhasil transform data JSON ke data/clean/")
        print(f"Data {len(df)} baris")
    @task(trigger_rule="one_failed", retries=0)
    def watcher():
        raise RuntimeError("Task gagal, cek log extract atau build_clean")

    hasil_extract = extract()
    hasil_clean = build_clean()
    hasil_extract >> hasil_clean
    [hasil_extract, hasil_clean] >> watcher()

# kurs()