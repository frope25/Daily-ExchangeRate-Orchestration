# Daily Exchange Rate Orchestration

![Airflow](https://img.shields.io/badge/Apache%20Airflow-3.4.1-017CEE?logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-v2-2496ED?logo=docker&logoColor=white)
![Python](https://img.shields.io/badge/Python-pandas-3776AB?logo=python&logoColor=white)
![CI](https://github.com/frope25/Daily-ExchangeRate-Orchestration/actions/workflows/ci.yml/badge.svg)

**[English](#english)** · **[Bahasa Indonesia](#bahasa-indonesia)**

---

## English

### Overview

An orchestrated data pipeline that collects daily exchange rates (base USD) from the [Frankfurter API](https://frankfurter.dev), keeps the raw responses, and turns them into a clean table. Apache Airflow schedules and monitors the tasks, and Docker Compose runs the whole stack locally.

### Flow

![FLOW of the Exchange Rate Orchestration](docs/ExchangeRate-Airflow-Orchestration.png)

| Task | What it does |
|---|---|
| `extract` | Fetches the latest rates, then backfills missing business days from the last 14 days |
| `build_clean` | Rebuilds `kurs.csv` and `kurs.parquet` from all raw files |
| `watcher` | Runs only if a task fails, and marks the DAG run as failed |

Output columns: `tanggal` (date), `base`, `mata_uang` (currency), `nilai` (rate).

Schedule: `17 17 * * 1-5` (17:17 UTC, Monday to Friday).

### How to run

**Requirements:** Docker with at least 5 GB of memory, Docker Compose v2, Python 3.

**1. Clone the repository**

```bash
git clone https://github.com/frope25/Daily-ExchangeRate-Orchestration.git
cd Daily-ExchangeRate-Orchestration
```

**2. Create the `.env` file and data folders**

```bash
echo "AIRFLOW_UID=$(id -u)" > .env
echo "FERNET_KEY=$(python3 -c 'import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())')" >> .env
mkdir -p data logs
```

**3. Initialize the database** (once; it should end with `exited with code 0`)

```bash
docker compose up airflow-init
```

**4. Start Airflow** and wait until the services are `healthy`

```bash
docker compose up -d
docker compose ps
```

**5. Trigger the DAG:** open http://localhost:8080, log in with `airflow` / `airflow`, open **Dags** → `kurs`, unpause it, then click **Trigger**.

**6. Check the result**

```bash
ls data/clean/
```

**7. Stop**

```bash
docker compose down
```

### Design decisions

**LocalExecutor instead of CeleryExecutor.** This pipeline is small and runs on one laptop. LocalExecutor needs no Redis or separate worker, which saves memory and makes debugging simpler.

**Two layers of retry.** They handle different failures:

| Layer | Retries | Meant for |
|---|---|---|
| `get_with_retry` | One HTTP request: up to 5 attempts, exponential backoff with jitter | Brief network errors, or status 408, 429, 500, 502, 503, 504 |
| Airflow `retries` | The whole `extract` task: 2 times, 5 minutes apart | Longer outages and other task errors |

Rerunning is safe: saved dates are not backfilled again, and the latest file is overwritten, not duplicated.

**Stop early when the API is down.** After 2 consecutive failed dates, the remaining dates are skipped and reported.

**`all_done` on `build_clean`.** If one date fails, the data that did arrive is still processed.

**A watcher task.** Airflow sets the DAG run state from its leaf tasks. Without `watcher`, a failed `extract` followed by a successful `build_clean` would show a green run and hide the problem.

### Limitations

- Scheduled runs need the laptop on, Docker running, and the DAG unpaused.
- A fresh clone only backfills the last 14 days.
- The ECB holiday list is written manually and covers 2026–2027.
- Failures show only in the Airflow UI; there are no notifications.
- CI only checks that the DAG loads; task order and data values are not tested.
- Data is stored as local files, and the default login is for local use only.

---

## Bahasa Indonesia

### Ringkasan

Pipeline data terorkestrasi yang mengambil kurs harian (basis USD) dari [API Frankfurter](https://frankfurter.dev), menyimpan respons mentahnya, lalu mengubahnya menjadi tabel rapi. Apache Airflow menjadwalkan dan memantau task, sedangkan Docker Compose menjalankan seluruh komponennya di komputer lokal.

### Alur

![FLOW of the Exchange Rate Orchestration](docs/ExchangeRate-Airflow-Orchestration.png)

| Task | Fungsi |
|---|---|
| `extract` | Mengambil kurs terbaru, lalu menambal hari kerja yang hilang dalam 14 hari terakhir |
| `build_clean` | Membangun ulang `kurs.csv` dan `kurs.parquet` dari semua file mentah |
| `watcher` | Hanya jalan jika ada task yang gagal, lalu menandai DAG run sebagai gagal |

Kolom hasil: `tanggal`, `base`, `mata_uang`, `nilai`.

Jadwal: `17 17 * * 1-5` (17:17 UTC, Senin–Jumat, atau 00:17 WIB, Selasa–Sabtu).

### Cara menjalankan

Ikuti perintah pada bagian [How to run](#how-to-run). Prasyaratnya Docker dengan memori minimal 5 GB, Docker Compose v2, dan Python 3. Urutannya:

1. Clone repositori.
2. Buat file `.env` serta folder `data` dan `logs`.
3. Jalankan `airflow-init` sekali.
4. Nyalakan Airflow dan tunggu sampai `healthy`.
5. Buka http://localhost:8080 (`airflow` / `airflow`), aktifkan DAG `kurs`, lalu klik **Trigger**.
6. Cek hasil di `data/clean/`.
7. Matikan dengan `docker compose down`.

### Keputusan desain

**LocalExecutor, bukan CeleryExecutor.** Pipeline ini kecil dan berjalan di satu laptop. LocalExecutor tidak memerlukan Redis maupun worker terpisah, sehingga hemat memori dan lebih mudah di-debug.

**Retry dua lapis.** Masing-masing menangani kegagalan yang berbeda:

| Lapis | Yang diulang | Untuk |
|---|---|---|
| `get_with_retry` | Satu request: maksimal 5 percobaan, backoff eksponensial dengan jitter | Gangguan jaringan sesaat, atau status 408, 429, 500, 502, 503, 504 |
| `retries` Airflow | Seluruh task `extract`: 2 kali, jeda 5 menit | Gangguan lebih lama dan error task lainnya |

Aman dijalankan ulang: tanggal yang sudah tersimpan tidak ditambal lagi, dan file terbaru ditimpa, bukan digandakan.

**Berhenti lebih awal saat API bermasalah.** Setelah 2 tanggal gagal berturut-turut, sisanya dilewati dan dilaporkan.

**`all_done` pada `build_clean`.** Jika satu tanggal gagal, data yang berhasil diambil tetap diproses.

**Task watcher.** Airflow menentukan status DAG run dari task paling ujung. Tanpa `watcher`, `extract` yang gagal lalu diikuti `build_clean` yang sukses akan tampil hijau dan menutupi masalah.

### Keterbatasan

- Jadwal hanya berjalan jika laptop menyala, Docker aktif, dan DAG tidak di-pause.
- Hasil clone baru hanya menambal 14 hari terakhir.
- Daftar hari libur ECB ditulis manual untuk 2026–2027.
- Kegagalan hanya terlihat di UI Airflow, belum ada notifikasi.
- CI hanya memeriksa DAG bisa dimuat; urutan task dan nilai data belum dites
- Data disimpan sebagai file lokal, dan login bawaan hanya untuk penggunaan lokal.

---

## Related projects

- [Daily-ExchangeRate-Pipeline](https://github.com/frope25/Daily-ExchangeRate-Pipeline): ingestion with GitHub Actions
- [ExchangeRate-Warehouse](https://github.com/frope25/ExchangeRate-Warehouse): data modeling with SQL and DuckDB