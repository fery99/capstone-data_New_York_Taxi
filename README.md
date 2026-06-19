# New York Taxi — ETL Data Pipeline 🚕

Capstone Project 1 — JCDEAH-009

Pipeline data **end-to-end** untuk data perjalanan **NYC Yellow Taxi (Januari 2026,
~3,7 juta baris)**. Pipeline mengalirkan data dari sumber sampai menjadi *data mart*
yang siap dianalisis, dengan urutan:

```
extract  →  transform  →  load  →  data quality check
```

Dibangun dengan **Python (OOP)**, **multithreading** (download) + **multiprocessing**
(transform), serta siap dijalankan via **Docker / docker-compose**.

---

## 1. Arsitektur & Alur Data

| Tahap | Membaca dari | Menulis ke | Inti pekerjaan |
|-------|--------------|------------|----------------|
| **Extract** | `DATA_URL`, `ZONE_LOOKUP_URL` | `data/raw/` | Download parquet taxi + `taxi_zone_lookup.csv` (2 file paralel via *thread*) |
| **Transform** | `data/raw/` | `data/transformed/` | Standarisasi skema, enrich datetime, mapping kategori, join zona (paralel via *process*) |
| **Load** | `data/transformed/` | `data/mart/` | Gabungkan semua part menjadi **1 file CSV** |
| **Data Quality** | `data/mart/` | `data/mart_cleaned/` | Validasi durasi & jarak, pisahkan data valid vs karantina + buat report |

Setiap tahap **independen** (berkomunikasi lewat file di disk), sehingga bisa
dijalankan satu per satu atau sekaligus, dan mudah di-*rerun*.

---

## 2. Struktur Project

```
Capstone-1_JCDEAH009/
├── app/                        # Source code (Python package, OOP)
│   ├── __init__.py
│   ├── config.py               # Konfigurasi terpusat (baca ENV var)
│   ├── logger.py               # Setup logging -> console + logs/pipeline.log
│   ├── extract.py              # Extractor  (ThreadPoolExecutor / download paralel)
│   ├── transform.py            # Transformer (ProcessPoolExecutor / transform paralel)
│   ├── load.py                 # Loader     (parts -> CSV mart)
│   ├── quality.py              # DataQualityChecker (validasi + karantina + report)
│   ├── pipeline.py             # Pipeline   (orkestrasi semua tahap)
│   └── main.py                 # CLI entry point (argparse)
├── scripts/
│   ├── run_pipeline.sh         # Automation: 1 command jalankan seluruh pipeline
│   └── generate_sample_data.py # (opsional) generate data sintetis untuk tes offline
├── data/
│   ├── raw/                    # Hasil extract (parquet + lookup csv)
│   ├── transformed/            # Hasil transform (parquet part-XXX)
│   ├── mart/                   # Hasil load (CSV)
│   └── mart_cleaned/           # valid.csv, quarantine.csv, quality_report.{txt,json}
├── logs/
│   └── pipeline.log            # Log seluruh proses (timestamped)
├── Dockerfile                  # Image build (FROM, WORKDIR, COPY, RUN, CMD)
├── docker-compose.yml          # Build lokal + ENV DATA_URL + mount data & logs
├── requirements.txt            # Dependensi Python
├── .env.example                # Contoh konfigurasi environment
├── .dockerignore
├── .gitignore
├── CARA_MENJALANKAN.txt        # Panduan langkah-demi-langkah (ringkas)
└── README.md
```

---

## 3. Prasyarat

- **Python 3.10+** (diuji pada 3.12 & 3.14), atau
- **Docker + Docker Compose** (untuk menjalankan tanpa setup Python lokal).

---

## 4. Cara Install (Lokal)

```bash
# 1) Masuk ke folder project
cd Capstone-1_JCDEAH009

# 2) (disarankan) buat virtual environment
python -m venv .venv
# Windows (PowerShell):
.venv\Scripts\Activate.ps1
# Windows (Git Bash) / Linux / macOS:
source .venv/Scripts/activate    # Linux/macOS: source .venv/bin/activate

# 3) Install dependensi
pip install -r requirements.txt
```

---

## 5. Cara Menjalankan (Lokal)

### a) Sekali jalan — seluruh pipeline (cara automation, direkomendasikan)

```bash
bash scripts/run_pipeline.sh
```

Script ini menjalankan `extract → transform → load → data quality check` secara
berurutan dan mencatat status tiap tahap (dengan timestamp) ke `logs/pipeline.log`.

> 💡 Di Windows, jalankan lewat **Git Bash** (sudah termasuk saat install Git).

### b) Sekali jalan — via Python langsung

```bash
python -m app.main all
```

### c) Per tahap (untuk debugging / belajar)

```bash
python -m app.main extract      # download sumber data
python -m app.main transform    # bersihkan + perkaya data
python -m app.main load         # tulis CSV mart
python -m app.main quality      # data quality check
```

### d) Tes cepat dengan sebagian data

Set `SAMPLE_ROWS` agar hanya memproses N baris pertama (jauh lebih cepat):

```bash
# Git Bash / Linux / macOS
SAMPLE_ROWS=100000 python -m app.main all

# Windows PowerShell
$env:SAMPLE_ROWS=100000; python -m app.main all
```

### e) Opsi CLI

`script python menerima masukan berupa URL data` (sesuai spesifikasi):

```bash
python -m app.main all \
  --data-url https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-01.parquet \
  --zone-url https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv \
  --workers 8 \
  --sample-rows 0
```

| Opsi | Padanan ENV | Default |
|------|-------------|---------|
| `--data-url` | `DATA_URL` | URL parquet Januari 2026 |
| `--zone-url` | `ZONE_LOOKUP_URL` | URL taxi zone lookup |
| `--workers` | `MAX_WORKERS` | `min(4, jumlah CPU)` |
| `--sample-rows` | `SAMPLE_ROWS` | `0` (semua baris) |
| `--data-dir` | `DATA_DIR` | `./data` |
| `--logs-dir` | `LOGS_DIR` | `./logs` |
| `--force` | `FORCE_DOWNLOAD` | `false` (skip jika file sudah ada) |

---

## 6. Cara Menjalankan (Docker)

Pastikan **Docker Desktop sudah berjalan**, lalu:

```bash
# Build image dari Dockerfile lokal + jalankan seluruh pipeline
docker compose up --build
```

Sesuai `docker-compose.yml`:
- image di-**build dari Dockerfile lokal**;
- environment variable **`DATA_URL`** dikirim ke container;
- folder host di-*mount*: **`./data:/app/data`** dan **`./logs:/app/logs`**
  → hasil pipeline & log otomatis muncul di mesin Anda.

Override konfigurasi tanpa mengubah file (contoh untuk tes cepat):

```bash
# Git Bash / Linux / macOS
SAMPLE_ROWS=100000 docker compose up --build

# Windows PowerShell
$env:SAMPLE_ROWS=100000; docker compose up --build
```

Menjalankan ulang setelah image terbangun:

```bash
docker compose up          # tanpa rebuild
docker compose down        # hentikan & hapus container
```

> Anda juga bisa menyalin `.env.example` menjadi `.env` untuk menyetel
> `DATA_URL`, `MAX_WORKERS`, `SAMPLE_ROWS` — docker-compose membacanya otomatis.

---

## 7. Output yang Dihasilkan

| File | Lokasi | Keterangan |
|------|--------|-----------|
| `yellow_tripdata_2026-01.parquet` | `data/raw/` | File sumber hasil download |
| `taxi_zone_lookup.csv` | `data/raw/` | Tabel lookup zona |
| `part-XXX.parquet` | `data/transformed/` | Hasil transform (per worker) |
| `yellow_tripdata_2026-01.csv` | `data/mart/` | **Data mart final (CSV)** |
| `valid.csv` | `data/mart_cleaned/` | Data lolos validasi |
| `quarantine.csv` | `data/mart_cleaned/` | Data invalid + kolom `error_type` |
| `quality_report.txt` / `.json` | `data/mart_cleaned/` | Ringkasan data quality |
| `pipeline.log` | `logs/` | Log semua tahap (timestamped) |

### Kamus kolom (data mart)

**Kolom asli (di-*standardize* ke `snake_case`):**
`vendor_id, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
trip_distance, ratecode_id, store_and_fwd_flag, pu_location_id, do_location_id,
payment_type, fare_amount, extra, mta_tax, tip_amount, tolls_amount,
improvement_surcharge, total_amount, congestion_surcharge, airport_fee,
cbd_congestion_fee`

**Kolom hasil transformasi (tambahan):**

| Kolom | Contoh | Deskripsi |
|-------|--------|-----------|
| `trip_duration_minutes` | `12.5` | Durasi = dropoff − pickup (menit) |
| `pickup_date` | `2026-01-03` | Tanggal pickup |
| `pickup_hour` | `18` | Jam pickup (0–23) |
| `pickup_day_name` | `Saturday` | Nama hari pickup |
| `is_weekend` | `True` | `True` jika Sabtu/Minggu |
| `time_period` | `Evening Rush` | Kategori waktu (lihat di bawah) |
| `payment_type_desc` | `Credit Card` | Label `payment_type` |
| `store_and_fwd_flag_desc` | `Normal` | Label `store_and_fwd_flag` |
| `pickup_borough/zone/service_zone` | `Manhattan` | Hasil join `pu_location_id` ke lookup |
| `dropoff_borough/zone/service_zone` | `Brooklyn` | Hasil join `do_location_id` ke lookup |

**Kategori `time_period`:** `00–05 Late Night`, `06–10 Morning`,
`11–15 Afternoon`, `16–19 Evening Rush`, `20–23 Night`.

**Mapping kategori:**
- `payment_type`: `1 Credit Card`, `2 Cash`, `3 No Charge`, `4 Dispute`, `0 Unknown`
- `store_and_fwd_flag`: `Y Store and Forward`, `N Normal`

---

## 8. Data Quality Rules

Data invalid **tidak dihapus**, tetapi dipindah ke `quarantine.csv` dengan kolom
`error_type` berisi alasannya:

| Aturan | Kondisi gagal | `error_type` |
|--------|---------------|-------------|
| Durasi harus > 0 | `pickup >= dropoff` (durasi ≤ 0) | `duration invalid` |
| Jarak harus > 0 | `trip_distance <= 0` | `distance invalid` |

Baris yang melanggar kedua aturan diberi `error_type = "duration invalid; distance invalid"`.

---

## 9. OOP, Multithreading & Multiprocessing

- **OOP** — tiap tahap adalah satu class dengan tanggung jawab jelas:
  `Extractor`, `Transformer`, `Loader`, `DataQualityChecker`, dan `Pipeline`
  sebagai orkestrator. Konfigurasi dibungkus dataclass `Config`.
- **Multithreading** (`extract.py`) — dua file sumber diunduh **bersamaan**
  memakai `ThreadPoolExecutor`. Tepat untuk pekerjaan *I/O-bound* (jaringan).
- **Multiprocessing** (`transform.py`) — transformasi ~3,7 juta baris dibagi ke
  beberapa **proses** memakai `ProcessPoolExecutor` (pekerjaan *CPU-bound*):
  - jika parquet punya banyak *row group*, tiap worker membaca *row group* miliknya
    langsung dari disk (lalu-lintas antar-proses minimal); 
  - jika tidak, frame dipecah menjadi beberapa *chunk*;
  - setiap worker menulis satu `part-XXX.parquet`.

Jumlah worker diatur via `MAX_WORKERS` / `--workers`.

---

## 10. Logging

Semua tahap mencatat ke **`logs/pipeline.log`** (dan ke konsol) dengan format
timestamp `%Y-%m-%d %H:%M:%S`, contoh:

```
2026-06-16 20:02:10 - Starting pipeline
2026-06-16 20:02:13 - Extract completed
2026-06-16 20:02:32 - Transform completed
2026-06-16 20:05:10 - Load completed
2026-06-16 20:08:42 - Data quality check completed
2026-06-16 20:08:42 - Pipeline completed successfully
```

---

## 11. Troubleshooting

| Masalah | Solusi |
|---------|--------|
| `bash: command not found` (Windows) | Jalankan via **Git Bash**, bukan CMD/PowerShell |
| Download lambat / gagal | Otomatis *retry* 3×; bisa set `FORCE_DOWNLOAD=true` untuk unduh ulang |
| RAM terbatas | Turunkan `MAX_WORKERS` (mis. `2`) atau pakai `SAMPLE_ROWS` |
| Ingin tes cepat tanpa internet | `python scripts/generate_sample_data.py` lalu jalankan dengan `--data-url`/`--zone-url` ke file hasilnya |
| Docker error daemon | Pastikan **Docker Desktop** sudah running |

---

## 12. Catatan Kinerja

Pada mesin 12-core, *full run* (3.724.889 baris) memakan ~6–7 menit:
*transform* (paralel) ~16 dtk, *load* CSV ~906 MB ~2,5 mnt, *data quality* ~3,5 mnt.
Gunakan `SAMPLE_ROWS` untuk iterasi/demo yang jauh lebih cepat.
