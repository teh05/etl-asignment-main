# Manufacturing Data Warehouse, ETL & BI — AdventureWorks

Proyek *end-to-end* data warehouse yang berjalan **lokal di laptop** dan **bebas lisensi**:
data mentah ERP → ETL inkremental (Python + SQL) diorkestrasi **Apache Airflow** → data warehouse
**PostgreSQL** (star schema) → dashboard **Power BI**.

Studi kasusnya perusahaan manufaktur sepeda fiktif *Adventure Works Cycles* (dataset contoh Microsoft),
dengan tiga proses bisnis:

| # | Proses bisnis | Pertanyaan yang dijawab |
|---|---|---|
| BP1 | Efisiensi produksi | Apakah work order selesai tepat waktu? Berapa yield dan scrap? |
| BP2 | Ekspor *service part* | Berapa nilai ekspor suku cadang, biaya freight, dan lead time? |
| BP3 | Pengadaan part | Seberapa andal pemasok: fill rate, reject rate, selisih harga? |

> Repo ini disusun sebagai **bahan belajar bertahap**: instalasi → konfigurasi → menjalankan
> pipeline → integrasi ke BI. Ikuti langkah di bawah secara berurutan.

---

## Daftar isi

1. [Arsitektur & topologi](#1-arsitektur--topologi)
2. [Alur ETL](#2-alur-etl)
3. [Desain data warehouse](#3-desain-data-warehouse)
4. [Struktur repositori](#4-struktur-repositori)
5. [Prasyarat](#5-prasyarat)
6. [Instalasi & menjalankan](#6-instalasi--menjalankan)
7. [Verifikasi hasil](#7-verifikasi-hasil)
8. [Hubungkan ke Power BI](#8-hubungkan-ke-power-bi)
9. [Perintah harian](#9-perintah-harian)
10. [Troubleshooting](#10-troubleshooting)
11. [Sumber data & lisensi](#11-sumber-data--lisensi)

---

## 1. Arsitektur & topologi

Semua komponen berjalan di satu laptop. Docker menjalankan tiga *container*; Power BI Desktop
berjalan langsung di Windows dan membaca data dari container PostgreSQL.

```mermaid
flowchart LR
    subgraph Laptop["Laptop (Windows)"]
        direction LR
        subgraph Docker["Docker Desktop — docker-compose.yml"]
            direction TB
            AF["Apache Airflow 2.10.5<br/>scheduler + webserver<br/>localhost:8080"]
            ADB[("PostgreSQL 16<br/>metadata Airflow")]
            DW[("PostgreSQL 16 — aw_dw<br/>skema stg · dw · audit · bi<br/>localhost:5432")]
        end
        SRC[/"data/integrated/<br/>aw_manufacturing_ops_integrated.csv"/]
        PBI["Power BI Desktop<br/>5 halaman dashboard"]
    end

    SRC -- "1. extract (watermark + COPY)" --> AF
    AF -- "2. transform & load (SQL)" --> DW
    AF <-- "status DAG & log" --> ADB
    DW -- "3. import (view skema bi)" --> PBI
```

Versi formal (ArchiMate 3.2, *layered view* TOGAF: Business – Application – Technology):

![Topologi arsitektur platform BI](docs/figures/topology_togaf.png)

| Komponen | Fungsi dalam proyek | Akses |
|---|---|---|
| **Docker Desktop** | Menjalankan 3 container dari satu file `docker-compose.yml` | `docker compose up -d` |
| **PostgreSQL 16 (DW)** | Staging, data warehouse, audit batch, dan view untuk BI | `localhost:5432`, db `aw_dw`, user/pass `dw`/`dw` |
| **PostgreSQL 16 (metadata)** | Menyimpan status DAG, run, dan task Airflow | internal |
| **Apache Airflow** | Menjadwalkan dan memantau pipeline ETL harian | http://localhost:8080, `airflow`/`airflow` |
| **Python 3.12** (pandas, psycopg2) | Ekstraksi file, menjalankan file SQL, cek kualitas data, audit | dipanggil Airflow |
| **SQL** | Pembersihan data, pemuatan dimensi dan fakta | `sql/` |
| **Power BI Desktop** (gratis) | Model semantik, 67 measure DAX, dashboard | `powerbi/…/*.pbip` |

> Kredensial di atas adalah **nilai uji lokal**. Port hanya dibuka ke `127.0.0.1`.

---

## 2. Alur ETL

DAG `aw_dw_pipeline` berjalan setiap hari (`@daily`). Empat tabel fakta dimuat **paralel**,
lalu **data quality gate** menentukan batch sukses atau gagal.

```mermaid
flowchart LR
    E["extract_to_staging<br/>watermark → COPY ke stg"] --> D["load_dimensions<br/>8 dimensi (SCD1 + SCD2)"]
    D --> F1["load_fact_work_order"]
    D --> F2["load_fact_production_routing"]
    D --> F3["load_fact_shipment"]
    D --> F4["load_fact_purchase_order_line"]
    F1 & F2 & F3 & F4 --> Q{"data_quality_gate<br/>16 cek"}
    Q -- lolos --> S["mark_success<br/>audit: SUCCESS"]
    Q -. gagal .-> X["mark_failed<br/>audit: FAILED"]
```

Tampilan di Airflow (semua task hijau; `mark_failed` berstatus *skipped* karena tidak ada yang gagal):

![Grafik DAG di Airflow](docs/figures/airflow_dag_graph.png)

Diagram aktivitas UML lengkap (swimlane: Airflow · modul Python · PostgreSQL):

![Activity diagram ETL](docs/figures/etl_activity_uml.png)

**Ringkasan mekanisme:**

- **Extract inkremental** — hanya baris dengan `modified_date` lebih baru dari *watermark* batch
  sukses terakhir yang diambil. Run pertama otomatis **FULL**, berikutnya **INCREMENTAL**.
- **Transform di dalam database (ELT)** — view `stg.v_clean` membersihkan tipe data, teks, dan nilai kosong;
  SQL di `sql/transform/` memuat dimensi lalu fakta.
- **Load idempoten** — `INSERT … ON CONFLICT DO UPDATE`, jadi menjalankan ulang tidak menggandakan data.
- **Audit & kualitas** — setiap batch tercatat di `audit.etl_batch`; hasil 16 cek di `audit.dq_result`.
  Jika cek **CRITICAL** gagal, batch dihentikan.

---

## 3. Desain data warehouse

**Sumber (OLTP)** — 15 tabel AdventureWorks dari skema Production, Purchasing, dan Sales:

![ERD sumber](docs/figures/erd_source_uml.png)

**Target (DW)** — *fact constellation*: 4 tabel fakta berbagi 8 dimensi (*conformed dimensions*).

![Star schema / fact constellation](docs/figures/star_schema_uml.png)

| Tabel fakta | Grain (1 baris =) | Proses |
|---|---|---|
| `fact_work_order` | satu work order | BP1 |
| `fact_production_routing` | satu langkah routing di work center | BP1 |
| `fact_shipment` | satu baris sales order | BP2 |
| `fact_purchase_order_line` | satu baris purchase order | BP3 |

Dimensi: `dim_date` (role-playing), `dim_product` dan `dim_vendor` (**SCD tipe 2**), `dim_location`,
`dim_scrap_reason`, `dim_ship_method`, `dim_territory`, `dim_customer`.
Tabel fakta dipartisi per tahun (`PARTITION BY RANGE`) dan diberi indeks B-tree + BRIN.

---

## 4. Struktur repositori

```text
.
├── docker-compose.yml          # 3 container: dw-postgres, airflow-db, airflow
├── data/
│   ├── raw/                    # 15 tabel terpilih + raw/adventureworks (70 file OLTP + instawdb.sql)
│   └── integrated/             # dataset gabungan 227.259 baris × 50 kolom (.csv, .parquet)
├── etl/
│   ├── build_integrated_dataset.py   # gabung 15 tabel → 1 dataset (opsional, hasilnya sudah ada)
│   ├── db.py                   # koneksi, eksekusi file SQL, log audit batch
│   ├── extract.py              # watermark + COPY ke staging
│   ├── dq_checks.py            # 16 cek kualitas data
│   └── pipeline.py             # urutan langkah (dipakai DAG & CLI)
├── sql/
│   ├── ddl/01..06_*.sql        # skema stg, dw, audit, bi — dijalankan OTOMATIS saat DB pertama dibuat
│   └── transform/10..24_*.sql  # pemuatan dimensi & 4 fakta
├── airflow/dags/
│   └── aw_dw_pipeline.py       # DAG harian
├── powerbi/AW_Manufacturing_BI/   # proyek Power BI (.pbip): model + 5 halaman
└── docs/figures/               # diagram & screenshot
```

---

## 5. Prasyarat

| Software | Versi yang diuji | Catatan |
|---|---|---|
| [Docker Desktop](https://www.docker.com/products/docker-desktop/) | 4.x (engine 29) | Windows: aktifkan backend **WSL 2** |
| [Git](https://git-scm.com/downloads) | 2.x | untuk clone repo |
| [Power BI Desktop](https://powerbi.microsoft.com/desktop/) | 2.13x+ (gratis) | hanya untuk langkah 8, **khusus Windows** |
| DBeaver / psql *(opsional)* | — | untuk melihat isi database |

Kebutuhan laptop: RAM ≥ 8 GB (disarankan 16 GB), ruang disk kosong ± 5 GB, port **5432** dan **8080** tidak dipakai aplikasi lain.

Tidak perlu memasang Python, PostgreSQL, atau Airflow di laptop — semuanya sudah ada di dalam container.

---

## 6. Instalasi & menjalankan

### Langkah 1 — Clone repo

```powershell
git clone https://github.com/<username>/<nama-repo>.git
cd <nama-repo>
```

> Unduh ZIP dari GitHub juga bisa; ekstrak lalu buka terminal di folder tersebut.

### Langkah 2 — Pastikan Docker berjalan

Buka **Docker Desktop**, tunggu sampai statusnya *Engine running*, lalu cek:

```powershell
docker --version
docker compose version
```

### Langkah 3 — Jalankan stack

```powershell
docker compose up -d
```

Yang terjadi saat pertama kali:

1. Image `postgres:16` dan `apache/airflow:2.10.5-python3.12` diunduh (± 1,5 GB, sekali saja).
2. PostgreSQL DW membuat database `aw_dw` dan **otomatis menjalankan** semua file `sql/ddl/*.sql`
   (skema, tabel, partisi, indeks, view).
3. Airflow menyiapkan database metadata dan membuat user `airflow`/`airflow`.

Cek status (tunggu ± 1–2 menit sampai semua *Up*):

```powershell
docker compose ps
```

![docker compose ps](docs/figures/tools/docker_compose_ps.png)

### Langkah 4 — Buka Airflow

Buka http://localhost:8080 dan login dengan **`airflow` / `airflow`**.

![Daftar DAG di Airflow](docs/figures/tools/airflow_home_crop.png)

### Langkah 5 — Aktifkan dan jalankan DAG

DAG dibuat dalam keadaan **paused**. Di halaman DAGs:

1. Geser toggle di kiri **`aw_dw_pipeline`** sampai biru (aktif).
2. Klik tombol **▶ (Trigger DAG)** di kolom *Actions*.
3. Klik nama DAG → tab **Grid** atau **Graph** untuk memantau. Run pertama (FULL, 227.259 baris)
   selesai dalam ± 15–30 detik.

Atau lewat terminal:

```powershell
docker exec aw-airflow airflow dags unpause aw_dw_pipeline
```

```powershell
docker exec aw-airflow airflow dags trigger aw_dw_pipeline
```

![Grid DAG: semua run sukses](docs/figures/tools/airflow_grid_runs_crop.png)

> **Arti warna:** hijau tua = *success*; merah muda = *skipped* (normal untuk `mark_failed`);
> merah = *failed*; oranye = *upstream_failed*.

<details>
<summary><b>Opsional — demo pemuatan FULL lalu INCREMENTAL</b></summary>

Untuk melihat beda FULL vs INCREMENTAL, muat dulu data sampai tanggal tertentu lewat CLI
(sebelum men-trigger DAG pertama kali):

```powershell
docker exec aw-airflow python -m etl.pipeline --until "2025-01-01"
```

Hasilnya batch 1 FULL (± 161 ribu baris). Setelah itu trigger DAG: batch 2 berjalan INCREMENTAL
dan hanya memuat sisa data (± 66 ribu baris). Run berikutnya mengekstrak 0 baris karena sumber
tidak berubah — bukti pipeline inkremental dan idempoten.

</details>

### Langkah 6 *(opsional)* — Buat Airflow Connection ke DW

Pipeline sudah terhubung ke DW lewat variabel lingkungan `AW_DW_URI` di `docker-compose.yml`,
jadi langkah ini **tidak wajib**. Connection berguna untuk melihat/menguji koneksi dari UI Airflow:

```powershell
docker exec aw-airflow airflow connections add aw_dw --conn-type postgres --conn-host dw-postgres --conn-schema aw_dw --conn-login dw --conn-password dw --conn-port 5432
```

```powershell
docker exec aw-airflow airflow connections test aw_dw
```

Di UI: **Admin → Connections → aw_dw**. Saat menekan **Test**, isi ulang kolom *Password* (`dw`)
karena form edit tidak menampilkan password yang tersimpan.

![Airflow Connection](docs/figures/tools/airflow_connections_crop.png)

---

## 7. Verifikasi hasil

Cek isi data warehouse lewat `psql` di dalam container:

```powershell
docker exec -it aw-dw-postgres psql -U dw -d aw_dw
```

```sql
-- status setiap batch ETL dan hasil cek kualitas
SELECT b.batch_id, b.load_type, b.status, b.rows_extracted,
       sum(CASE WHEN d.passed THEN 1 ELSE 0 END) || '/' || count(d.*) AS dq_lolos
FROM audit.etl_batch b LEFT JOIN audit.dq_result d USING (batch_id)
GROUP BY 1, 2, 3, 4 ORDER BY 1;

-- jumlah baris tabel fakta
SELECT 'fact_work_order', count(*) FROM dw.fact_work_order
UNION ALL SELECT 'fact_production_routing', count(*) FROM dw.fact_production_routing
UNION ALL SELECT 'fact_shipment', count(*) FROM dw.fact_shipment
UNION ALL SELECT 'fact_purchase_order_line', count(*) FROM dw.fact_purchase_order_line;
```

Ketik `\q` untuk keluar. Hasil yang diharapkan:

| Tabel | Jumlah baris |
|---|---|
| `fact_work_order` | 72.591 |
| `fact_production_routing` | 67.131 |
| `fact_shipment` | 121.317 |
| `fact_purchase_order_line` | 8.845 |

Semua batch berstatus **SUCCESS** dengan **16/16** cek kualitas lolos.

![Hasil query psql](docs/figures/tools/psql_dw_check.png)

**Dengan DBeaver:** *New Database Connection* → PostgreSQL → Host `localhost`, Port `5432`,
Database `aw_dw`, Username `dw`, Password `dw`.

---

## 8. Hubungkan ke Power BI

Power BI membaca **view di skema `bi`** (bukan tabel `dw` langsung), sehingga nama kolom rapi dan
model tidak terpengaruh perubahan struktur internal DW.

1. Pastikan stack Docker berjalan dan DAG sudah sukses minimal sekali (langkah 5).
2. Buka `powerbi/AW_Manufacturing_BI/AW_Manufacturing_BI.pbip` dengan Power BI Desktop.
3. Jika diminta kredensial: pilih **Database**, User name `dw`, Password `dw`, level `localhost:5432;aw_dw`.
4. Jika muncul peringatan koneksi tidak terenkripsi, pilih **OK** (aman karena koneksi lokal).
5. Klik **Home → Refresh**.

Kredensial bisa diubah kapan saja di **File → Options and settings → Data source settings**.

<details>
<summary><b>Membangun koneksi manual dari nol (tanpa file .pbip)</b></summary>

1. **Get Data → PostgreSQL database**.
2. Server `localhost:5432`, Database `aw_dw`, mode **Import**.
3. Login dengan akun Database `dw`/`dw`.
4. Di Navigator, centang semua view berawalan `bi.` (8 dimensi + 4 fakta) → **Load**.
5. Di **Model view**, buat relasi dari setiap `*_key` di tabel fakta ke dimensi yang sesuai
   (role-playing date: satu relasi aktif, sisanya nonaktif).

</details>

Dashboard terdiri atas 5 halaman:

| Executive Summary | Produksi (BP1) |
|---|---|
| ![Executive summary](docs/figures/dashboard_1_executive_summary.jpg) | ![Produksi](docs/figures/dashboard_2_produksi.jpg) |
| **Logistik Ekspor (BP2)** | **Procurement (BP3)** |
| ![Logistik ekspor](docs/figures/dashboard_3_logistik_ekspor.jpg) | ![Procurement](docs/figures/dashboard_4_procurement.jpg) |
| **Lintas Proses** | |
| ![Lintas proses](docs/figures/dashboard_5_lintas_proses.jpg) | |

---

## 9. Perintah harian

| Tujuan | Perintah |
|---|---|
| Menyalakan stack | `docker compose up -d` |
| Melihat status | `docker compose ps` |
| Melihat log Airflow | `docker compose logs -f airflow` |
| Menjalankan pipeline dari CLI | `docker exec aw-airflow python -m etl.pipeline` |
| Mematikan (data tetap tersimpan) | `docker compose down` |
| **Reset total** (hapus DW & riwayat Airflow) | `docker compose down -v` |

Data DW dan metadata Airflow disimpan di *Docker volume* (`dw-data`, `airflow-db-data`), jadi tetap
ada setelah laptop dimatikan. File `sql/ddl/*.sql` hanya dijalankan saat volume **pertama kali**
dibuat; jika DDL diubah, jalankan `docker compose down -v` lalu `docker compose up -d`.

**(Opsional) Membangun ulang dataset gabungan** dari 70 file mentah:

```powershell
docker exec -w /opt/project aw-airflow python etl/build_integrated_dataset.py
```

Jika muncul error terkait `pyarrow` (dibutuhkan untuk menulis file `.parquet`), jalankan dengan
Python di laptop:

```powershell
pip install pandas pyarrow
```

```powershell
python etl/build_integrated_dataset.py
```

---

## 10. Troubleshooting

| Gejala | Penyebab & solusi |
|---|---|
| `failed to connect to the docker API … dockerDesktopLinuxEngine` | Docker Desktop belum menyala. Buka Docker Desktop, tunggu *Engine running*. |
| `port is already allocated` (5432 / 8080) | Ada PostgreSQL/aplikasi lain di port itu. Matikan servisnya, atau ubah port kiri di `docker-compose.yml` (mis. `"127.0.0.1:5433:5432"`) dan sesuaikan Power BI/DBeaver. |
| http://localhost:8080 belum bisa dibuka | Airflow masih inisialisasi. Tunggu 1–2 menit; cek `docker compose logs -f airflow`. |
| DAG tidak muncul di Airflow | Tunggu ± 30 detik (scheduler memindai folder DAG), lalu refresh. Cek *Import Errors* di bagian atas halaman. |
| Task `data_quality_gate` merah (failed) | Buka task → tab **Logs** untuk melihat cek mana yang gagal; detail di tabel `audit.dq_result`. |
| Test connection: `no password supplied` | Isi ulang kolom Password di form edit Connection sebelum klik **Test**. |
| Power BI: tabel kosong / error koneksi | Pastikan container `aw-dw-postgres` *healthy* dan DAG sudah sukses, lalu **Refresh**. |
| Linux/macOS: Airflow gagal menulis log | Buat folder log dengan izin tulis: `mkdir -p airflow/logs && chmod 777 airflow/logs`. |

---

## 11. Sumber data & lisensi

- **Data:** [Microsoft AdventureWorks OLTP sample](https://github.com/microsoft/sql-server-samples/tree/master/samples/databases/adventure-works)
  (lisensi MIT). Perusahaan *Adventure Works Cycles* adalah **fiktif**; angka bersifat sintetis dan
  dipakai hanya untuk tujuan pembelajaran. Rentang data di versi ini: 2022–2025.
- **Tools:** PostgreSQL (PostgreSQL License), Apache Airflow (Apache-2.0), Docker Desktop
  (gratis untuk penggunaan pribadi/pendidikan), Power BI Desktop (gratis).
- **Kerangka:** desain mengikuti pendekatan dimensional Kimball dan dipetakan ke fase TOGAF ADM.
