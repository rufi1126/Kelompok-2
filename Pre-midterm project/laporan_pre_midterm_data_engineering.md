# 📊 Proyek Data Engineering: Pipeline Data Transaksi E-Commerce & Perbankan Syariah

**Midterm Stage Update 2 (Pre-Midterm): Implementasi End-to-End Pipeline (Kafka $\rightarrow$ RustFS Medallion Data Lake $\rightarrow$ Apache Airflow)**

---

## 👥 Anggota Tim

* **Ma'rufil**
* **Rafi**

**Tanggal:** 5 Desember 2026  
**Lingkungan Eksekusi:** Debian Linux, Docker Engine `v29.10.1`, Docker Compose `v5.8.1` (`uts-data-engineering-docker`)

---

## 📌 1. Ringkasan Progres

Melanjutkan *Midterm Stage Update 1* (penyiapan infrastruktur dasar Docker, PostgreSQL, Apache Kafka, dan Hadoop HDFS), pada tahap *Pre-Midterm* ini tim telah menyelesaikan pembangunan **end-to-end data pipeline** yang berjalan secara lokal dan terorkestrasi.

Seluruh alur pemrosesan data telah terintegrasi dari hulu ke hilir:
1. **Simulasi Event Aplikasi Microservices:** Pengiriman data transaksi *e-commerce* dan layanan transfer perbankan syariah ke *message broker* **Apache Kafka** (topik `transaksi-ecommerce`).
2. **Ingesti ke Data Lake (Bronze Layer):** Penarikan data mentah dari Kafka ke penyimpanan objek S3-compatible berbasis **RustFS** dengan penambahan metadata wajib `_ingested_at` dan `_source`.
3. **Transformasi Medallion & Kualitas Data (Silver & Gold Layer):** Pembersihan data, deduplikasi, validasi *Data Quality*, serta agregasi metrik bisnis harian melalui orkestrasi terjadwal dan idempoten menggunakan **Apache Airflow**.

---

## 🏗️ 2. Arsitektur dan Komponen Sistem

Seluruh layanan dijalankan secara terisolasi dan saling terhubung dalam jaringan internal Docker `data-eng-net` melalui berkas konfigurasi `docker-compose.yml`:

| Layanan / Komponen | Image / Teknologi | Nama Container | Port Aktif | Peran dalam Sistem |
| :--- | :--- | :--- | :--- | :--- |
| **Operational DB** | `postgres:15` | `ecommerce-postgres` | `5432` | Basis data relasional transaksional utama (*OLTP*). |
| **Message Broker** | `apache/kafka:latest` | `ecommerce-kafka` | `9092`, `29092` | Jalur ingesti *streaming* event transaksi pada topik `transaksi-ecommerce`. |
| **Data Lake (S3)** | `rustfs/rustfs:latest` | `ecommerce-minio` | `9001`, `9002` | Penyimpanan objek Data Lake (`s3://datalake`) untuk lapisan *Bronze*, *Silver*, dan *Gold*. |
| **Workflow Orchestrator** | `apache/airflow:latest` | `ecommerce-airflow` | `8080` | Orkestrasi ETL *Bronze $\rightarrow$ Silver $\rightarrow$ Gold* secara terjadwal (`@hourly`) dan idempoten. |
| **Hadoop HDFS** | `bde2020/hadoop-namenode` & `datanode` | `hadoop-namenode`, `hadoop-datanode` | `9000`, `9870`, `9864` | Klaster penyimpanan terdistribusi pendukung infrastruktur. |

---

## 🔄 3. Implementasi Alur Data (Medallion Architecture)

### 3.1. Jalur Ingesti Tunggal (`producer_transaksi.py` $\rightarrow$ Kafka $\rightarrow$ `kafka_to_bronze.py`)
* **Producer:** Mengirimkan 20 *event* transaksi berformat JSON (mencakup kategori `Electronics`, `Fashion`, `Groceries`, dan `Islamic_Banking_Transfer` dengan status `SUCCESS` maupun `FAILED`, serta menyertakan 5 ID transaksi duplikat untuk menguji proses deduplikasi) ke topik Kafka `transaksi-ecommerce`.
* **Consumer (Bronze Layer):** Membaca pesan dari topik `transaksi-ecommerce`, menambahkan metadata wajib **`_ingested_at`** (timestamp UTC saat ingesti) dan **`_source`** (`kafka:transaksi-ecommerce`), lalu menyimpannya tanpa perubahan nilai dalam format Parquet ke:
  `s3://datalake/bronze/transactions/date=2026-12-05/batch_055855749061.parquet`.

### 3.2. Transformasi Silver Layer (`bronze_to_silver`)
* Membaca seluruh berkas Parquet mentah pada partisi tanggal eksekusi (`{{ ds }}`).
* Melakukan pembersihan nilai kosong (*null filtering*), standarisasi tipe data (`amount` sebagai numerik `> 0`, `event_timestamp` UTC, dan `status` huruf kapital).
* Melakukan **deduplikasi** berdasarkan `transaction_id` (mempertahankan *record* terbaru berdasarkan `_ingested_at`).
* Menyimpan hasil bersih secara **overwrite** ke partisi `s3://datalake/silver/transactions/date=2026-12-05/data.parquet`.

### 3.3. Validasi Kualitas Data (`data_quality_checks`)
Sebelum data diproses ke lapisan Gold, DAG menjalankan dua pemeriksaan otomatis (*automated assertions*):
1. **Uniqueness Check:** Memastikan jumlah nilai unik `transaction_id` sama dengan total baris pada layer Silver (tidak ada duplikat).
2. **Completeness & Validity Check:** Memastikan kolom `amount` tidak mengandung nilai `NULL` dan seluruhnya bernilai positif (`> 0`).

### 3.4. Agregasi Gold Layer (`silver_to_gold`)
* **Pertanyaan Bisnis yang Dijawab:** *"Berapa total pendapatan (revenue) harian dan jumlah transaksi sukses untuk setiap kategori produk?"*
* Memfilter transaksi dengan status `SUCCESS`, menghitung agregasi jumlah transaksi (`COUNT`) dan total pendapatan (`SUM`) per `product_category`, lalu menyimpan hasilnya secara **overwrite** ke:
  `s3://datalake/gold/daily_category_revenue/date=2026-12-05/data.parquet`.

---

## ✅ 4. Hasil Eksekusi & Pengujian Idempotensi

Pengujian dilakukan dengan menjalankan DAG **`ecommerce_medallion_pipeline`** sebanyak **2 kali** pada partisi tanggal `2026-12-05` (eksekusi terjadwal pukul `13:00:00` dan eksekusi manual ulang pada pukul `13:04:09`).

* **Status Orkestrasi Airflow:** Seluruh *task* (`bronze_to_silver`, `data_quality_checks`, `silver_to_gold`) selesai dengan status **Success** (durasi eksekusi manual `6.83s`) dan seluruh pengecekan kualitas data lolos tanpa error.
* **Bukti Idempotensi:** Melalui strategi *partition overwrite* berbasis tanggal (`date={{ ds }}`), menjalankan ulang DAG tidak menyebabkan duplikasi baris. Dari 20 *event* mentah di Bronze (5 duplikat ID + 5 transaksi `FAILED`), dihasilkan tepat **10 transaksi sukses unik** pada tabel Gold:

| `transaction_date` | `product_category` | `total_transactions` | `total_revenue` (Rp) |
| :--- | :--- | :---: | :---: |
| `2026-12-05` | `Electronics` | 2 | 1.550.000 |
| `2026-12-05` | `Fashion` | 1 | 350.000 |
| `2026-12-05` | `Groceries` | 3 | 2.675.000 |
| `2026-12-05` | `Islamic_Banking_Transfer` | 4 | 1.425.000 |
| **Total** | **Seluruh Kategori** | **10** | **6.000.000** |

---

## 📸 5. Bukti Implementasi Sistem

1. **Ingesti Kafka ke Bronze Layer (`Cuplikan Layar Dari 2026-12-05 13-00-26.jpg`):** Terminal menampilkan pengiriman 20 *event* ke topik `transaksi-ecommerce` dan penyimpanan 20 baris mentah ke layer Bronze RustFS, berdampingan dengan antarmuka web Apache Airflow.
2. **Airflow DAG Overview (`Cuplikan Layar Dari 2026-12-05 13-03-37.png`):** DAG `ecommerce_medallion_pipeline` aktif dengan jadwal per jam (`0 * * * *`) dan seluruh *task* berstatus *Success*.
3. **Uji Idempotensi Re-Run (`Cuplikan Layar Dari 2026-12-05 13-04-21.png`):** Eksekusi manual kedua pada `2026-12-05 13:04:09` berjalan sukses untuk ketiga *task* (`bronze_to_silver`, `data_quality_checks`, `silver_to_gold`).
4. **Output Tabel Gold (`Cuplikan Layar Dari 2026-12-05 13-05-16.png`):** Hasil eksekusi skrip `show_gold_output.py` yang menampilkan ringkasan pendapatan harian per kategori produk dari layer Gold.

---

## 🚀 6. Rencana Pengembangan Menuju UTS (10 Desember 2026)

* [ ] Integrasi langsung dengan aplikasi *microservices* UTS Sistem Terdistribusi serta penambahan jalur ingesti kedua (Debezium CDC dari PostgreSQL atau *application logs* via Filebeat/Logstash).
* [ ] Pembuatan *dashboard* visualisasi interaktif dari tabel Gold serta penyusunan makalah akhir (*paper*).