# 📊 Proyek Data Engineering: Pipeline Data Transaksi E-Commerce

**Midterm Stage Update 1: Perancangan Arsitektur dan Penyiapan Infrastruktur Lokal**

| No | Nama Lengkap | NIM |
| :--- | :--- | :--- |
| 1 | **Muhammad Ma'rufil Kurhi** | 241552010002 |
| 2 | **Muhammad Rafi Akbar** | 241552010008 |

**Tanggal:** 30 November 2026

**Lingkungan Eksekusi:** Debian Linux, Docker Engine `v29.10.1`, Docker Compose `v5.8.1`

## 📌 1. Ringkasan Progres

Pada tahap pertama ini (*Midterm Stage Update 1*), tim telah menyelesaikan perancangan arsitektur sistem pemrosesan data dan berhasil membangun lingkungan infrastruktur lokal menggunakan kontainerisasi berbasis **Docker**. Seluruh komponen inti yang mencakup *container runtime*, sistem manajemen basis data relasional, *message broker* untuk *streaming* data, serta penyimpanan terdistribusi telah terpasang, terkonfigurasi, dan berjalan stabil.

## 🏗️ 2. Arsitektur dan Komponen Infrastruktur

Infrastruktur dijalankan secara terisolasi dan terorkestrasi melalui berkas konfigurasi `docker-compose.yml` pada jaringan internal `data-eng-net`. Berikut adalah rincian seluruh teknologi dan komponen yang digunakan:

| Nama Layanan / Teknologi | Versi / Image | Nama Container | Port Aktif | Peran dalam Sistem |
| :--- | :--- | :--- | :--- | :--- |
| **Docker & Docker Compose** | Engine `v29.10.1` / Compose `v5.8.1` | *(Host Runtime)* | - | Platform kontainerisasi dan orkestrasi untuk menjalankan seluruh layanan secara terisolasi. |
| **PostgreSQL** | `postgres:15` | `ecommerce-postgres` | `5432` | Penyimpanan data transaksional dan relasional utama (*OLTP*). |
| **Apache Kafka** | `apache/kafka:latest` | `ecommerce-kafka` | `9092` | *Message broker* (mode KRaft) untuk ingest dan *streaming* event transaksi secara *real-time*. |
| **Hadoop NameNode** | `bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8` | `hadoop-namenode` | `9000`, `9870` | Pengelola metadata sistem berkas terdistribusi (*HDFS*) dan antarmuka pemantauan klaster. |
| **Hadoop DataNode** | `bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8` | `hadoop-datanode` | `9864` | Penyimpanan blok data fisik pada klaster *Hadoop HDFS*. |

## ⚙️ 3. Implementasi dan Pengujian Lingkungan

Proses penyiapan dan verifikasi infrastruktur dilakukan dengan tahapan berikut:

1. **Instalasi Runtime Kontainer:** Pemasangan Docker Engine (`v29.10.1`) dan plugin Docker Compose (`v5.8.1`) beserta dependensi sistem pada Debian.
2. **Konfigurasi Orkestrasi:** Penyesuaian berkas `docker-compose.yml` untuk mengintegrasikan layanan PostgreSQL, Apache Kafka berbasis KRaft, serta klaster Hadoop HDFS (*NameNode* dan *DataNode*).
3. **Verifikasi Status Layanan:** Seluruh kontainer dijalankan menggunakan perintah `docker compose up -d` dan diverifikasi melalui `docker ps` dengan status seluruh kontainer **Up** dan *healthy*.
4. **Uji Coba Fungsional Awal:**
   * **Kafka Broker:** Pengujian pembuatan topik baru bernama `transaksi-ecommerce` melalui utilitas `kafka-topics.sh` pada broker `localhost:9092` berhasil dijalankan tanpa kendala.
   * **Hadoop HDFS:** Verifikasi antarmuka web *NameNode* melalui `http://localhost:9870` mengonfirmasi status klaster **`namenode:9000` (active)** serta *Safemode* dalam keadaan nonaktif dan siap menerima data.

## 📸 4. Bukti Implementasi Infrastruktur

> ![Bukti Implementasi Infrastruktur](./bukti-infrastruktur.png)

* **Kiri (Terminal):** Verifikasi status seluruh kontainer Docker (`docker ps`) dan pembuatan topik `transaksi-ecommerce` pada Apache Kafka.
* **Kanan (Browser):** Antarmuka Web UI Hadoop HDFS NameNode dalam status aktif pada `http://localhost:9870`.

## 🚀 5. Rencana Tahap Selanjutnya

Setelah infrastruktur lokal siap digunakan, pengerjaan pada tahap berikutnya akan difokuskan pada:

* [ ] Pembuatan skema tabel transaksi pada basis data **PostgreSQL**.
* [ ] Pengembangan skrip *producer* (Python) untuk menyimulasikan aliran data transaksi secara *real-time* ke topik Kafka `transaksi-ecommerce`.
* [ ] Pembangunan *data pipeline* (*consumer*) dari Kafka menuju penyimpanan terdistribusi **Hadoop HDFS** dan/atau **PostgreSQL** untuk kebutuhan analisis lebih lanjut.
