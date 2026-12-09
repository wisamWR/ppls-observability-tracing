# Distributed Tracing pada Pipeline Asinkron (Kafka + OpenTelemetry + Jaeger)

Tugas Mandiri — Pengembangan Perangkat Lunak Scalable (PACS262521)
Mohammad Wisam Wiraghina

> **Status:** tahap T10 selesai (sisi repositori): seluruh tahap implementasi T1–T9 selesai, dan bukti pengujian terkumpul di `results/`. Skenario A, E, dan G lulus di lingkungan lokal (terminal dan kontainer profil `app`) maupun di instans EC2 `t3.small` (Amazon Linux 2023) di AWS Academy Learner Lab; skenario B, C, D, dan F dijalankan di lingkungan lokal. Penulisan laporan LaTeX dilakukan oleh penyusun.

## Ringkasan

Proyek ini mengimplementasikan *end-to-end distributed tracing* pada komunikasi asinkron berbasis Apache Kafka. Order Service (producer, HTTP) dan Notification Service (consumer) ditulis dalam TypeScript. Konteks lacakan W3C Trace Context (`traceparent`) dipropagasikan secara manual melalui *Kafka record headers*, sehingga satu permintaan HTTP dapat ditelusuri sebagai satu *trace* utuh di Jaeger, termasuk jalur kegagalan menuju *Dead Letter Queue*.

```
POST /orders                     SERVER    order-service
└── publish_order_created        PRODUCER  order-service
    └── process_notification     CONSUMER  notification-service
        └── publish_order_dlq    PRODUCER  notification-service   (hanya saat gagal)
```

## Teknologi

| Komponen | Pilihan |
|---|---|
| Bahasa | TypeScript (Node.js 24 LTS) |
| HTTP | Express 5 |
| Broker | Apache Kafka 4.x (KRaft) |
| Client Kafka | `@confluentinc/kafka-javascript` |
| Tracing | OpenTelemetry JS SDK 3.x (`@opentelemetry/sdk-trace`, instrumentasi manual) → OTLP gRPC |
| Backend tracing | Jaeger v2 |
| Logging | pino (JSON, `trace_id`/`span_id` otomatis) |
| Deployment | Docker Compose (lokal) → EC2 AWS Academy Learner Lab |

## Isi Repositori

| Path | Isi | Status |
|---|---|---|
| `package.json`, `tsconfig*.json`, `eslint.config.js` | Konfigurasi *npm workspaces*, TypeScript (*project references*), dan ESLint | Selesai (T1) |
| `packages/shared/` | Modul bersama: telemetri, logger, *carrier* dan *factory* Kafka, konfigurasi | Selesai (T3) |
| `services/order-service/` | Express 5: `POST /orders`, `GET /healthz`, Kafka *producer*; `Dockerfile` | Selesai (T4, T8) |
| `services/notification-service/` | Kafka *consumer*: *extract* konteks, *span* CONSUMER, log JSON, *commit* manual, validasi, kegagalan acak, DLQ (`publish_order_dlq`); `Dockerfile` | Selesai (T6, T8) |
| `infra/docker-compose.yml` | Kafka (KRaft), `kafka-init`, Jaeger v2, Kafka UI (profil `ui`), kedua layanan (profil `app`) | Selesai (T2, T8) |
| `.dockerignore` | Pengecualian *build context* (repositori) untuk kedua Dockerfile | Selesai (T8) |
| `infra/.env.example` | Contoh seluruh *environment variable* aplikasi | Selesai (T2) |
| `scripts/` | `smoke-telemetry.ts` (T3), `load-test.ts` dan `analyze-latency.ts` (skenario B, C, D, F), `scenarios.ts` (definisi skenario, persentil, CSV) | Selesai (T7) |
| `results/` | Hasil uji per skenario: `run.json`, `requests.csv`, `latency.csv`, `summary.json`, ekspor JSON *trace* acuan (`traces/`); `results/ec2/` berisi bukti *deployment* EC2 (log `setup-ec2.sh` dan `verify-ec2.sh`, lingkungan, *trace* A/E) | Selesai (T7, T10) |
| `deploy/` | `setup-ec2.sh` (instalasi idempoten di EC2 Amazon Linux 2023), `verify-ec2.sh` (pemeriksaan skenario A, E, G), `README.md` (panduan Learner Lab) | Selesai (T9) |

## Prasyarat

- Node.js 24 LTS (npm 11)
- Docker Desktop (untuk Kafka dan Jaeger, mulai tahap T2)

Pemasangan `@confluentinc/kafka-javascript@1.11.0` telah diuji di Windows 11 dengan Node.js 24: *prebuilt binary* (librdkafka 2.16.0) terunduh otomatis tanpa perlu kompilasi, sehingga WSL2 tidak diperlukan.

## Build dan Lint

Perintah berikut sama untuk PowerShell maupun bash:

```
npm install
npm run build      # tsc -b untuk seluruh paket (project references)
npm run lint       # ESLint, termasuk larangan impor instrumentasi otomatis
```

Saat pengembangan, `npm run dev -w services/<nama-layanan>` menjalankan kode sumber TypeScript secara langsung dengan `tsx`. Opsi `--conditions=source` membuat impor `@ppls/shared` diarahkan ke `packages/shared/src`, sehingga paket bersama tidak perlu di-*build* terlebih dahulu.

## Infrastruktur Lokal

| Layanan | Image | Port *host* | Keterangan |
|---|---|---|---|
| `kafka` | `apache/kafka:4.3.2` | 9092 | KRaft satu *node*, heap `-Xms256m -Xmx512m`, pembuatan topik otomatis nonaktif |
| `kafka-init` | `apache/kafka:4.3.2` | — | Membuat `orders.created` (3 partisi, retensi 1 hari) dan `orders.created.dlq` (1 partisi, retensi 7 hari), lalu berhenti |
| `jaeger` | `cr.jaegertracing.io/jaegertracing/jaeger:2.23.0` | 16686, 4317, 4318 | Penyimpanan *in-memory*; OTLP gRPC/HTTP |
| `kafka-ui` (profil `ui`) | `kafbat/kafka-ui:v1.5.0` | 8080 | Opsional |
| `order-service`, `notification-service` (profil `app`) | dibangun dari `services/*/Dockerfile` | 5000 | Untuk *deployment* EC2; lihat bagian Menjalankan dalam Kontainer |

Menjalankan dan memeriksa (PowerShell maupun bash):

```
docker compose -f infra/docker-compose.yml up -d
docker compose -f infra/docker-compose.yml ps -a
docker compose -f infra/docker-compose.yml logs kafka-init
```

`kafka` harus berstatus `healthy`, `kafka-init` berstatus `Exited (0)` dengan log `kafka-init: topics ready`, dan Jaeger UI dapat dibuka di http://localhost:16686. Kafka UI diaktifkan dengan menambahkan `--profile ui` pada perintah `up`. Bila port 8080 sudah dipakai aplikasi lain, atur `KAFKA_UI_PORT` (misalnya `KAFKA_UI_PORT=8081`) di `infra/.env`.

API *query* Jaeger v2 berada di jalur `/api/v3/` (misalnya `http://localhost:16686/api/v3/services`); jalur lama `/api/services` milik Jaeger v1 mengembalikan 404. Untuk menghentikan seluruh layanan, gunakan `docker compose -f infra/docker-compose.yml down`. Karena data Kafka dan Jaeger tidak disimpan di *volume*, perintah ini juga menghapus seluruh pesan dan *trace*.

Berkas `infra/.env.example` memuat seluruh *environment variable* aplikasi beserta nilai bawaannya.

## Modul Bersama (`packages/shared`)

| Berkas | Isi |
|---|---|
| `telemetry.ts` | `initTelemetry()`: `Resource` (`service.name`, `service.version`, `deployment.environment.name`), `TracerProvider` + `BatchSpanProcessor` + OTLP gRPC *exporter*, `W3CTraceContextPropagator`, `AsyncLocalStorageContextManager` |
| `logger.ts` | pino JSON dengan `mixin` yang mengambil `trace_id`, `span_id`, dan `trace_flags` dari *span* aktif |
| `kafka-carrier.ts` | `kafkaHeaderSetter` / `kafkaHeaderGetter` (konversi `Buffer` ↔ `string`) |
| `kafka-client.ts` | *Factory* `Kafka`, *producer* (`acks=-1`), dan *consumer* (`autoCommit: false`, `fromBeginning: true`); log *client* Kafka diteruskan ke pino |
| `config.ts` | Pembacaan dan validasi *environment variable*; nilai tidak valid menghasilkan `ConfigError` |
| `semconv.ts` | Nama atribut *span*; atribut *messaging* mengikuti *semantic conventions* 1.45 (`kafka.offset`, `kafka.message.key`) |
| `shutdown.ts` | Penanganan `SIGINT`/`SIGTERM`; *hook* dijalankan terbalik sehingga `provider.shutdown()` berjalan paling akhir |

Paket OpenTelemetry memakai SDK 3.x. Pada versi ini `@opentelemetry/sdk-trace-node` dan `@opentelemetry/sdk-trace-base` sudah *deprecated* dan digantikan oleh `@opentelemetry/sdk-trace` (kelas `TracerProvider`, *span processor* diberikan lewat opsi konstruktor).

### Uji asap telemetri

Dengan infrastruktur berjalan, perintah berikut membuat dua *span*, menguji *inject*/*extract* melalui *header* bertipe `Buffer`, lalu memeriksa hasilnya melalui API Jaeger:

```
npm run smoke:telemetry -- order-service
npm run smoke:telemetry -- notification-service
```

Keluaran yang diharapkan adalah tiga baris `PASS` dan kode keluar 0. Layanan yang diuji kemudian muncul pada daftar *Service* di Jaeger UI.

## Order Service

Menjalankan (infrastruktur harus sudah berjalan):

```
npm run dev -w services/order-service
```

Bila `infra/.env` ada, berkas tersebut dimuat otomatis (opsi `--env-file-if-exists` Node.js); bila tidak ada, nilai bawaan dipakai.

Mengirim pesanan, varian bash:

```bash
curl -X POST http://localhost:5000/orders -H "Content-Type: application/json" \
     -d '{"order_id":"ORD-1001","item":"Buku Diktat Scalable","amount":150000}'
```

Varian PowerShell (`curl` pada Windows PowerShell 5.1 adalah alias `Invoke-WebRequest`, sehingga dipakai `Invoke-RestMethod`):

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:5000/orders -ContentType "application/json" `
  -Body '{"order_id":"ORD-1001","item":"Buku Diktat Scalable","amount":150000}'
```

| Kondisi | Respons | *Span* |
|---|---|---|
| *Body* berupa objek JSON | `202 Accepted` berisi `order_id`, `trace_id`, dan partisi Kafka | `POST /orders` (SERVER) → `publish_order_created` (PRODUCER) |
| *Body* bukan JSON atau bukan objek | `400 Bad Request` | `POST /orders` saja; status tidak `ERROR` (4xx bukan error pada *span* SERVER) |
| Kafka tidak dapat dijangkau | `503 Service Unavailable` setelah ±10 detik (`message.timeout.ms`) | Kedua *span* berstatus `ERROR` dengan *exception event* |

Validasi aturan bisnis (misalnya `amount <= 0`) sengaja tidak dilakukan di sini, sehingga pesanan dengan `amount: -1` tetap diterima (202) dan baru ditolak oleh Notification Service. `GET /healthz` tidak dilacak agar Jaeger tidak dipenuhi *trace* pemeriksaan kesehatan.

`trace_id` pada respons dapat langsung dibuka di Jaeger UI: `http://localhost:16686/trace/<trace_id>`. Isi *header* `traceparent` pada pesan Kafka dapat diperiksa dengan:

```
docker compose -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders.created --from-beginning --property print.headers=true --property print.key=true
```

Pada Git Bash, awali perintah tersebut dengan `MSYS_NO_PATHCONV=1` agar jalur `/opt/kafka/...` tidak diubah menjadi jalur Windows.

## Notification Service

Menjalankan di terminal terpisah (infrastruktur harus sudah berjalan):

```
npm run dev -w services/notification-service
```

Untuk setiap pesan dari `orders.created`, layanan ini:

1. merekonstruksi konteks induk dari *header* `traceparent` dengan `propagation.extract()` dan `kafkaHeaderGetter`;
2. membuat *span* `process_notification` (CONSUMER) sebagai anak `publish_order_created`, dengan atribut `messaging.*`, `kafka.offset`, `order.id`, dan `app.queue_delay_ms` (waktu mulai proses dikurangi *timestamp* `CreateTime` pesan);
3. menyimulasikan pengiriman notifikasi dengan jeda acak `PROCESSING_DELAY_MIN_MS`–`PROCESSING_DELAY_MAX_MS`;
4. memvalidasi pesanan dan menyimulasikan kegagalan acak dengan peluang `FAILURE_RATE`;
5. melakukan *commit offset* secara manual (`offset + 1`) setelah pemrosesan berhasil, lalu mencatat log `Notification processed successfully`. Bila pemrosesan gagal, pesan dipindahkan ke DLQ (lihat bagian Penanganan Error dan DLQ).

Tiga partisi diproses paralel, satu pesan dalam satu waktu per partisi. Pesan yang terkirim saat layanan mati diproses ketika layanan berjalan kembali, sedangkan pesan yang sudah di-*commit* tidak diproses ulang.

### Skenario A

Dengan kedua layanan berjalan, kirim satu pesanan (lihat bagian Order Service), lalu buka `trace_id` dari respons di Jaeger UI. Hasil yang diharapkan:

```
POST /orders                     SERVER    order-service
└── publish_order_created        PRODUCER  order-service
    └── process_notification     CONSUMER  notification-service
```

Nilai `trace_id` pada log JSON Notification Service sama dengan Trace ID di Jaeger, dan `span_id`-nya sama dengan *span* `process_notification`. *Offset* yang telah di-*commit* dapat diperiksa dengan:

```
docker compose -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group notification-service
```

## Penanganan Error dan DLQ

Seluruh kegagalan pemrosesan langsung dipindahkan ke topik `orders.created.dlq` tanpa *retry*:

| Jenis error | Pemicu |
|---|---|
| `DeserializationError` | Nilai pesan bukan objek JSON |
| `ValidationError` | `order_id` atau `item` kosong, `amount` bukan angka, atau `amount <= 0` |
| `SimulatedProcessingError` | Kegagalan acak dengan peluang `FAILURE_RATE` (0–1, bawaan 0) |

Validasi berada di Notification Service, bukan di Order Service, sehingga pesanan tidak valid tetap diterima (202) dan jalur kegagalan dapat didemonstrasikan. Urutan penanganan mengikuti rancangan bagian 8.2:

1. `recordException` pada *span* `process_notification` (*exception event*);
2. status *span* `ERROR` beserta pesan error;
3. atribut `error.type` berisi nama kelas error;
4. log JSON tingkat `error` (`Failed to process notification, message moved to DLQ`) dengan `trace_id`/`span_id` *span* `process_notification`;
5. *span* `publish_order_dlq` (PRODUCER, anak `process_notification`) yang mengirim *key* dan nilai pesan asli ke DLQ dengan *header* berikut:

| Header | Isi |
|---|---|
| `traceparent` / `tracestate` | Konteks *span* `publish_order_dlq` |
| `x-error-type` | Nama kelas error |
| `x-error-message` | Pesan error |
| `x-original-topic` | Topik asal (`orders.created`) |
| `x-original-partition` | Partisi asal |
| `x-original-offset` | *Offset* asal |
| `x-failed-at` | Waktu kegagalan (ISO 8601 UTC) |

6. *commit offset* pesan asli hanya setelah DLQ mengonfirmasi penerimaan (`acks=all`), lalu log `Message published to DLQ and offset committed`;
7. *span* `process_notification` diakhiri.

Bila publikasi ke DLQ gagal, *span* `publish_order_dlq` berstatus `ERROR`, log tingkat `fatal` (`Failed to publish message to DLQ, offset not committed`) dicatat, dan *offset* tidak di-*commit*. *Client* Kafka kemudian kembali ke *offset* tersebut sehingga pesan dibaca ulang (kira-kira setiap 10 detik, sesuai `message.timeout.ms`) sampai DLQ dapat dijangkau. Hal ini adalah pengiriman ulang *at-least-once* agar tidak ada pesan yang hilang, bukan *retry* atas kegagalan bisnis.

### Skenario E

Dengan kedua layanan berjalan, kirim dua pesanan tidak valid (bash):

```bash
curl -X POST http://localhost:5000/orders -H "Content-Type: application/json" \
     -d '{"order_id":"ORD-E01","item":"Buku Diktat Scalable","amount":-1}'
curl -X POST http://localhost:5000/orders -H "Content-Type: application/json" \
     -d '{"order_id":"ORD-E02","amount":50000}'
```

Varian PowerShell:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:5000/orders -ContentType "application/json" `
  -Body '{"order_id":"ORD-E01","item":"Buku Diktat Scalable","amount":-1}'
Invoke-RestMethod -Method Post -Uri http://localhost:5000/orders -ContentType "application/json" `
  -Body '{"order_id":"ORD-E02","amount":50000}'
```

Hasil yang diharapkan untuk setiap `trace_id` pada respons:

```
POST /orders                     SERVER    order-service
└── publish_order_created        PRODUCER  order-service
    └── process_notification     CONSUMER  notification-service   [ERROR, exception event]
        └── publish_order_dlq    PRODUCER  notification-service
```

Log `error` Notification Service memuat `trace_id` yang sama dengan Trace ID di Jaeger dan `span_id` milik `process_notification`. Isi DLQ beserta *header*-nya diperiksa dengan:

```
docker compose -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders.created.dlq --from-beginning --property print.headers=true --property print.key=true --property print.offset=true
```

Nilai `traceparent` pada pesan DLQ memuat Trace ID asal dan *span ID* `publish_order_dlq`. `DeserializationError` dapat diuji dengan mengirim teks biasa langsung ke topik (`kafka-console-producer.sh --topic orders.created`); karena pesan tersebut tidak membawa `traceparent`, *span* `process_notification` menjadi *root* *trace* baru. `SimulatedProcessingError` diuji dengan menjalankan Notification Service memakai `FAILURE_RATE=1` (atau nilai lain di `infra/.env`).

## Uji Beban dan Analisis Latensi

| Skenario | Beban | Kondisi Notification Service |
|---|---|---|
| B | 100 permintaan, laju ±10/detik (*open loop*) | Berjalan, `FAILURE_RATE=0` |
| C | 300 permintaan sekaligus, konkurensi 50 (*closed loop*) | Berjalan, `FAILURE_RATE=0` |
| D | 50 permintaan, laju ±10/detik | Dihentikan saat permintaan dikirim, lalu dijalankan kembali |
| F | 200 permintaan, laju ±10/detik | Berjalan, `FAILURE_RATE=0.05` |

Langkah (PowerShell maupun bash), dengan infrastruktur dan Order Service berjalan:

```
npm run load-test -- B          # kirim beban, tunggu lag consumer group = 0
npm run analyze-latency -- B    # ambil trace dari Jaeger, hitung persentil
```

`load-test` memeriksa prasyarat sebelum mengirim: Order Service menjawab `GET /healthz`, *consumer group* memiliki anggota aktif (B, C, F) atau tidak memiliki anggota (D), dan *lag* awal 0. Setelah seluruh permintaan terkirim, skrip menunggu sampai *lag* `orders.created` menjadi 0. Pada skenario D, skrip mencetak `Backlog created: start the Notification Service now`, lalu menunggu (maksimal 10 menit) sampai Notification Service dijalankan kembali dan *backlog* habis. Nilai `FAILURE_RATE` merupakan konfigurasi Notification Service sehingga harus diatur saat layanan tersebut dijalankan, misalnya `FAILURE_RATE=0.05` di `infra/.env` atau, pada bash, `FAILURE_RATE=0.05 npm run dev -w services/notification-service` (PowerShell: `$env:FAILURE_RATE="0.05"; npm run dev -w services/notification-service`).

`analyze-latency` mengambil *trace* `order-service` (operasi `POST /orders`) dalam rentang waktu skenario dari `GET /api/v3/traces`, memilih *trace* lengkap (R = `POST /orders`, P = `publish_order_created`, C = `process_notification`), dan menghitung lima metrik rancangan bagian 9.1 dengan persentil *nearest-rank*. Atribut `app.queue_delay_ms` (waktu mulai proses dikurangi `CreateTime` pesan) ikut diringkas sebagai pembanding. Skrip keluar dengan kode 1 bila jumlah *trace* lengkap kurang dari jumlah permintaan yang diterima.

| Berkas di `results/<skenario>/` | Isi |
|---|---|
| `run.json` | Parameter, rentang waktu, jumlah status HTTP, latensi sisi *client*, jumlah pesan baru di DLQ |
| `requests.csv` | Satu baris per permintaan: `order_id`, waktu kirim, status, latensi *client*, `trace_id`, partisi |
| `latency.csv` | Satu baris per *trace* lengkap: kelima metrik (ms), status, jenis error, jumlah *span* DLQ |
| `summary.json` | Jumlah *trace* (lengkap, error, per jenis error, dengan *span* DLQ) dan statistik per metrik |
| `traces/*.json` | Ekspor OTLP JSON *trace* acuan dari `GET /api/v3/traces/{id}` (median dan maksimum *queueing delay*, contoh error), cadangan karena Jaeger menyimpan data di memori |

### Hasil (lokal)

Dijalankan pada 6 Desember 2026 di satu mesin Linux (Intel i3-3240, 4 *thread*, RAM 7,6 GB; Debian 13, Node.js 24.23.0, Docker 26.1). Seluruh permintaan diterima (202) dan seluruh *trace* lengkap: B 100/100, C 300/300, D 50/50, F 200/200.

| Skenario | Metrik (ms) | P50 | P95 | P99 | Min | Maks | Rata-rata |
|---|---|---|---|---|---|---|---|
| B | Latensi HTTP | 9,1 | 10,6 | 20,1 | 8,3 | 20,5 | 9,4 |
| B | Latensi publikasi | 8,0 | 9,1 | 12,6 | 7,6 | 17,7 | 8,3 |
| B | *Queueing delay* | 204,1 | 774,9 | 873,2 | 2,3 | 875,1 | 258,2 |
| B | Waktu pemrosesan | 167,9 | 288,2 | 299,0 | 52,3 | 331,4 | 167,2 |
| B | Latensi *end-to-end* | 376,6 | 944,9 | 1.056,3 | 86,8 | 1.088,2 | 434,3 |
| C | Latensi HTTP | 20,0 | 52,2 | 54,0 | 3,9 | 55,5 | 24,1 |
| C | Latensi publikasi | 19,3 | 51,5 | 53,1 | 3,4 | 54,8 | 23,3 |
| C | *Queueing delay* | 12.350,5 | 23.684,6 | 25.203,1 | -25,9 | 25.484,2 | 12.377,2 |
| C | Waktu pemrosesan | 187,9 | 286,2 | 298,1 | 51,9 | 301,7 | 179,6 |
| C | Latensi *end-to-end* | 12.494,6 | 23.847,9 | 25.425,0 | 270,1 | 25.752,8 | 12.580,5 |
| D | Latensi HTTP | 8,3 | 8,6 | 9,8 | 7,3 | 9,8 | 8,3 |
| D | Latensi publikasi | 7,6 | 7,9 | 8,3 | 6,8 | 8,3 | 7,6 |
| D | *Queueing delay* | 39.816,2 | 42.562,4 | 42.801,2 | 38.458,5 | 42.801,2 | 40.359,9 |
| D | Waktu pemrosesan | 207,1 | 282,7 | 293,0 | 53,3 | 293,0 | 195,0 |
| D | Latensi *end-to-end* | 40.006,0 | 42.772,4 | 43.017,1 | 38.640,4 | 43.017,1 | 40.562,8 |
| F | Latensi HTTP | 8,3 | 10,5 | 12,6 | 7,2 | 17,6 | 8,6 |
| F | Latensi publikasi | 7,6 | 9,5 | 11,8 | 6,8 | 16,9 | 7,9 |
| F | *Queueing delay* | 433,5 | 864,6 | 932,6 | 3,7 | 1.009,5 | 470,7 |
| F | Waktu pemrosesan | 180,0 | 286,8 | 298,6 | 49,7 | 304,2 | 175,7 |
| F | Latensi *end-to-end* | 635,1 | 1.046,9 | 1.135,7 | 110,8 | 1.248,8 | 654,6 |

Catatan:

- **B.** Partisi terisi merata (33/33/34) dan hingga tiga pesan diproses paralel. Setiap partisi menerima ±3,3 pesan/detik dengan waktu proses rata-rata ±167 ms (utilisasi ±56%), sehingga variasi waktu proses acak 50–300 ms sudah menimbulkan antrean pendek; *queueing delay* P95 ±0,8 detik.
- **C.** *Queueing delay* mendominasi latensi *end-to-end* (P95 ±23,7 detik dibandingkan waktu pemrosesan P95 ±0,3 detik): 300 pesan masuk dalam ±0,7 detik, sedangkan *backlog* baru habis ±26 detik kemudian (*throughput* terukur ±11 pesan/detik). Walaupun pembagian partisi tidak merata (99/110/91 pesan untuk partisi 0/1/2), ketiga partisi terkuras hampir bersamaan (*queueing delay* maksimum 25,5/24,9/25,3 detik), sehingga laju per partisi saling terkait: satu pesan per partisi memakan ±226–278 ms, lebih lama dari waktu proses rata-rata ±180 ms. Selisihnya diduga berasal dari sumber daya bersama di satu proses *consumer* (*event loop*, pengambilan pesan, dan *commit offset* sinkron setelah setiap pesan). Satu *trace* memiliki *queueing delay* negatif (−25,9 ms): *consumer* sudah menerima pesan (`app.queue_delay_ms` = 9 ms) sebelum *span* `publish_order_created` berakhir, karena *callback* konfirmasi *broker* tertunda di *event loop* Order Service yang sedang melayani 50 permintaan bersamaan. Kedua layanan memakai jam yang sama, sehingga hal ini bukan *clock skew*. Nilai mentah dipertahankan.
- **D.** *Consumer* dijalankan kembali ±40 detik setelah pengiriman; seluruh 50 pesan tetap diproses dengan *queueing delay* 38,5–42,8 detik, sedangkan waktu pemrosesan tidak berubah.
- **Resolusi waktu.** SDK OpenTelemetry JS mengambil waktu mulai *span* dari `Date.now()` (resolusi 1 ms), sedangkan waktu selesai dihitung dari waktu mulai ditambah durasi `performance.now()` (sub-milidetik). Durasi satu *span* (latensi HTTP, publikasi, waktu pemrosesan) karena itu presisi, sedangkan metrik lintas *span* (*queueing delay*, *end-to-end*) memiliki resolusi ±1 ms.
- **F.** 12 dari 200 *trace* (6%) berstatus `ERROR` dengan `SimulatedProcessingError`; jumlah ini sama dengan jumlah *span* `publish_order_dlq` (12) dan jumlah pesan baru di `orders.created.dlq` (12). Nilai harapan 5% (10 pesan) masih dalam variasi binomial (simpangan baku ±3).

## Menjalankan dalam Kontainer (profil `app`)

Profil `app` menjalankan kedua layanan sebagai kontainer di jaringan Docker yang sama dengan Kafka dan Jaeger. Profil ini ditujukan untuk *deployment* EC2; saat pengembangan lokal, layanan tetap dijalankan di terminal. Hentikan terlebih dahulu layanan yang berjalan di terminal (port 5000 dan *consumer group* yang sama), lalu jalankan (PowerShell maupun bash):

```
docker compose -f infra/docker-compose.yml --profile app up -d --build
docker compose -f infra/docker-compose.yml --profile app ps
docker compose -f infra/docker-compose.yml logs -f notification-service
```

| Aspek | Keterangan |
|---|---|
| Image | *Multi-stage* dari `node:24.23.0-trixie-slim`: tahap pertama mengompilasi `packages/shared` dan layanan dengan `tsc`, tahap kedua hanya memuat dependensi produksi dan hasil kompilasi (±300 MB per image). *Build context* adalah akar repositori. |
| Alamat Kafka dan OTLP | Ditetapkan di `docker-compose.yml` menjadi `kafka:29092` dan `http://jaeger:4317` (*listener* internal), sehingga nilai `localhost` pada `infra/.env` tidak berpengaruh pada kontainer. |
| Variabel lain | `DEPLOYMENT_ENV`, `FAILURE_RATE`, `PROCESSING_DELAY_*`, `LOG_LEVEL`, nama topik, dan *consumer group* diambil dari `infra/.env` (substitusi variabel Compose) dengan nilai bawaan yang sama seperti bagian 12 rancangan. |
| Urutan start | Kedua layanan menunggu `kafka-init` selesai dengan sukses (topik sudah ada). |
| Kesehatan | `order-service` memiliki *healthcheck* `GET /healthz`. |
| Penghentian | `docker compose stop` mengirim `SIGTERM`; *consumer* keluar dari *group*, *producer* ditutup, dan *span* yang tersisa dikirim sebelum proses berakhir (kode keluar 0). Kontainer berjalan sebagai pengguna `node` (bukan root) dengan `init: true`. |

Untuk mengirim beban ke kontainer, `npm run load-test` dan `npm run analyze-latency` tetap dijalankan dari *host* karena port 5000, 9092, dan 16686 dipublikasikan.

## Deployment ke EC2

Panduan lengkap ada di [`deploy/README.md`](deploy/README.md). Ringkasnya: buat instans `t3.medium` (atau `t3.small`, yang dipakai pada pengujian) Amazon Linux 2023 (*security group*: 22, 5000, 16686 dari IP penyusun), salin repositori ke `/opt/ppls-observability-tracing` (repositori privat: lewat `scp`, atau `git clone` dengan token baca-saja), lalu jalankan:

```bash
sudo bash /opt/ppls-observability-tracing/deploy/setup-ec2.sh
bash /opt/ppls-observability-tracing/deploy/verify-ec2.sh
```

`setup-ec2.sh` idempoten sehingga dapat dijalankan ulang setelah *sandbox* Learner Lab ter-*reset* atau untuk memperbarui versi. `verify-ec2.sh` menjalankan skenario A dan E serta mencocokkan `trace_id` log dengan Jaeger (G), lalu mencetak `PASS`/`FAIL`.

## Rencana Menjalankan (setelah implementasi)

```
docker compose -f infra/docker-compose.yml up -d
npm install
npm run dev -w services/order-service          # terminal 1
npm run dev -w services/notification-service   # terminal 2
curl -X POST http://localhost:5000/orders -H "Content-Type: application/json" \
     -d '{"order_id":"ORD-1001","item":"Buku Diktat Scalable","amount":150000}'
```

Jaeger UI: http://localhost:16686
