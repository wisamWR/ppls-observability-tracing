# Distributed Tracing pada Pipeline Asinkron (Kafka + OpenTelemetry + Jaeger)

Tugas Mandiri — Pengembangan Perangkat Lunak Scalable (PACS262521)
Mohammad Wisam Wiraghina

> **Status:** tahap T6 selesai (penanganan error dan *Dead Letter Queue*). Skenario A dan E lulus. Skrip uji beban dan analisis latensi (T7) belum dibuat.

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
| `services/order-service/` | Express 5: `POST /orders`, `GET /healthz`, Kafka *producer* | Selesai (T4) |
| `services/notification-service/` | Kafka *consumer*: *extract* konteks, *span* CONSUMER, log JSON, *commit* manual, validasi, kegagalan acak, DLQ (`publish_order_dlq`) | Selesai (T6) |
| `infra/docker-compose.yml` | Kafka (KRaft), `kafka-init`, Jaeger v2, Kafka UI (profil `ui`) | Selesai (T2) |
| `infra/.env.example` | Contoh seluruh *environment variable* aplikasi | Selesai (T2) |
| `scripts/` | *Workspace* skrip; saat ini berisi `smoke-telemetry.ts` | Sebagian (T3) |
| `deploy/` | Skrip *deployment* EC2 | Belum dibuat |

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
