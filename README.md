# Distributed Tracing pada Pipeline Asinkron (Kafka + OpenTelemetry + Jaeger)

Tugas Mandiri — Pengembangan Perangkat Lunak Scalable (PACS262521)
Mohammad Wisam Wiraghina

> **Status:** tahap T2 selesai (infrastruktur lokal: Kafka, inisialisasi topik, Jaeger v2). Kode layanan belum diimplementasikan.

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
| Tracing | OpenTelemetry JS SDK (instrumentasi manual) → OTLP gRPC |
| Backend tracing | Jaeger v2 |
| Logging | pino (JSON, `trace_id`/`span_id` otomatis) |
| Deployment | Docker Compose (lokal) → EC2 AWS Academy Learner Lab |

## Isi Repositori

| Path | Isi | Status |
|---|---|---|
| `package.json`, `tsconfig*.json`, `eslint.config.js` | Konfigurasi *npm workspaces*, TypeScript (*project references*), dan ESLint | Selesai (T1) |
| `packages/shared/`, `services/*/` | Kerangka paket bersama dan kedua layanan | Kerangka (T1) |
| `infra/docker-compose.yml` | Kafka (KRaft), `kafka-init`, Jaeger v2, Kafka UI (profil `ui`) | Selesai (T2) |
| `infra/.env.example` | Contoh seluruh *environment variable* aplikasi | Selesai (T2) |
| `scripts/`, `deploy/` | Skrip uji dan *deployment* | Belum dibuat |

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
