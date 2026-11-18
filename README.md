# Distributed Tracing pada Pipeline Asinkron (Kafka + OpenTelemetry + Jaeger)

Tugas Mandiri — Pengembangan Perangkat Lunak Scalable (PACS262521)
Mohammad Wisam Wiraghina

> **Status:** tahap T1 selesai (kerangka *npm workspaces*, TypeScript, ESLint). Kode layanan belum diimplementasikan.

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
| `infra/`, `scripts/`, `deploy/` | Infrastruktur, skrip uji, dan *deployment* | Belum dibuat |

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
