# Smart Lending Platform - NestJS Microservices

## Daftar Isi
- [Overview](#overview)
- [Arsitektur](#arsitektur)
- [Struktur Proyek](#struktur-proyek)
- [Prerequisites](#prerequisites)
- [Quick Start dengan Docker Compose](#quick-start-dengan-docker-compose)
- [Konfigurasi](#konfigurasi)
- [API Documentation](#api-documentation)
- [Testing](#testing)
- [Health Checks](#health-checks)
- [Logging dan Observability](#logging-dan-observability)
- [Troubleshooting](#troubleshooting)
- [License](#license)

## Overview

Smart Lending Platform adalah sistem microservices berbasis event-driven untuk enterprise lending yang menggunakan Kafka sebagai message broker. Proyek ini mengimplementasikan alur pengajuan pinjaman (loan application) dengan pola Saga orchestrator pada layanan loan-core.

Sistem ini terdiri dari 7 microservices dan 5 shared libraries yang saling berinteraksi melalui Kafka topics.

### Layanan yang Tersedia
- **API Gateway** - Entry point publik untuk semua request
- **loan-core** - Orchestrator utama dengan Saga pattern (menggunakan NestJS dan PostgreSQL)
- **kyc** - Verifikasi Know Your Customer
- **credit** - Pengecekan skor kredit
- **risk** - Evaluasi risiko pinjaman
- **blacklist** - Pengecekan daftar hitam (blacklist)
- **audit** - Pencatatan audit trail semua transaksi

### Shared Libraries
- **@loan-microservices/common** - DTO, topic constants, service names, Kafka headers
- **@loan-microservices/config** - Shared configuration loader untuk service, Kafka, database, dan gateway
- **@loan-microservices/kafka** - Resilient Kafka client dengan Request-Reply pattern dan Circuit Breaker
- **@loan-microservices/logger** - Structured JSON logging
- **@loan-microservices/events** - Event definitions

## Arsitektur

### Diagram Sistem (Text-Based)

```
                           +------------------+
                           |    Client/User   |
                           +--------+---------+
                                    |
                                    v
                          +-------------------+
                          |   API Gateway     |
                          |   (Port: 3000)    |
                          +--------+----------+
                                   |
                                   | HTTP POST /api/loans/apply
                                   v
                          +-------------------+
                          |    loan-core      |
                          |   (Saga Orchestrator)
                          |   (Port: 3000)   |
                          +--+---+---+---+---+
                             |   |   |   |
                             v   v   v   v
          +------------------+---+---+---+------------------+
          |                  |   |   |   |                  |
          v                  v   v   v   v                  v
    +-----+----+      +-----+--+ | +----+-----+      +-----+----+
    |  kyc     |      | credit | | |  risk     |      |blacklist|
    |(Port:3000)|      |(Port:3000)| |(Port:3000)|      |(Port:3000)|
    +-----+----+      +-----+---+ | +----+-----+      +-----+----+
          |                  |     |       |                  |
          |                  |     v       |                  |
          |                  | +----+-----+                  |
          |                  | |  Kafka   |                  |
          |                  | |(Port:9092)|                  |
          |                  | +-----------+                  |
          |                  |                                |
          v                  v                                v
    +-----+------------------+-------------------------------+----+
    |                        audit                              |
    |                    (Port: 3010)                           |
    +-----------------------------------------------------------+
```

### Alur Proses Pengajuan Pinjaman (Loan Application Flow)

1. Client mengirim POST request ke API Gateway (`/api/loans/apply`)
2. API Gateway meneruskan request ke loan-core
3. loan-core memulai Saga orchestrator
4. Saga mengirimkan event ke Kafka topics secara berurutan:
   - KYC check -> menunggu reply
   - Credit check -> menunggu reply
   - Risk check -> menunggu reply
   - Blacklist check -> menunggu reply
5. Jika semua check berhasil, loan akan di-approve
6. Jika ada yang gagal (misal: blacklist), Saga akan menjalankan compensation pattern
7. Semua aktivitas dicatat oleh audit service

## Struktur Proyek

```
loan-microservices/
├── docker-compose.yml          # Orkestrasi semua services
├── .env.example                # Template environment variables (root)
├── LESSON_LEARNED.md           # Dokumentasi masalah dan solusi
├── LIST_ISSUES.md              # Daftar masalah pada codebase
├── LLM.md                      # Instruksi untuk AI assistant
├── PLAN.md                     # Rencana remediasi sistem
├── Makefile                    # (Deprecated - tidak teruji)
├── run-loan-core-local.sh      # (Deprecated - tidak teruji)
├── audit_logs/                 # Direktori log audit (volume mount)
├── libs/                       # Shared libraries
│   ├── common/                 # DTO, constants, interfaces
│   ├── config/                 # Configuration management
│   ├── events/                 # Event definitions
│   ├── kafka/                  # Kafka client dengan resilience
│   └── logger/                 # Structured logging
└── services/                   # Microservices
    ├── api-gateway/            # Entry point publik
    ├── loan-core/              # Saga orchestrator (NestJS + TypeORM + PostgreSQL)
    ├── kyc/                    # KYC verification
    ├── credit/                 # Credit score check
    ├── risk/                   # Risk evaluation
    ├── blacklist/              # Blacklist check
    └── audit/                  # Audit logging
```

## Prerequisites

Pastikan sistem Anda memiliki software berikut:

- **Docker** & **Docker Compose (v2)** - Wajib, satu-satunya metode yang teruji
- **Node.js 18+** - Opsional, hanya jika ingin development tanpa Docker
- **npm** atau **yarn** - Opsional, hanya untuk development lokal

> **PENTING**: Satu-satunya metode yang teruji dan berfungsi untuk menjalankan proyek ini adalah menggunakan Docker Compose. Makefile dan script run-loan-core-local.sh tidak teruji dan tidak sesuai dengan perubahan terbaru.

## Quick Start dengan Docker Compose

Ini adalah metode yang direkomendasikan dan teruji untuk menjalankan seluruh sistem.

### 1. Persiapan Environment

Copy file `.env.example` ke `.env` dan sesuaikan jika diperlukan:

```bash
cp .env.example .env
```

Atau buat file `.env` dengan isi berikut:

```env
KAFKA_BROKER=kafka:9092
PG_LOAN_USER=loan
PG_LOAN_PASSWORD=loanpass
PG_LOAN_DB=loan_core
PG_LOAN_HOST=pg_loan_core
PG_LOAN_PORT=5432
NODE_ENV=development
```

### 2. Build dan Jalankan Services

```bash
docker compose up --build -d
```

Perintah ini akan:
- Build Docker images untuk semua 7 services
- Start Zookeeper dan Kafka
- Start PostgreSQL database untuk loan-core
- Start semua microservices
- Menggunakan Docker network `app-network` untuk komunikasi antar service

### 3. Verifikasi Sistem Berjalan

Cek status containers:

```bash
docker compose ps
```

Atau cek health check setiap service:

```bash
curl http://localhost:3000/health
```

Expected response:

```json
{
  "status": "ok",
  "service": "api-gateway",
  "timestamp": "2026-05-06T12:39:06.511Z",
  "checks": {
    "services": [
      {
        "service": "loanCore",
        "url": "http://loan-core:3000",
        "status": "up",
        "response": {
          "status": "up",
          "service": "loan-core",
          "checks": {
            "kafka": {
              "status": "up",
              "details": "Kafka broker connected"
            },
            "database": {
              "status": "up",
              "details": "Connected to pg_loan_core:5432/loan_core"
            }
          }
        }
      }
    ]
  }
}
```

### 4. Akses API Gateway

API Gateway tersedia di: **http://localhost:3000**

## Konfigurasi

### Environment Variables

Setiap service memiliki file `.env.example` di direktorinya masing-masing. Berikut adalah variabel yang digunakan:

#### Root (.env)
| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BROKER` | kafka:9092 | Kafka broker address |
| `PG_LOAN_USER` | loan | PostgreSQL username untuk loan-core |
| `PG_LOAN_PASSWORD` | loanpass | PostgreSQL password |
| `PG_LOAN_DB` | loan_core | PostgreSQL database name |
| `PG_LOAN_HOST` | pg_loan_core | PostgreSQL host |
| `PG_LOAN_PORT` | 5432 | PostgreSQL port |
| `NODE_ENV` | development | Node environment |

#### API Gateway (.env)
| Variable | Default | Description |
|----------|---------|-------------|
| `SERVICE_NAME` | api-gateway | Nama service |
| `PORT` | 3000 | Port service |
| `SERVICES_LOAN_CORE` | http://loan-core:3000 | URL loan-core |
| `SERVICES_KYC` | http://kyc:3000 | URL kyc |
| `SERVICES_CREDIT` | http://credit:3000 | URL credit |
| `SERVICES_RISK` | http://risk:3000 | URL risk |
| `SERVICES_BLACKLIST` | http://blacklist:3000 | URL blacklist |
| `SERVICES_AUDIT` | http://audit:3010 | URL audit |

#### loan-core (.env)
| Variable | Default | Description |
|----------|---------|-------------|
| `SERVICE_NAME` | loan-core | Nama service |
| `PORT` | 3000 | Port service |
| `KAFKA_BROKERS` | kafka:9092 | Kafka brokers |
| `KAFKA_CLIENT_ID` | loan-core | Kafka client ID |
| `KAFKA_CONNECTION_TIMEOUT` | 10000 | Kafka connection timeout (ms) |
| `KAFKA_REQUEST_TIMEOUT` | 30000 | Kafka request timeout (ms) |
| `PG_LOAN_HOST` | pg_loan_core | PostgreSQL host |
| `PG_LOAN_PORT` | 5432 | PostgreSQL port |
| `PG_LOAN_USER` | loan | PostgreSQL username |
| `PG_LOAN_PASSWORD` | loanpass | PostgreSQL password |
| `PG_LOAN_DB` | loan_core | PostgreSQL database |

#### Services Lainnya (kyc, credit, risk, blacklist)
| Variable | Default | Description |
|----------|---------|-------------|
| `SERVICE_NAME` | [service-name] | Nama service |
| `PORT` | 3000 | Port service |
| `KAFKA_BROKERS` | kafka:9092 | Kafka brokers |
| `KAFKA_CLIENT_ID` | [service-name] | Kafka client ID |
| `KAFKA_CONNECTION_TIMEOUT` | 10000 | Kafka connection timeout (ms) |
| `KAFKA_REQUEST_TIMEOUT` | 30000 | Kafka request timeout (ms) |

#### audit (.env)
| Variable | Default | Description |
|----------|---------|-------------|
| `SERVICE_NAME` | audit | Nama service |
| `PORT` | 3010 | Port service |
| `KAFKA_BROKERS` | kafka:9092 | Kafka brokers |
| `KAFKA_CLIENT_ID` | audit | Kafka client ID |
| `KAFKA_CONNECTION_TIMEOUT` | 10000 | Kafka connection timeout (ms) |
| `KAFKA_REQUEST_TIMEOUT` | 30000 | Kafka request timeout (ms) |
| `AUDIT_DIR` | /app/audit_logs | Direktori penyimpanan log audit |

## API Documentation

### API Gateway Endpoints

#### 1. Apply for Loan
Memulai pengajuan pinjaman baru.

**Endpoint:** `POST /api/loans/apply`

**Headers:**
```
Content-Type: application/json
```

**Request Body:**
```json
{
  "userId": "string",
  "amount": number,
  "product": "STD",
  "type": "UNSECURED"
}
```

**Fields:**
- `userId` - ID unik user (string)
- `amount` - Jumlah pinjaman (number)
- `product` - Jenis produk pinjaman, contoh: "STD" (string)
- `type` - Tipe pinjaman, contoh: "UNSECURED" atau "SECURED" (string)

**Response Success (200):**
```json
{
  "applicationId": "uuid",
  "status": "APPROVED",
  "userId": "good-user",
  "amount": 1000
}
```

**Response Failure:**
```json
{
  "applicationId": "uuid",
  "status": "REJECTED",
  "reason": "BLACKLISTED"
}
```

Atau jika credit check gagal:
```json
{
  "applicationId": "uuid",
  "status": "REJECTED",
  "reason": "CREDIT_FAIL"
}
```

#### 2. Check Audit Log
Melihat log audit untuk aplikasi tertentu.

**Endpoint:** `GET /api/audit/:applicationId`

**Example:**
```bash
curl http://localhost:3000/api/audit/APP001
```

**Response:**
```json
{
  "applicationId": "APP001",
  "logs": [...]
}
```

Atau bisa juga mengakses file log langsung di:
```
audit_logs/<applicationId>.log
```

Contoh:
```bash
cat audit_logs/b0ee52b4-da1c-4609-b771-b1cdfa822f47.log
```

## Testing

### Test Scenarios

Gunakan `curl` untuk menguji sistem:

#### 1. Approve / Normal Flow
Pengajuan pinjaman yang berhasil (user tidak ada di blacklist):

```bash
curl -X POST http://localhost:3000/api/loans/apply \
  -H "Content-Type: application/json" \
  -d '{"userId":"good-user","amount":1000,"product":"STD","type":"UNSECURED"}'
```

Expected: Loan akan di-approve setelah melewati KYC, credit check, risk check, dan blacklist check.

#### 2. Force Blacklist Fail (Compensation Pattern)
Pengajuan pinjaman yang ditolak karena user ada dalam daftar blacklist (deterministic):

```bash
curl -X POST http://localhost:3000/api/loans/apply \
  -H "Content-Type: application/json" \
  -d '{"userId":"user-bad-1","amount":1000,"product":"STD","type":"UNSECURED"}'
```

Expected: Loan akan ditolak, dan compensation pattern akan dijalankan oleh Saga orchestrator.

#### 3. Check Audit Log
Melihat hasil audit untuk aplikasi:

```bash
curl http://localhost:3000/api/audit/APP001
```

Atau lihat file log:

```bash
cat audit_logs/APP001.log
```

## Health Checks

Setiap service memiliki endpoint health check yang mengembalikan status sistem.

### Endpoint Health Check per Service:

| Service | URL | Description |
|---------|-----|-------------|
| API Gateway | http://localhost:3000/health | Health check gateway (aggregates all services) |
| loan-core | http://localhost:3001/health | Health check loan-core (Kafka + PostgreSQL) |
| audit | http://localhost:3010/health | Health check audit (Kafka) |

**Catatan:** kyc, credit, risk, dan blacklist berjalan di internal Docker network dan tidak diekspos ke host. Health check untuk service-service ini dapat diakses melalui API Gateway yang akan mengaggregate status semua services.

### Format Response Health Check:

```json
{
  "status": "up",
  "service": "loan-core",
  "timestamp": "2026-05-06T10:00:00.000Z",
  "checks": {
    "kafka": {
      "status": "up"
    },
    "database": {
      "status": "up"
    }
  }
}
```

### Docker Healthcheck

Setiap service Docker memiliki `HEALTHCHECK` instruction yang memungkinkan Docker mendeteksi container yang tidak sehat secara otomatis.

## Logging dan Observability

### Structured Logging

Semua service menggunakan `@loan-microservices/logger` untuk structured JSON logging. Format log:

```json
{
  "timestamp": "2026-05-06T10:00:00.000Z",
  "level": "info",
  "service": "loan-core",
  "message": "Loan application started",
  "metadata": {
    "applicationId": "uuid",
    "userId": "good-user"
  }
}
```

### Audit Logging

Service audit mencatat semua aktivitas transaksi ke file log di direktori `audit_logs/`. Setiap aplikasi memiliki file log terpisah berdasarkan `applicationId`.

## Troubleshooting

### Masalah yang Sering Terjadi

#### 1. Kafka Timeout Errors
**Gejala:** Service tidak bisa connect ke Kafka atau timeout saat menunggu reply.

**Solusi:**
- Pastikan Kafka dan Zookeeper sudah berjalan dengan baik (cek `docker compose ps`)
- Cek logs Kafka: `docker compose logs kafka`
- Pastikan `KAFKA_BROKERS` di `.env` sudah benar (default: `kafka:9092`)

#### 2. Docker Build Gagal (DNS Issue)
**Gejala:** Error `EAI_AGAIN registry.npmjs.org` saat build Docker.

**Solusi:**
Gunakan `--network=host` saat build:
```bash
docker build --network=host -f services/loan-core/Dockerfile -t loan-microservices-loan-core:latest .
```

Atau konfigurasi Docker daemon untuk menggunakan DNS server yang benar (8.8.8.8, 1.1.1.1).

#### 3. TypeScript Compilation Errors di Docker
**Gejala:** Build Docker gagal karena TypeScript errors (misal: type assignment errors).

**Solusi:**
- Pastikan type annotations sudah ditambahkan untuk variabel dengan union types
- Cek apakah semua shared libraries sudah di-copy dengan benar di Dockerfile
- Pastikan `tsconfig.json` sudah mengatur `paths` untuk shared libraries

#### 4. Service Tidak Bisa Resolve Shared Libraries
**Gejala:** Error `Cannot find module @loan-microservices/*`

**Solusi:**
- Pastikan `tsconfig.json` di setiap service memiliki `paths` mapping yang benar
- Pastikan Dockerfile melakukan `COPY libs/` ke `/app/libs/`
- Cek apakah `libs/*/package.json` sudah ada

#### 5. Database Connection Error (loan-core)
**Gejala:** loan-core tidak bisa connect ke PostgreSQL.

**Solusi:**
- Pastikan container `pg_loan_core` sudah berjalan
- Cek credentials di `.env`: `PG_LOAN_USER`, `PG_LOAN_PASSWORD`, `PG_LOAN_DB`
- Cek logs: `docker compose logs pg_loan_core`

### Debugging Tips

1. **Cek logs semua services:**
   ```bash
   docker compose logs -f
   ```

2. **Cek logs service tertentu:**
   ```bash
   docker compose logs -f loan-core
   ```

3. **Masuk ke container untuk debugging:**
   ```bash
   docker compose exec loan-core sh
   ```

4. **Cek network connectivity antar container:**
   ```bash
   docker compose exec loan-core ping kafka
   ```

5. **Restart semua services:**
   ```bash
   docker compose down && docker compose up -d
   ```

## License

Lihat file [LICENSE](LICENSE) untuk detail lisensi.

---

### Catatan Tambahan

Proyek ini telah melalui beberapa fase perbaikan (remediation) yang didokumentasikan di:
- [PLAN.md](PLAN.md) - Rencana perbaikan lengkap
- [LESSON_LEARNED.md](LESSON_LEARNED.md) - Catatan masalah dan solusi
- [LIST_ISSUES.md](LIST_ISSUES.md) - Daftar masalah awal codebase

Untuk informasi lebih lanjut tentang cara berkontribusi atau menjalankan proyek, silakan baca dokumen-dokumen tersebut.
