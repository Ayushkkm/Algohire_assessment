# ParikshaHub — Saptagiri State Recruitment Board Platform

Event-driven, fault-tolerant exam lifecycle platform (Application → Fee Payment → Deterministic Allocation → Admit Cards → Resumable Scan Ingestion → Scoring & Normalisation → Timed Result Publication → Multi-channel Notifications & Department Webhooks).

## One-Command Setup

### Option A: Docker Compose (Recommended for Reviewers)
Requires only Docker + Docker Compose:
```bash
docker compose up --build
```
This starts PostgreSQL 16, Redis 7, MinIO (S3), all 5 microservices, API Gateway (`:4000`), Simulators (`:4010`), 2x `admit-worker`, 2x `scoring-worker`, `notification-worker`, React/Vite UI (`:5173`), and seeds demo data automatically.

### Option B: Zero-Docker Local Mode (Node.js 20+ only)
```bash
npm install
npm run build
npm run dev:local
```
In a second terminal, start the React UI:
```bash
npm run dev --workspace=@parikshahub/frontend
```
Open `http://localhost:5173`.

---

## Running Tests, Scenario Runner & Load Test

- **Automated Test Suite (Vitest — all 18 scenarios + randomized invariants 2–4 + isolation):**
  ```bash
  npm test
  ```
- **CLI Scenario Runner (repeatable from seed):**
  ```bash
  npm run scenario -- --scenario all --seed 42
  npm run scenario -- --scenario 4 --seed 42
  ```
- **Result Lookup Load Test (with `scoring-service` stopped):**
  ```bash
  npm run loadtest
  ```

---

## Scaling Workers

- **Docker:**
  ```bash
  docker compose up -d --scale admit-worker=4 --scale scoring-worker=4
  ```
- **Local:** Run additional worker processes in separate terminals:
  ```bash
  npx tsx workers/admit-worker/src/index.ts
  npx tsx workers/scoring-worker/src/index.ts
  ```
  Killing any worker mid-run (`Ctrl+C` / `SIGKILL`) leaves un-acked messages in the Redis Streams Pending Entry List (PEL), which surviving workers reclaim automatically via `XAUTOCLAIM`.

---

## Demo Logins

| Role | Email | Password |
| --- | --- | --- |
| Admin / Controller | `admin@ssrb.gov.in` | `admin123` |
| Candidate 1 | `candidate1@example.com` | `pass123` |
| Helpdesk | `helpdesk@ssrb.gov.in` | `help123` |
| Human Reviewer | `reviewer@ssrb.gov.in` | `review123` |
| Scanning Hub | `hub1@ssrb.gov.in` | `hub123` |
| Department 1 | `dept1@ssrb.gov.in` | `dept123` |

---

## Links & Documentation Index

- **Live Deployment:** https://algohire-assessment.onrender.com
- **Walkthrough Video:** https://drive.google.com/file/d/1IfXA5cXt_KWT563SimzyCY4donLVfSgF/view?usp=sharing
- **Solution & Architecture:** [`docs/solution.md`](docs/solution.md)
- **OpenAPI Specification:** [`docs/openapi.yaml`](docs/openapi.yaml)
- **Events & Queues Catalogue:** [`docs/events.md`](docs/events.md)
- **Operations & Scaling Runbook:** [`docs/operations.md`](docs/operations.md)
