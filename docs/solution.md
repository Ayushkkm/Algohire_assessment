# ParikshaHub — Solution Document

## 1. Derived Requirements & Invariants

From the problem brief and stakeholder interviews, we derived the following hard system requirements:

1. **Financial & Objection Integrity (Invariant 1):** Exam fee (₹500, or full waiver) is charged at most once per applicant. Answer key objection fee (₹100/question) is refunded **exactly once** if upheld. Payment gateway timeouts, duplicate callbacks, and callback-vs-status-query disagreements are reconciled idempotently.
2. **Deterministic, Capacity-Safe Allocation (Invariants 2 & 3):** No `(centre, shift)` ever exceeds `totalSeats` or `groundFloorSeats` for PwD candidates. Allocation is strictly deterministic (ordered by `appliedAt ASC, candidateId ASC`). Centre cancellations move **only** affected candidates without disturbing anyone else.
3. **Admit Card Priority & QR Validity (Invariant 8):** Photo updates and centre-cancellation reissues jump ahead of bulk runs via a high-priority queue (`stream:admit:high`). Any replaced or withdrawn admit card immediately fails verification everywhere, including `/api/qr/verify`.
4. **Resumable, Deduplicated Scan Ingestion (Invariant 4):** District hubs upload batches resumable by `batchHash` and deduplicated by `sheetHash`. Corrupt images are routed to DLQ (`stream:dlq`) without blocking healthy sheets. Unreadable sheets go to a human review queue. Late/out-of-order absent attendance flags and invalidates any uploaded sheet for that candidate.
5. **Versioned Scoring, Normalisation & Traceability (Invariant 5 & 7):** Every mark traces to `sheetImageKey`, `answerKeyVersion`, and `normalisationVersion`. Answer keys support multiple correct answers and dropped questions (+1 to all). Post-publication corrections create a new numbered revision with a reason.
6. **Gated Publication & Resilient Read Model (Invariant 6):** Results cannot be published while any sheet is in `HUMAN_REVIEW` or `UPLOADED`. Nobody can read results before `publishAt` (enforced via injectable `SystemClock`). Lookups are served from a Redis/Broker read model that survives `scoring-service` being stopped.
7. **Guaranteed Non-Duplicate Notifications (Invariant 9):** SMS (100/sec rate limit, 2% silent drop) is reconciled; dropped messages fall back to WhatsApp. Unique constraint `(dedupKey, channel)` prevents duplicates on the same channel. Department webhooks are HMAC-SHA256 signed and retried with backoff until recovery.
8. **Candidate Data Isolation (Invariant 10):** Candidates can only view their own profile, admit card, score, and result.

---

## 2. Conflicts & Open Questions Resolved

| Conflict / Open Question | Stakeholders | Decision & Reasoning |
| --- | --- | --- |
| **Unreadable sheets vs. scoring progress** | Scanning agency vs. Board chairman | Scoring of readable sheets proceeds immediately without waiting for the 3,000 unreadable sheets. However, **final result publication** (`POST /results/publish`) blocks (`409 Conflict`) until `HUMAN_REVIEW` count reaches 0, satisfying Invariant 6. |
| **Payment callback vs. status query disagreement** | Finance | Callbacks are processed idempotently (`WHERE status = 'PENDING'`). If a gateway times out, `/payments/:id/reconcile` queries the gateway status API as the tie-breaker and reconciles atomically. |
| **SMS 2% silent drop vs. WhatsApp cost/late receipts** | IT cell | Primary dispatch uses cheaper SMS (respecting 100/sec back-pressure). A reconciliation consumer (`stream:notify:reconcile`) checks SMS delivery status and triggers WhatsApp **only** for dropped/failed messages, minimizing cost while guaranteeing >=1 channel delivery. |
| **Deterministic tie-breaking in allocation** | Controller of examinations | Ties in `appliedAt` are broken deterministically by `candidateId ASC`, and centres/shifts are iterated in sorted `centreId ASC, shiftId ASC` order so re-runs are 100% identical. |
| **Normalisation edge case (`shiftStdDev == 0`)** | Subject experts | If all candidates in a shift score identically (`shiftStdDev === 0`), normalised score defaults to `overallMean` to avoid `NaN` division-by-zero. |
| **Local/scaled-down execution without cloud spend** | Assessment addendum | Built dual-mode adapters: real PostgreSQL + Redis + MinIO in Docker (`docker-compose.yml`), and embedded PGlite HTTP proxy + LocalTcpBroker + LocalS3 for zero-dependency local execution on Windows/Linux (`npm run dev:local`). |

---

## 3. Architecture Diagram

```mermaid
flowchart LR
    UI["React + Vite UI"] --> GW["API Gateway :4000"]
    GW --> ID["identity-service :4001"]
    GW --> AL["allocation-service :4002"]
    GW --> SC["scoring-service :4003"]
    GW --> RE["results-service :4004"]
    GW --> NO["notification-service :4005"]
    GW --> SIM["simulators :4010"]

    ID -->|"Transactional Outbox"| BR["Redis Streams Broker"]
    AL --> BR
    SC --> BR
    RE --> BR

    BR -->|"stream:admit:high / bulk"| AW["admit-worker (N replicas)"]
    BR -->|"stream:scan:ingest / scoring:process"| SW["scoring-worker (N replicas)"]
    BR -->|"stream:notify:* / stream:dept:webhook"| NW["notification-worker (N replicas)"]

    AW --> S3["MinIO / S3 Object Store"]
    SC --> S3
    NW --> SIM
    RE -->|"Read Model Cache"| BR
```

---

## 4. Service & Worker Boundaries

- **`identity-service` (`identity` schema):** Owns users, candidates, applications, fee payments, and transactional outbox. Isolated so financial ledger and PII are strictly access-controlled.
- **`allocation-service` (`allocation` schema):** Owns centres, seat allocations, and admit card metadata/QR tokens. Reads eligible candidates via `identity-service` HTTP API (no cross-schema DB reads).
- **`scoring-service` (`scoring` schema):** Owns scan batches, OMR sheets, attendance, versioned answer keys, objections, and normalisation versions.
- **`results-service` (`results` schema):** Owns publication schedule, numbered revisions, merit list, and department webhook outbox. Maintains the Redis/Broker read model for 20 lakh/hr-style result lookups.
- **`notification-service` (`notify` + `audit` schemas):** Owns notification delivery records and cross-service `correlationId` trace queries.
- **Workers (`admit-worker`, `scoring-worker`, `notification-worker`):** Stateless, horizontally scalable processes using Redis Streams Consumer Groups (`XREADGROUP` + `XAUTOCLAIM` for crash recovery).

---

## 5. Key Architecture Decision Records (ADRs)

1. **ADR-01: Redis Streams for Broker & Queues**
   - *Choice:* Redis Streams (`XADD`, `XREADGROUP`, `XAUTOCLAIM`, `XACK`) instead of Kafka or RabbitMQ.
   - *Reason:* Redis is already in the required stack; Streams provide consumer groups, Pending Entry Lists (PEL) for crash recovery when a worker is killed mid-flight, and priority polling (`ADMIT_HIGH` before `ADMIT_BULK`) with minimal operational footprint.
2. **ADR-02: Schema-per-Service + Transactional Outbox**
   - *Choice:* Separate PostgreSQL schemas (`identity`, `allocation`, `scoring`, `results`, `notify`, `audit`) + `identity.outbox_events`.
   - *Reason:* Enforces strict data ownership while keeping single-cluster deployment simple. Outbox guarantees DB state and announced events never disagree on crash.
3. **ADR-03: Event Schema Versioning (v1 & v2 Side-by-Side)**
   - *Choice:* Explicit `schemaVersion` envelope field with consumer-side normalizer (`normalizeCandidateAllocatedEvent`).
   - *Reason:* Allows v1 and v2 producers/consumers to coexist during rolling upgrades (Scenario 17).
4. **ADR-04: Injectable `SystemClock`**
   - *Choice:* Shared clock backed by Redis/Broker KV (`system:clock:simulated_iso`).
   - *Reason:* Enables deterministic testing of timed result publication (`publishAt`) without wall-clock waiting.

---

## 6. Scenario Verification Table

| # | Scenario | Status | Verified By |
| --- | --- | --- | --- |
| 1 | Payment timeout + duplicate/late callbacks | **PASS** | `npm test`, `npm run scenario -- --scenario 1` |
| 2 | Deterministic allocation, no overfill, accessibility | **PASS** | `npm test`, `npm run scenario -- --scenario 2` |
| 3 | Centre cancels: move affected only, invalidate QRs | **PASS** | `npm test`, `npm run scenario -- --scenario 3` |
| 4 | Admit card generation with worker killed mid-run | **PASS** | `npm test`, `npm run scenario -- --scenario 4` |
| 5 | Photo update jumps ahead of bulk admit card run | **PASS** | `npm test`, `npm run scenario -- --scenario 5` |
| 6 | Concurrent admit card status lookups during bulk run | **PASS** | `npm test`, `npm run scenario -- --scenario 6` |
| 7 | Resumable hub upload + duplicate batch ignored | **PASS** | `npm test`, `npm run scenario -- --scenario 7` |
| 8 | Unreadable sheets -> human review; blocks publish | **PASS** | `npm test`, `npm run scenario -- --scenario 8` |
| 9 | Objections filed & upheld refunded exactly once | **PASS** | `npm test`, `npm run scenario -- --scenario 9` |
| 10 | Revised key + dropped question -> re-score & norm | **PASS** | `npm test`, `npm run scenario -- --scenario 10` |
| 11 | Scoring worker killed mid-rescore -> completes cleanly | **PASS** | `npm test`, `npm run scenario -- --scenario 11` |
| 12 | Timed publication + read-model survives scoring down | **PASS** | `npm test`, `npm run scenario -- --scenario 12` |
| 13 | SMS 100/s + 2% drop -> WhatsApp fallback, no dups | **PASS** | `npm test`, `npm run scenario -- --scenario 13` |
| 14 | Post-pub correction + dept endpoint down/recovers | **PASS** | `npm test`, `npm run scenario -- --scenario 14` |
| 15 | Late/out-of-order absent attendance flags sheet | **PASS** | `npm test`, `npm run scenario -- --scenario 15` |
| 16 | Corrupt sheet -> DLQ & alert without blocking | **PASS** | `npm test`, `npm run scenario -- --scenario 16` |
| 17 | v1 & v2 event shapes run side-by-side | **PASS** | `npm test`, `npm run scenario -- --scenario 17` |
| 18 | Merit list deleted & rebuilt identically from history | **PASS** | `npm test`, `npm run scenario -- --scenario 18` |

---

## 7. Known Limitations

- **Scaled-down demo dataset:** Seeded with 60 candidates, 12 centres, and 20-question papers by default for fast local verification; algorithms are O(N log N) and scale linearly.
- **Local vs. Docker PG driver:** In zero-Docker Windows mode, `drizzle-orm/pg-proxy` + `PGlite` serializes writes without multi-statement `BEGIN/COMMIT` wrappers, whereas Docker mode uses `node-postgres` (`pg.Pool`) with full ACID transactions.
- **Simple UI:** Frontend is intentionally minimal ("plain, working interface") focused on exercising all roles and APIs.

---

## 8. AI Usage & Verification

AI tools were used to scaffold boilerplate TypeScript workspaces, Drizzle schemas, and documentation drafts. Every generated component was verified by:
1. Running `npm run build` across all 13 workspaces (`tsc` + `vite build`).
2. Running the automated Vitest suite (`npm test`), which caught and helped us fix real bugs (Express v5 `req.params` typing, `pg-proxy` `rowMode: 'array'` mapping, and IST/UTC timezone parsing on `publishAt`).
3. Running the seeded end-to-end scenario runner (`npm run scenario -- --scenario all --seed 42`) and load test (`npm run loadtest`).
