# ParikshaHub — Events & Queues Catalogue

Every inter-service event uses a versioned envelope:

```json
{
  "eventId": "uuid",
  "eventType": "CANDIDATE_ALLOCATED",
  "schemaVersion": "v2",
  "correlationId": "uuid",
  "occurredAt": "2026-12-19T10:00:00.000Z",
  "producer": "allocation-service",
  "payload": {}
}
```

## Streams & Queues

| Stream | Producer(s) | Consumer Group / Worker | Retry & DLQ Rules |
| --- | --- | --- | --- |
| `stream:admit:high` | `identity-service` (outbox), `allocation-service` | `admit-workers` (`admit-worker`) | Polled **before** `admit:bulk`. Un-acked PEL messages reclaimed after 2s idle via `XAUTOCLAIM`. |
| `stream:admit:bulk` | `allocation-service` | `admit-workers` (`admit-worker`) | Drained only when `admit:high` is empty. Reclaimed via `XAUTOCLAIM` on worker crash. |
| `stream:scan:ingest` | `scoring-service` | `scoring-workers` (`scoring-worker`) | Corrupt sheets are immediately marked `CORRUPT`, published to `stream:dlq`, and ACKed so they never block subsequent sheets. |
| `stream:scoring:process` | `scoring-service` | `scoring-workers` (`scoring-worker`) | Idempotent re-scoring; crash recovery via `XAUTOCLAIM`. |
| `stream:results:events` | `scoring-service` | `results-service` | Announces `SCORES_NORMALISED` with `normalisationVersion`. |
| `stream:notify:dispatch` | `identity-service`, `allocation-service`, `results-service` | `notification-workers` (`notification-worker`) | Deduplicated by `UNIQUE(dedupKey, channel)`. Back-pressure retry on SMS `429`. |
| `stream:notify:reconcile` | `notification-worker` | `notification-workers` (`notification-worker`) | Checks SMS vendor status; falls back to WhatsApp if `DROPPED`. |
| `stream:dept:webhook` | `results-service` | `notification-workers` (`notification-worker`) | Retries with backoff (up to 10 attempts in demo, exponential in prod) before moving to `stream:dlq`. |
| `stream:dlq` | `scoring-worker`, `notification-worker` | Ops / Alerting | Stores failed/corrupt payloads with `correlationId` for inspection. |

## Event Versioning (Scenario 17)

- `CANDIDATE_ALLOCATED` supports `schemaVersion: "v1"` (`{ candidateId, centreId, shiftId, seatNumber, photoVersion }`) and `"v2"` (adds `groundFloorRequired`, `scribeRequired`, `allocationRunId`, `isPriority`, `reason`).
- `admit-worker` normalizes both via `normalizeCandidateAllocatedEvent()` so v1 and v2 producers run side-by-side without breaking.

## How a Department Verifies a Notification

Every `POST` to a department's `webhookUrl` includes:
- Header `X-ParikshaHub-Signature`: lowercase hex HMAC-SHA256 of the raw JSON request body using the department's `webhookSecret`.
- Header `X-Correlation-Id`: end-to-end trace ID.

Verification in Node.js:
```ts
const expected = createHmac('sha256', departmentWebhookSecret)
  .update(JSON.stringify(req.body))
  .digest('hex');
const valid = timingSafeEqual(Buffer.from(expected, 'hex'), Buffer.from(sig, 'hex'));
```
