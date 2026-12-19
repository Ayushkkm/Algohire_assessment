export type SchemaVersion = 'v1' | 'v2';

export interface DomainEvent<T = unknown> {
  eventId: string;
  eventType: string;
  schemaVersion: SchemaVersion;
  correlationId: string;
  occurredAt: string;
  producer: string;
  payload: T;
}

export const STREAMS = {
  ADMIT_HIGH: 'stream:admit:high',
  ADMIT_BULK: 'stream:admit:bulk',
  SCAN_INGEST: 'stream:scan:ingest',
  SCORING_PROCESS: 'stream:scoring:process',
  RESULTS_EVENTS: 'stream:results:events',
  NOTIFY_DISPATCH: 'stream:notify:dispatch',
  NOTIFY_RECONCILE: 'stream:notify:reconcile',
  DEPT_WEBHOOK: 'stream:dept:webhook',
  DLQ: 'stream:dlq',
  TRACE_LOG: 'stream:trace:log',
} as const;

/**
 * Supports v1 and v2 event shapes side-by-side (Scenario 17).
 * Normalizes older v1 events into the latest internal shape transparently.
 */
export function normalizeCandidateAllocatedEvent(event: DomainEvent<Record<string, unknown>>) {
  const p = event.payload;
  if (event.schemaVersion === 'v1') {
    return {
      candidateId: String(p.candidateId),
      centreId: String(p.centreId),
      shiftId: Number(p.shiftId),
      seatNumber: String(p.seatNumber ?? 'AUTO'),
      isPriority: Boolean(p.isPriority ?? false),
      reason: String(p.reason ?? 'INITIAL_ALLOCATION'),
      photoVersion: Number(p.photoVersion ?? 1),
    };
  }
  // v2 includes explicit accessibility metadata and allocationRunId
  return {
    candidateId: String(p.candidateId),
    centreId: String(p.centreId),
    shiftId: Number(p.shiftId),
    seatNumber: String(p.seatNumber),
    isPriority: Boolean(p.isPriority ?? false),
    reason: String(p.reason ?? 'INITIAL_ALLOCATION'),
    photoVersion: Number(p.photoVersion ?? 1),
    groundFloorRequired: Boolean(p.groundFloorRequired ?? false),
    scribeRequired: Boolean(p.scribeRequired ?? false),
    allocationRunId: p.allocationRunId ? String(p.allocationRunId) : undefined,
  };
}
