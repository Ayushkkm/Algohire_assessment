import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { eq } from 'drizzle-orm';
import { config, signToken } from '@parikshahub/shared';
import { getDb, allocations, centres, answerSheets, payments } from '@parikshahub/db';
import { bootTestPlatform, runScenario } from './scenario-runner.js';

let platform: Awaited<ReturnType<typeof bootTestPlatform>>;
let adminToken: string;
let hubToken: string;

beforeAll(async () => {
  platform = await bootTestPlatform();
  adminToken = signToken({ id: 'user-admin', email: 'admin@ssrb.gov.in', role: 'admin' });
  hubToken = signToken({ id: 'user-hub', email: 'hub1@ssrb.gov.in', role: 'hub' });
}, 30000);

afterAll(async () => {
  if (platform) await platform.stop();
});

describe('ParikshaHub Core Scenarios & Invariants', () => {
  it('Scenarios 1-11, 13-18, 12 pass end-to-end', async () => {
    const order = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 16, 17, 14, 18, 12];
    for (const s of order) {
      const msg = await runScenario(s, 101, adminToken, hubToken, s === 12 ? platform.scoreSrv : undefined);
      expect(msg.length).toBeGreaterThan(0);
    }
  }, 60000);

  it('Invariants 2-4 hold under randomized action sequences', async () => {
    const db = getDb();
    let seed = 999;
    const rand = () => {
      seed = (seed * 1664525 + 1013904223) >>> 0;
      return seed / 4294967296;
    };

    const actions = ['alloc', 'dup_upload', 'dup_payment', 'check_invariants'];
    for (let step = 0; step < 25; step++) {
      const act = actions[Math.floor(rand() * actions.length)];
      if (act === 'alloc') {
        await fetch(`${config.urls.gateway}/api/allocations/run`, {
          method: 'POST',
          headers: { 'content-type': 'application/json', authorization: `Bearer ${adminToken}` },
          body: JSON.stringify({ enqueueAdmitCards: false }),
        });
      } else if (act === 'dup_upload') {
        const idx = Math.floor(rand() * 10) + 1;
        await fetch(`${config.urls.gateway}/api/scans/upload`, {
          method: 'POST',
          headers: { 'content-type': 'application/json', authorization: `Bearer ${hubToken}` },
          body: JSON.stringify({
            batchId: 'batch-rand',
            candidateId: `cand-${idx}`,
            shiftId: 1,
            sheetHash: `hash-cand-${idx}-101`,
            responses: {},
          }),
        });
      } else if (act === 'dup_payment') {
        await fetch(`${config.urls.gateway}/api/payments/callback`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ idempotencyKey: 'exam-fee-cand-1-101', status: 'SUCCESS' }),
        });
      }

      // Assert Invariant 2 & 3: No centre overfilled, each candidate holds at most 1 active seat
      const activeAllocs = await db.select().from(allocations).where(eq(allocations.status, 'ACTIVE'));
      const seenCands = new Set<string>();
      const slotCounts = new Map<string, number>();
      const allCentres = await db.select().from(centres);
      const capMap = new Map(allCentres.map((c) => [c.id, c.totalSeats]));

      for (const a of activeAllocs) {
        expect(seenCands.has(a.candidateId)).toBe(false);
        seenCands.add(a.candidateId);
        const k = `${a.centreId}:${a.shiftId}`;
        const next = (slotCounts.get(k) || 0) + 1;
        slotCounts.set(k, next);
        expect(next).toBeLessThanOrEqual(capMap.get(a.centreId) || 0);
      }

      // Assert Invariant 4: No duplicate sheet hashes
      const sheets = await db.select().from(answerSheets);
      const hashes = new Set(sheets.map((s) => s.sheetHash));
      expect(hashes.size).toBe(sheets.length);

      // Assert Invariant 1: No duplicate exam fee payments
      const examPays = await db.select().from(payments).where(eq(payments.purpose, 'EXAM_FEE'));
      const paidByCand = new Set<string>();
      for (const p of examPays) {
        if (p.status === 'PAID') {
          expect(paidByCand.has(p.candidateId)).toBe(false);
          paidByCand.add(p.candidateId);
        }
      }
    }
  }, 30000);

  it('Invariant 10: Candidate cannot view another candidate details or score', async () => {
    const cand1Token = signToken({ id: 'user-cand-1', email: 'candidate1@example.com', role: 'candidate' });
    const res = await fetch(`${config.urls.gateway}/api/candidates/cand-2`, {
      headers: { authorization: `Bearer ${cand1Token}` },
    });
    expect(res.status).toBe(403);
  });
});
