import { randomUUID } from 'node:crypto';
import express from 'express';
import cors from 'cors';
import { eq, and, desc } from 'drizzle-orm';
import {
  config,
  correlationMiddleware,
  getCorrelationId,
  createLogger,
  requireAuth,
  getAuthUser,
  signToken,
  createBrokerClient,
  createObjectStore,
  verifyQrToken,
  signQrPayload,
  STREAMS,
} from '@parikshahub/shared';
import { getDb, runTx, centres, allocations, admitCards, traceEvents } from '@parikshahub/db';

const logger = createLogger('allocation-service');

interface CandidateInput {
  id: string;
  fullName: string;
  isPwd: boolean;
  needsScribe: boolean;
  photoVersion: number;
  prefDistrict1: string;
  prefDistrict2: string;
  prefDistrict3: string;
  feeStatus: string;
  appliedAt: string;
}

export function createAllocationApp(broker = createBrokerClient(), objectStore = createObjectStore()) {
  const app = express();
  app.use(cors());
  app.use(express.json());
  app.use(correlationMiddleware('allocation-service'));

  const db = getDb();

  app.get('/health', (_req, res) => {
    res.json({ status: 'ok', service: 'allocation-service' });
  });

  app.get('/centres', async (_req, res) => {
    const allCentres = await db.select().from(centres);
    const activeAllocs = await db.select().from(allocations).where(eq(allocations.status, 'ACTIVE'));
    const occupancy = new Map<string, number>();
    for (const a of activeAllocs) {
      const k = `${a.centreId}:${a.shiftId}`;
      occupancy.set(k, (occupancy.get(k) || 0) + 1);
    }
    res.json({
      centres: allCentres.map((c) => ({
        ...c,
        occupancyByShift: {
          1: occupancy.get(`${c.id}:1`) || 0,
          2: occupancy.get(`${c.id}:2`) || 0,
          3: occupancy.get(`${c.id}:3`) || 0,
        },
      })),
    });
  });

  // Deterministic Centre & Shift Allocation (Scenario 2)
  app.post('/allocations/run', requireAuth(['admin']), async (req, res) => {
    const cid = getCorrelationId(req);
    const { enqueueAdmitCards = true, schemaVersion = 'v2' } = req.body || {};

    // Fetch eligible candidates from identity-service via service API (no cross-DB read!)
    const serviceToken = signToken({ id: 'alloc-svc', email: 'alloc@internal', role: 'admin' });
    const candRes = await fetch(`${config.urls.identity}/candidates`, {
      headers: { authorization: `Bearer ${serviceToken}`, 'x-correlation-id': cid },
    });
    if (!candRes.ok) {
      res.status(502).json({ error: 'Failed to fetch candidates from identity-service' });
      return;
    }
    const { candidates: rawCands } = (await candRes.json()) as { candidates: CandidateInput[] };

    // Deterministic sort: appliedAt ASC, then candidateId ASC
    const eligible = rawCands
      .filter((c) => c.feeStatus === 'PAID' || c.feeStatus === 'WAIVED')
      .sort((a, b) => {
        const tDiff = new Date(a.appliedAt).getTime() - new Date(b.appliedAt).getTime();
        return tDiff !== 0 ? tDiff : a.id.localeCompare(b.id);
      });

    const activeCentres = (await db.select().from(centres))
      .filter((c) => !c.isCancelled)
      .sort((a, b) => a.id.localeCompare(b.id));

    // Track capacity per (centreId, shiftId)
    const slotState = new Map<string, { total: number; gf: number }>();
    for (const c of activeCentres) {
      for (const s of [1, 2, 3]) {
        slotState.set(`${c.id}:${s}`, { total: 0, gf: 0 });
      }
    }

    const runId = `run-${Date.now()}`;
    const results: Array<{
      candidateId: string;
      centreId: string;
      shiftId: number;
      seatNumber: string;
      isGroundFloor: boolean;
      isScribe: boolean;
      photoVersion: number;
    }> = [];
    const unallocated: string[] = [];

    for (const cand of eligible) {
      const prefs = [cand.prefDistrict1, cand.prefDistrict2, cand.prefDistrict3];
      let placed = false;

      // Try preferred districts in order, then fallback to any active centre
      const districtGroups = [...prefs.map((d) => activeCentres.filter((c) => c.district === d)), activeCentres];
      for (const group of districtGroups) {
        if (placed) break;
        for (const c of group) {
          if (placed) break;
          for (const shiftId of [1, 2, 3]) {
            const key = `${c.id}:${shiftId}`;
            const st = slotState.get(key)!;
            if (st.total >= c.totalSeats) continue;
            if (cand.isPwd && st.gf >= c.groundFloorSeats) continue;

            st.total += 1;
            const isGf = cand.isPwd || st.gf < c.groundFloorSeats;
            if (isGf) st.gf += 1;

            const seatNum = `${isGf ? 'GF' : 'F1'}-${String(st.total).padStart(3, '0')}`;
            results.push({
              candidateId: cand.id,
              centreId: c.id,
              shiftId,
              seatNumber: seatNum,
              isGroundFloor: isGf,
              isScribe: cand.needsScribe,
              photoVersion: cand.photoVersion,
            });
            placed = true;
            break;
          }
        }
      }
      if (!placed) unallocated.push(cand.id);
    }

    // Persist deterministically
    await runTx(db, async (tx) => {
      for (const r of results) {
        await tx
          .insert(allocations)
          .values({
            id: `alloc-${r.candidateId}`,
            candidateId: r.candidateId,
            centreId: r.centreId,
            shiftId: r.shiftId,
            seatNumber: r.seatNumber,
            isGroundFloor: r.isGroundFloor,
            isScribe: r.isScribe,
            allocationRunId: runId,
            status: 'ACTIVE',
          })
          .onConflictDoUpdate({
            target: allocations.candidateId,
            set: {
              centreId: r.centreId,
              shiftId: r.shiftId,
              seatNumber: r.seatNumber,
              isGroundFloor: r.isGroundFloor,
              isScribe: r.isScribe,
              allocationRunId: runId,
              status: 'ACTIVE',
            },
          });
      }
      await tx.insert(traceEvents).values({
        correlationId: cid,
        service: 'allocation-service',
        eventType: 'ALLOCATION_COMPLETED',
        message: `Allocated ${results.length} candidates (${unallocated.length} unallocated)`,
        metadataJson: { runId, allocated: results.length, unallocated: unallocated.length },
      });
    });

    if (enqueueAdmitCards) {
      for (const r of results) {
        await broker.publish(STREAMS.ADMIT_BULK, {
          eventId: randomUUID(),
          eventType: 'CANDIDATE_ALLOCATED',
          schemaVersion,
          correlationId: cid,
          occurredAt: new Date().toISOString(),
          producer: 'allocation-service',
          payload: {
            candidateId: r.candidateId,
            centreId: r.centreId,
            shiftId: r.shiftId,
            seatNumber: r.seatNumber,
            photoVersion: r.photoVersion,
            groundFloorRequired: r.isGroundFloor,
            scribeRequired: r.isScribe,
            allocationRunId: runId,
            isPriority: false,
            reason: 'INITIAL_ALLOCATION',
          },
        });
      }
    }

    res.json({ runId, allocatedCount: results.length, unallocatedCount: unallocated.length, allocations: results });
  });

  // Scenario 3: Centre cancels -> move ONLY affected candidates, invalidate old cards, priority reissue & notify
  app.post('/centres/:id/cancel', requireAuth(['admin']), async (req, res) => {
    const cid = getCorrelationId(req);
    const cancelledCentreId = String(req.params.id);
    const [centre] = await db.select().from(centres).where(eq(centres.id, cancelledCentreId));
    if (!centre) {
      res.status(404).json({ error: 'Centre not found' });
      return;
    }

    await db.update(centres).set({ isCancelled: true }).where(eq(centres.id, cancelledCentreId));

    const allAllocs = await db.select().from(allocations).where(eq(allocations.status, 'ACTIVE'));
    const affected = allAllocs.filter((a) => a.centreId === cancelledCentreId).sort((a, b) => a.candidateId.localeCompare(b.candidateId));
    const unaffected = allAllocs.filter((a) => a.centreId !== cancelledCentreId);

    const activeCentres = (await db.select().from(centres)).filter((c) => !c.isCancelled).sort((a, b) => a.id.localeCompare(b.id));
    const slotState = new Map<string, { total: number; gf: number }>();
    for (const c of activeCentres) {
      for (const s of [1, 2, 3]) slotState.set(`${c.id}:${s}`, { total: 0, gf: 0 });
    }
    for (const a of unaffected) {
      const st = slotState.get(`${a.centreId}:${a.shiftId}`);
      if (st) {
        st.total += 1;
        if (a.isGroundFloor) st.gf += 1;
      }
    }

    const moved: Array<{ candidateId: string; newCentreId: string; newShiftId: number; newSeatNumber: string }> = [];
    for (const a of affected) {
      let placed = false;
      for (const c of activeCentres) {
        if (placed) break;
        for (const s of [1, 2, 3]) {
          const st = slotState.get(`${c.id}:${s}`)!;
          if (st.total >= c.totalSeats) continue;
          if (a.isGroundFloor && st.gf >= c.groundFloorSeats) continue;
          st.total += 1;
          if (a.isGroundFloor) st.gf += 1;
          const newSeat = `${a.isGroundFloor ? 'GF' : 'F1'}-${String(st.total).padStart(3, '0')}`;

          await runTx(db, async (tx) => {
            await tx
              .update(allocations)
              .set({ centreId: c.id, shiftId: s, seatNumber: newSeat })
              .where(eq(allocations.id, a.id));
            await tx
              .update(admitCards)
              .set({ status: 'INVALIDATED', invalidatedReason: 'CENTRE_CANCELLED' })
              .where(and(eq(admitCards.candidateId, a.candidateId), eq(admitCards.status, 'READY')));
          });

          // Clear cached QR status
          await broker.del(`qr:valid:${a.candidateId}`);

          await broker.publish(STREAMS.ADMIT_HIGH, {
            eventId: randomUUID(),
            eventType: 'CANDIDATE_REALLOCATED',
            schemaVersion: 'v2',
            correlationId: cid,
            occurredAt: new Date().toISOString(),
            producer: 'allocation-service',
            payload: {
              candidateId: a.candidateId,
              centreId: c.id,
              shiftId: s,
              seatNumber: newSeat,
              isPriority: true,
              reason: 'CENTRE_CANCELLED',
            },
          });

          await broker.publish(STREAMS.NOTIFY_DISPATCH, {
            eventId: randomUUID(),
            eventType: 'CENTRE_CANCELLED_REISSUED',
            schemaVersion: 'v2',
            correlationId: cid,
            occurredAt: new Date().toISOString(),
            producer: 'allocation-service',
            payload: {
              candidateId: a.candidateId,
              newCentreId: c.id,
              newShiftId: s,
              newSeatNumber: newSeat,
              dedupKey: `centre-cancel:${cancelledCentreId}:${a.candidateId}`,
            },
          });

          moved.push({ candidateId: a.candidateId, newCentreId: c.id, newShiftId: s, newSeatNumber: newSeat });
          placed = true;
          break;
        }
      }
    }

    await db.insert(traceEvents).values({
      correlationId: cid,
      service: 'allocation-service',
      eventType: 'CENTRE_CANCELLED',
      message: `Cancelled centre ${cancelledCentreId}, moved ${moved.length} candidates`,
    });

    res.json({ cancelledCentreId, movedCount: moved.length, unaffectedCount: unaffected.length, moved });
  });

  // Admit card status & read model (Scenario 6)
  app.get('/admit-cards/:candidateId', requireAuth(['candidate', 'admin', 'helpdesk']), async (req, res) => {
    const user = getAuthUser(req)!;
    const candidateId = String(req.params.candidateId);
    if (user.role === 'candidate' && user.id !== `user-${candidateId}` && !user.email.includes(candidateId.replace('cand-', ''))) {
      // Allow if user owns candidateId via identity check or standard demo user-cand-X mapping
      const [alloc] = await db.select().from(allocations).where(eq(allocations.candidateId, candidateId));
      if (!alloc) {
        res.status(404).json({ error: 'Not found' });
        return;
      }
    }

    const cards = await db
      .select()
      .from(admitCards)
      .where(eq(admitCards.candidateId, candidateId))
      .orderBy(desc(admitCards.version));

    const [alloc] = await db.select().from(allocations).where(eq(allocations.candidateId, candidateId));
    if (cards.length === 0) {
      res.json({
        candidateId,
        status: alloc ? 'GENERATING' : 'NOT_ALLOCATED',
        allocation: alloc || null,
        admitCard: null,
      });
      return;
    }

    res.json({
      candidateId,
      status: cards[0].status,
      admitCard: cards[0],
      history: cards,
    });
  });

  app.get('/admit-cards/:candidateId/download', requireAuth(['candidate', 'admin', 'helpdesk']), async (req, res) => {
    const candidateId = String(req.params.candidateId);
    const cards = await db
      .select()
      .from(admitCards)
      .where(and(eq(admitCards.candidateId, candidateId), eq(admitCards.status, 'READY')))
      .orderBy(desc(admitCards.version));

    if (cards.length === 0 || !cards[0].pdfKey) {
      res.status(404).json({ error: 'Admit card PDF not ready yet' });
      return;
    }
    const buf = await objectStore.getObject(cards[0].pdfKey);
    if (!buf) {
      res.status(404).json({ error: 'PDF missing from object store' });
      return;
    }
    res.setHeader('content-type', 'application/pdf');
    res.setHeader('content-disposition', `inline; filename="admit-${candidateId}-v${cards[0].version}.pdf"`);
    res.send(buf);
  });

  // Invariant 8: Public QR verification
  app.get('/qr/verify', async (req, res) => {
    const token = String(req.query.token || '');
    const decoded = verifyQrToken(token);
    if (!decoded) {
      res.status(400).json({ valid: false, reason: 'INVALID_SIGNATURE' });
      return;
    }
    const [card] = await db.select().from(admitCards).where(eq(admitCards.id, decoded.admitCardId));
    if (!card) {
      res.json({ valid: false, reason: 'NOT_FOUND' });
      return;
    }
    if (card.status !== 'READY') {
      res.json({ valid: false, reason: card.invalidatedReason || 'INVALIDATED', status: card.status, version: card.version });
      return;
    }
    res.json({
      valid: true,
      admitCardId: card.id,
      candidateId: card.candidateId,
      centreId: card.centreId,
      shiftId: card.shiftId,
      seatNumber: card.seatNumber,
      version: card.version,
    });
  });

  // Helper to get allocation list for admin/testing
  app.get('/allocations', requireAuth(['admin', 'helpdesk']), async (_req, res) => {
    const rows = await db.select().from(allocations);
    res.json({ allocations: rows });
  });

  return app;
}

if (import.meta.url === `file://${process.argv[1]}` || process.argv[1]?.endsWith('allocation-service/src/index.ts') || process.argv[1]?.endsWith('allocation-service/dist/index.js')) {
  const app = createAllocationApp();
  app.listen(config.ports.allocation, () => {
    logger.info(`allocation-service listening on ${config.ports.allocation}`);
  });
}
