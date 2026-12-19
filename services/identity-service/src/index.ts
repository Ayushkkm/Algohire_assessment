import { createHash, randomUUID } from 'node:crypto';
import express from 'express';
import cors from 'cors';
import { eq, and, sql } from 'drizzle-orm';
import {
  config,
  correlationMiddleware,
  getCorrelationId,
  createLogger,
  signToken,
  requireAuth,
  getAuthUser,
  createBrokerClient,
  STREAMS,
  SystemClock,
} from '@parikshahub/shared';
import { getDb, runTx, users, candidates, applications, payments, outboxEvents, traceEvents } from '@parikshahub/db';

const logger = createLogger('identity-service');

function hashPassword(pw: string): string {
  return createHash('sha256').update(pw).digest('hex');
}

export function createIdentityApp() {
  const app = express();
  app.use(cors());
  app.use(express.json());
  app.use(correlationMiddleware('identity-service'));

  const db = getDb();

  app.get('/health', (_req, res) => {
    res.json({ status: 'ok', service: 'identity-service' });
  });

  app.post('/auth/login', async (req, res) => {
    const { email, password } = req.body || {};
    if (!email || !password) {
      res.status(400).json({ error: 'email and password required' });
      return;
    }
    const [user] = await db.select().from(users).where(eq(users.email, email));
    if (!user || user.passwordHash !== hashPassword(password)) {
      res.status(401).json({ error: 'Invalid credentials' });
      return;
    }
    const token = signToken({
      id: user.id,
      email: user.email,
      role: user.role as 'candidate' | 'admin' | 'department' | 'helpdesk' | 'hub' | 'reviewer',
      departmentId: user.departmentId ?? undefined,
    });
    const [cand] = await db.select().from(candidates).where(eq(candidates.userId, user.id));
    res.json({ token, user: { id: user.id, email: user.email, role: user.role, departmentId: user.departmentId, candidateId: cand?.id } });
  });

  app.post('/auth/register', async (req, res) => {
    const cid = getCorrelationId(req);
    const { email, password, fullName, dob, phone, isPwd, needsScribe, prefDistrict1, prefDistrict2, prefDistrict3, feeWaiver } = req.body || {};
    if (!email || !password || !fullName || !dob || !prefDistrict1 || !prefDistrict2 || !prefDistrict3) {
      res.status(400).json({ error: 'Missing required registration fields' });
      return;
    }
    const userId = `user-${randomUUID().slice(0, 8)}`;
    const candId = `cand-${randomUUID().slice(0, 8)}`;
    const appId = `app-${randomUUID().slice(0, 8)}`;

    try {
      await db.insert(users).values({
        id: userId,
        email,
        passwordHash: hashPassword(password),
        role: 'candidate',
      });
      await db.insert(candidates).values({
        id: candId,
        userId,
        fullName,
        dob,
        phone: phone || '+919800000000',
        isPwd: Boolean(isPwd),
        needsScribe: Boolean(needsScribe),
        photoKey: `photos/${candId}-v1.png`,
        photoVersion: 1,
      });
      const now = await SystemClock.now();
      await db.insert(applications).values({
        id: appId,
        candidateId: candId,
        prefDistrict1,
        prefDistrict2,
        prefDistrict3,
        feeWaiver: Boolean(feeWaiver),
        feeStatus: feeWaiver ? 'WAIVED' : 'PENDING',
        appliedAt: now,
      });
      await db.insert(traceEvents).values({
        correlationId: cid,
        service: 'identity-service',
        eventType: 'CANDIDATE_REGISTERED',
        message: `Registered candidate ${candId}`,
        metadataJson: { candId, feeWaiver: Boolean(feeWaiver) },
      });
      const token = signToken({ id: userId, email, role: 'candidate' });
      res.status(201).json({ token, candidateId: candId, applicationId: appId, feeStatus: feeWaiver ? 'WAIVED' : 'PENDING' });
    } catch (err: unknown) {
      res.status(409).json({ error: err instanceof Error ? err.message : 'Registration conflict' });
    }
  });

  app.get('/candidates', requireAuth(['admin', 'helpdesk']), async (_req, res) => {
    const rows = await db
      .select({
        id: candidates.id,
        fullName: candidates.fullName,
        dob: candidates.dob,
        isPwd: candidates.isPwd,
        needsScribe: candidates.needsScribe,
        photoVersion: candidates.photoVersion,
        prefDistrict1: applications.prefDistrict1,
        prefDistrict2: applications.prefDistrict2,
        prefDistrict3: applications.prefDistrict3,
        feeStatus: applications.feeStatus,
        appliedAt: applications.appliedAt,
      })
      .from(candidates)
      .leftJoin(applications, eq(candidates.id, applications.candidateId));
    res.json({ candidates: rows });
  });

  // Invariant 10: No one sees another candidate's personal details, photo, or answer sheet
  app.get('/candidates/:id', requireAuth(['candidate', 'admin', 'helpdesk']), async (req, res) => {
    const user = getAuthUser(req)!;
    const candId = String(req.params.id);
    const [cand] = await db.select().from(candidates).where(eq(candidates.id, candId));
    if (!cand) {
      res.status(404).json({ error: 'Candidate not found' });
      return;
    }
    if (user.role === 'candidate' && cand.userId !== user.id) {
      res.status(403).json({ error: 'Forbidden: cannot view another candidate details' });
      return;
    }
    const [appRow] = await db.select().from(applications).where(eq(applications.candidateId, candId));
    const payRows = await db.select().from(payments).where(eq(payments.candidateId, candId));
    res.json({ candidate: cand, application: appRow, payments: payRows });
  });

  // Scenario 5: Candidate updates photo after card generated -> priority regeneration
  app.put('/candidates/:id/photo', requireAuth(['candidate', 'admin']), async (req, res) => {
    const cid = getCorrelationId(req);
    const user = getAuthUser(req)!;
    const candId = String(req.params.id);
    const { photoKey } = req.body || {};
    const [cand] = await db.select().from(candidates).where(eq(candidates.id, candId));
    if (!cand) {
      res.status(404).json({ error: 'Candidate not found' });
      return;
    }
    if (user.role === 'candidate' && cand.userId !== user.id) {
      res.status(403).json({ error: 'Forbidden' });
      return;
    }
    const nextVersion = cand.photoVersion + 1;
    const newKey = photoKey || `photos/${candId}-v${nextVersion}.png`;

    await runTx(db, async (tx) => {
      await tx
        .update(candidates)
        .set({ photoKey: newKey, photoVersion: nextVersion, updatedAt: new Date() })
        .where(eq(candidates.id, candId));

      await tx.insert(outboxEvents).values({
        id: randomUUID(),
        stream: STREAMS.ADMIT_HIGH,
        eventType: 'CANDIDATE_PHOTO_UPDATED',
        schemaVersion: 'v2',
        correlationId: cid,
        payload: {
          candidateId: candId,
          photoKey: newKey,
          photoVersion: nextVersion,
          isPriority: true,
          reason: 'PHOTO_UPDATED',
        },
        published: false,
      });

      await tx.insert(traceEvents).values({
        correlationId: cid,
        service: 'identity-service',
        eventType: 'CANDIDATE_PHOTO_UPDATED',
        message: `Photo updated to v${nextVersion} for ${candId}, queued priority admit card regeneration`,
        metadataJson: { candId, photoVersion: nextVersion },
      });
    });

    res.json({ candidateId: candId, photoKey: newKey, photoVersion: nextVersion, priorityQueued: true });
  });

  // Payment initiation (Scenario 1 & 9)
  app.post('/payments/initiate', requireAuth(['candidate', 'admin']), async (req, res) => {
    const cid = getCorrelationId(req);
    const { candidateId, purpose, referenceId, amountInr, idempotencyKey } = req.body || {};
    if (!candidateId || !purpose || !idempotencyKey) {
      res.status(400).json({ error: 'candidateId, purpose, idempotencyKey required' });
      return;
    }
    const amount = amountInr ?? (purpose === 'EXAM_FEE' ? 500 : 100);
    const refId = referenceId || candidateId;

    // Check existing idempotencyKey or already PAID exam fee
    const [existing] = await db.select().from(payments).where(eq(payments.idempotencyKey, idempotencyKey));
    if (existing) {
      res.json({ payment: existing, idempotent: true });
      return;
    }
    if (purpose === 'EXAM_FEE') {
      const [paidExam] = await db
        .select()
        .from(payments)
        .where(and(eq(payments.candidateId, candidateId), eq(payments.purpose, 'EXAM_FEE'), eq(payments.status, 'PAID')));
      if (paidExam) {
        res.status(409).json({ error: 'Exam fee already paid', payment: paidExam });
        return;
      }
    }

    const paymentId = `pay-${randomUUID().slice(0, 10)}`;
    await db.insert(payments).values({
      id: paymentId,
      candidateId,
      purpose,
      referenceId: refId,
      amountInr: amount,
      idempotencyKey,
      status: 'PENDING',
      refundCount: 0,
    });

    // Call payment gateway simulator (may time out if fault injected)
    let gwStatus = 'PENDING';
    try {
      const gwRes = await fetch(`${config.urls.simulators}/sim/payment/charge`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'x-correlation-id': cid },
        body: JSON.stringify({
          paymentId,
          candidateId,
          amountInr: amount,
          idempotencyKey,
          callbackUrl: `${config.urls.identity}/payments/callback`,
        }),
        signal: AbortSignal.timeout(2000),
      });
      if (gwRes.ok) {
        const data = (await gwRes.json()) as { status: string };
        gwStatus = data.status;
      }
    } catch {
      gwStatus = 'TIMEOUT';
    }

    const [created] = await db.select().from(payments).where(eq(payments.id, paymentId));
    res.status(201).json({ payment: created, gatewayResponse: gwStatus });
  });

  // Scenario 1: Idempotent gateway callback (handles duplicates, retries, late callbacks)
  app.post('/payments/callback', async (req, res) => {
    const cid = getCorrelationId(req);
    const { paymentId, idempotencyKey, gatewayTxnId, status } = req.body || {};
    if (!paymentId && !idempotencyKey) {
      res.status(400).json({ error: 'paymentId or idempotencyKey required' });
      return;
    }

    const result = await runTx(db, async (tx) => {
      const [pay] = await tx
        .select()
        .from(payments)
        .where(paymentId ? eq(payments.id, paymentId) : eq(payments.idempotencyKey, idempotencyKey));

      if (!pay) return { notFound: true as const };

      if (pay.status === 'PAID' || pay.status === 'REFUNDED') {
        return { payment: pay, duplicateIgnored: true as const };
      }

      if (status === 'SUCCESS' || status === 'PAID') {
        const updated = await tx
          .update(payments)
          .set({
            status: 'PAID',
            gatewayTxnId: gatewayTxnId || `gw-${randomUUID().slice(0, 8)}`,
            updatedAt: new Date(),
          })
          .where(and(eq(payments.id, pay.id), eq(payments.status, 'PENDING')))
          .returning();

        if (updated.length === 0) {
          return { payment: pay, duplicateIgnored: true as const };
        }

        if (pay.purpose === 'EXAM_FEE') {
          await tx
            .update(applications)
            .set({ feeStatus: 'PAID' })
            .where(eq(applications.candidateId, pay.candidateId));
        }

        await tx.insert(outboxEvents).values({
          id: randomUUID(),
          stream: STREAMS.NOTIFY_DISPATCH,
          eventType: 'PAYMENT_CONFIRMED',
          schemaVersion: 'v2',
          correlationId: cid,
          payload: {
            candidateId: pay.candidateId,
            paymentId: pay.id,
            purpose: pay.purpose,
            amountInr: pay.amountInr,
            dedupKey: `payment-confirmed:${pay.id}`,
          },
          published: false,
        });

        await tx.insert(traceEvents).values({
          correlationId: cid,
          service: 'identity-service',
          eventType: 'PAYMENT_CONFIRMED',
          message: `Payment ${pay.id} confirmed (${pay.purpose} ₹${pay.amountInr})`,
          metadataJson: { paymentId: pay.id, candidateId: pay.candidateId },
        });

        return { payment: updated[0], duplicateIgnored: false as const };
      }

      return { payment: pay, duplicateIgnored: false as const };
    });

    if ('notFound' in result) {
      res.status(404).json({ error: 'Payment not found' });
      return;
    }
    res.json(result);
  });

  // Reconcile payment status when callback and status query disagree
  app.post('/payments/:id/reconcile', async (req, res) => {
    const cid = getCorrelationId(req);
    const paymentId = String(req.params.id);
    const [pay] = await db.select().from(payments).where(eq(payments.id, paymentId));
    if (!pay) {
      res.status(404).json({ error: 'Payment not found' });
      return;
    }
    const gwRes = await fetch(`${config.urls.simulators}/sim/payment/status/${paymentId}`);
    if (!gwRes.ok) {
      res.status(502).json({ error: 'Gateway status query failed' });
      return;
    }
    const gwData = (await gwRes.json()) as { status: string; gatewayTxnId?: string };
    if (gwData.status === 'PAID' && pay.status === 'PENDING') {
      await db
        .update(payments)
        .set({ status: 'PAID', gatewayTxnId: gwData.gatewayTxnId || `gw-rec-${paymentId}`, updatedAt: new Date() })
        .where(and(eq(payments.id, paymentId), eq(payments.status, 'PENDING')));
      if (pay.purpose === 'EXAM_FEE') {
        await db.update(applications).set({ feeStatus: 'PAID' }).where(eq(applications.candidateId, pay.candidateId));
      }
      await db.insert(traceEvents).values({
        correlationId: cid,
        service: 'identity-service',
        eventType: 'PAYMENT_RECONCILED',
        message: `Reconciled payment ${paymentId} via gateway status query`,
      });
    }
    const [finalPay] = await db.select().from(payments).where(eq(payments.id, paymentId));
    res.json({ payment: finalPay, gatewayStatus: gwData.status });
  });

  // Scenario 9: Refund upheld objection exactly once
  app.post('/payments/:id/refund', async (req, res) => {
    const cid = getCorrelationId(req);
    const paymentId = String(req.params.id);
    const updated = await db
      .update(payments)
      .set({
        status: 'REFUNDED',
        refundCount: sql`${payments.refundCount} + 1`,
        updatedAt: new Date(),
      })
      .where(and(eq(payments.id, paymentId), eq(payments.status, 'PAID'), eq(payments.refundCount, 0)))
      .returning();

    if (updated.length === 0) {
      const [existing] = await db.select().from(payments).where(eq(payments.id, paymentId));
      if (!existing) {
        res.status(404).json({ error: 'Payment not found' });
        return;
      }
      res.json({ payment: existing, alreadyRefunded: existing.refundCount > 0 });
      return;
    }

    await db.insert(traceEvents).values({
      correlationId: cid,
      service: 'identity-service',
      eventType: 'OBJECTION_REFUNDED',
      message: `Refunded ₹${updated[0].amountInr} for payment ${paymentId} (refundCount=1)`,
    });

    res.json({ payment: updated[0], alreadyRefunded: false });
  });

  return app;
}

export function startOutboxRelay(broker = createBrokerClient()) {
  const db = getDb();
  let stopped = false;
  const loop = async () => {
    while (!stopped) {
      try {
        const pending = await db.select().from(outboxEvents).where(eq(outboxEvents.published, false)).limit(25);
        for (const ev of pending) {
          const ts = ev.createdAt ? new Date(ev.createdAt) : new Date();
          await broker.publish(ev.stream, {
            eventId: ev.id,
            eventType: ev.eventType,
            schemaVersion: ev.schemaVersion,
            correlationId: ev.correlationId,
            occurredAt: Number.isNaN(ts.getTime()) ? new Date().toISOString() : ts.toISOString(),
            producer: 'identity-service',
            payload: ev.payload,
          });
          await db.update(outboxEvents).set({ published: true }).where(eq(outboxEvents.id, ev.id));
        }
      } catch (err) {
        logger.error('Outbox relay error', { error: String(err) });
      }
      await new Promise((r) => setTimeout(r, 150));
    }
  };
  void loop();
  return () => {
    stopped = true;
  };
}

if (import.meta.url === `file://${process.argv[1]}` || process.argv[1]?.endsWith('identity-service/src/index.ts') || process.argv[1]?.endsWith('identity-service/dist/index.js')) {
  const app = createIdentityApp();
  startOutboxRelay();
  app.listen(config.ports.identity, () => {
    logger.info(`identity-service listening on ${config.ports.identity}`);
  });
}
