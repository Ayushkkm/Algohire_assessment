import { randomUUID } from 'node:crypto';
import express from 'express';
import cors from 'cors';
import { eq, and, desc, sql } from 'drizzle-orm';
import {
  config,
  correlationMiddleware,
  getCorrelationId,
  createLogger,
  requireAuth,
  getAuthUser,
  createBrokerClient,
  createObjectStore,
  STREAMS,
} from '@parikshahub/shared';
import {
  getDb,
  scanBatches,
  answerSheets,
  attendance,
  answerKeys,
  objections,
  normalisations,
  candidateScores,
  traceEvents,
} from '@parikshahub/db';

const logger = createLogger('scoring-service');

export function scoreResponses(
  responses: Record<string, string | null>,
  keyMap: Record<string, string[]>,
  droppedQuestions: number[]
) {
  const droppedSet = new Set(droppedQuestions);
  let raw = 0;
  let wrongCount = 0;
  let blankCount = 0;
  let correctCount = 0;

  for (const [qStr, validAnswers] of Object.entries(keyMap)) {
    const qNo = Number(qStr);
    if (droppedSet.has(qNo)) {
      raw += 1;
      correctCount += 1;
      continue;
    }
    const ans = responses[qStr];
    if (!ans) {
      blankCount += 1;
    } else if (validAnswers.includes(ans)) {
      raw += 1;
      correctCount += 1;
    } else {
      raw -= 0.25;
      wrongCount += 1;
    }
  }
  return { rawMarks: Number(raw.toFixed(2)), wrongCount, blankCount, correctCount };
}

export function createScoringApp(broker = createBrokerClient(), objectStore = createObjectStore()) {
  const app = express();
  app.use(cors());
  app.use(express.json({ limit: '10mb' }));
  app.use(correlationMiddleware('scoring-service'));

  const db = getDb();

  app.get('/health', (_req, res) => {
    res.json({ status: 'ok', service: 'scoring-service' });
  });

  // Scenario 7: Resumable batch start/resume
  app.post('/scans/batches', requireAuth(['hub', 'admin']), async (req, res) => {
    const { hubId, batchHash, totalSheets } = req.body || {};
    if (!hubId || !batchHash || !totalSheets) {
      res.status(400).json({ error: 'hubId, batchHash, totalSheets required' });
      return;
    }
    const [existing] = await db.select().from(scanBatches).where(eq(scanBatches.batchHash, batchHash));
    if (existing) {
      const sheets = await db.select({ sheetHash: answerSheets.sheetHash }).from(answerSheets).where(eq(answerSheets.batchId, existing.id));
      res.json({
        batch: existing,
        resumed: true,
        alreadyUploadedHashes: sheets.map((s) => s.sheetHash),
      });
      return;
    }
    const batchId = `batch-${randomUUID().slice(0, 8)}`;
    const [created] = await db
      .insert(scanBatches)
      .values({ id: batchId, hubId, batchHash, totalSheets, uploadedSheets: 0, status: 'IN_PROGRESS' })
      .returning();
    res.status(201).json({ batch: created, resumed: false, alreadyUploadedHashes: [] });
  });

  // Scenario 7, 8, 16: Upload sheet (idempotent by sheetHash)
  app.post('/scans/upload', requireAuth(['hub', 'admin']), async (req, res) => {
    const cid = getCorrelationId(req);
    const { batchId, candidateId, shiftId, sheetHash, imageDataBase64, responses, corrupt, unreadable } = req.body || {};
    if (!batchId || !candidateId || !shiftId || !sheetHash) {
      res.status(400).json({ error: 'batchId, candidateId, shiftId, sheetHash required' });
      return;
    }

    const [existing] = await db.select().from(answerSheets).where(eq(answerSheets.sheetHash, sheetHash));
    if (existing) {
      res.json({ sheet: existing, duplicateIgnored: true });
      return;
    }

    const imageKey = `scans/shift-${shiftId}/${sheetHash}.bin`;
    const buf = imageDataBase64 ? Buffer.from(imageDataBase64, 'base64') : Buffer.from(`OMR:${candidateId}:${sheetHash}`);
    await objectStore.putObject(imageKey, buf);

    const sheetId = `sheet-${randomUUID().slice(0, 10)}`;
    const [created] = await db
      .insert(answerSheets)
      .values({
        id: sheetId,
        batchId,
        candidateId,
        shiftId: Number(shiftId),
        sheetHash,
        imageKey,
        responsesJson: responses || {},
        status: 'UPLOADED',
      })
      .returning();

    await db
      .update(scanBatches)
      .set({ uploadedSheets: sql`${scanBatches.uploadedSheets} + 1` })
      .where(eq(scanBatches.id, batchId));

    await broker.publish(STREAMS.SCAN_INGEST, {
      eventId: randomUUID(),
      eventType: 'SHEET_UPLOADED',
      schemaVersion: 'v2',
      correlationId: cid,
      occurredAt: new Date().toISOString(),
      producer: 'scoring-service',
      payload: {
        sheetId,
        candidateId,
        shiftId: Number(shiftId),
        imageKey,
        corrupt: Boolean(corrupt),
        unreadable: Boolean(unreadable),
      },
    });

    res.status(201).json({ sheet: created, duplicateIgnored: false });
  });

  // Scenario 15: Late / out-of-order offline attendance
  app.post('/attendance', requireAuth(['hub', 'admin']), async (req, res) => {
    const cid = getCorrelationId(req);
    const { records } = req.body || {};
    if (!Array.isArray(records)) {
      res.status(400).json({ error: 'records array required' });
      return;
    }
    let flaggedCount = 0;
    for (const r of records) {
      await db
        .insert(attendance)
        .values({
          id: `att-${r.candidateId}-${r.shiftId}`,
          candidateId: r.candidateId,
          centreId: r.centreId || 'unknown',
          shiftId: Number(r.shiftId),
          present: Boolean(r.present),
        })
        .onConflictDoUpdate({
          target: [attendance.candidateId, attendance.shiftId],
          set: { present: Boolean(r.present), recordedAt: new Date() },
        });

      if (!r.present) {
        const flagged = await db
          .update(answerSheets)
          .set({ status: 'ABSENT_FLAGGED', rawMarks: null, updatedAt: new Date() })
          .where(and(eq(answerSheets.candidateId, r.candidateId), eq(answerSheets.shiftId, Number(r.shiftId))))
          .returning();
        if (flagged.length > 0) {
          flaggedCount += flagged.length;
          await db.delete(candidateScores).where(eq(candidateScores.candidateId, r.candidateId));
        }
      }
    }

    await db.insert(traceEvents).values({
      correlationId: cid,
      service: 'scoring-service',
      eventType: 'ATTENDANCE_RECORDED',
      message: `Recorded ${records.length} attendance entries; flagged ${flaggedCount} absent sheets`,
    });

    res.json({ recorded: records.length, absentSheetsFlagged: flaggedCount });
  });

  // Scenario 8: Human Review Queue
  app.get('/review-queue', requireAuth(['reviewer', 'admin']), async (_req, res) => {
    const rows = await db.select().from(answerSheets).where(eq(answerSheets.status, 'HUMAN_REVIEW'));
    res.json({ queue: rows });
  });

  app.post('/review-queue/:sheetId/resolve', requireAuth(['reviewer', 'admin']), async (req, res) => {
    const cid = getCorrelationId(req);
    const { responses } = req.body || {};
    const [sheet] = await db.select().from(answerSheets).where(eq(answerSheets.id, String(req.params.sheetId)));
    if (!sheet) {
      res.status(404).json({ error: 'Sheet not found' });
      return;
    }
    await db
      .update(answerSheets)
      .set({ responsesJson: responses, status: 'UPLOADED', updatedAt: new Date() })
      .where(eq(answerSheets.id, sheet.id));

    await broker.publish(STREAMS.SCAN_INGEST, {
      eventId: randomUUID(),
      eventType: 'SHEET_HUMAN_RESOLVED',
      schemaVersion: 'v2',
      correlationId: cid,
      occurredAt: new Date().toISOString(),
      producer: 'scoring-service',
      payload: {
        sheetId: sheet.id,
        candidateId: sheet.candidateId,
        shiftId: sheet.shiftId,
        imageKey: sheet.imageKey,
        corrupt: false,
        unreadable: false,
      },
    });
    res.json({ resolved: true, sheetId: sheet.id });
  });

  // Scenario 9: File objection
  app.post('/objections', requireAuth(['candidate', 'admin']), async (req, res) => {
    const { candidateId, shiftId, questionNo, claimedAnswer, paymentId } = req.body || {};
    if (!candidateId || !shiftId || !questionNo || !claimedAnswer || !paymentId) {
      res.status(400).json({ error: 'Missing objection fields' });
      return;
    }
    const objId = `obj-${randomUUID().slice(0, 8)}`;
    const [created] = await db
      .insert(objections)
      .values({
        id: objId,
        candidateId,
        shiftId: Number(shiftId),
        questionNo: Number(questionNo),
        claimedAnswer,
        paymentId,
        status: 'PENDING',
        refunded: false,
      })
      .returning();
    res.status(201).json({ objection: created });
  });

  // Scenario 9 & 10: Revise Answer Key + Refund Upheld Objections + Trigger Re-scoring
  app.post('/answer-keys/revise', requireAuth(['admin']), async (req, res) => {
    const cid = getCorrelationId(req);
    const { shiftId, changes, droppedQuestions = [], isFinal = true } = req.body || {};
    if (!shiftId) {
      res.status(400).json({ error: 'shiftId required' });
      return;
    }

    const existingKeys = await db
      .select()
      .from(answerKeys)
      .where(eq(answerKeys.shiftId, Number(shiftId)))
      .orderBy(desc(answerKeys.version));

    if (existingKeys.length === 0) {
      res.status(404).json({ error: 'No base answer key found for shift' });
      return;
    }

    const latest = existingKeys[0];
    const nextVersion = latest.version + 1;
    const nextKeyMap: Record<string, string[]> = { ...(latest.keyJson as Record<string, string[]>) };
    if (changes && typeof changes === 'object') {
      for (const [q, ans] of Object.entries(changes)) {
        nextKeyMap[q] = Array.isArray(ans) ? ans.map(String) : [String(ans)];
      }
    }
    const dropped = Array.from(new Set([...(latest.droppedQuestionsJson as number[]), ...droppedQuestions.map(Number)]));

    await db.insert(answerKeys).values({
      id: `key-s${shiftId}-v${nextVersion}`,
      shiftId: Number(shiftId),
      version: nextVersion,
      isFinal: Boolean(isFinal),
      keyJson: nextKeyMap,
      droppedQuestionsJson: dropped,
    });

    // Resolve objections for this shift and refund upheld ones exactly once
    const shiftObjections = await db
      .select()
      .from(objections)
      .where(and(eq(objections.shiftId, Number(shiftId)), eq(objections.status, 'PENDING')));

    let upheldCount = 0;
    for (const obj of shiftObjections) {
      const qKey = nextKeyMap[String(obj.questionNo)] || [];
      const isUpheld = dropped.includes(obj.questionNo) || qKey.includes(obj.claimedAnswer);
      await db
        .update(objections)
        .set({ status: isUpheld ? 'UPHELD' : 'REJECTED', refunded: isUpheld })
        .where(eq(objections.id, obj.id));

      if (isUpheld) {
        upheldCount += 1;
        await fetch(`${config.urls.identity}/payments/${obj.paymentId}/refund`, {
          method: 'POST',
          headers: { 'x-correlation-id': cid },
        }).catch((err) => logger.error('Refund call failed', { error: String(err) }));
      }
    }

    // Enqueue re-scoring for all sheets in this shift
    const sheets = await db
      .select()
      .from(answerSheets)
      .where(and(eq(answerSheets.shiftId, Number(shiftId))));

    for (const s of sheets) {
      if (s.status === 'CORRUPT' || s.status === 'ABSENT_FLAGGED' || s.status === 'HUMAN_REVIEW') continue;
      await broker.publish(STREAMS.SCORING_PROCESS, {
        eventId: randomUUID(),
        eventType: 'RESCORE_REQUESTED',
        schemaVersion: 'v2',
        correlationId: cid,
        occurredAt: new Date().toISOString(),
        producer: 'scoring-service',
        payload: {
          sheetId: s.id,
          candidateId: s.candidateId,
          shiftId: s.shiftId,
          answerKeyVersion: nextVersion,
        },
      });
    }

    await db.insert(traceEvents).values({
      correlationId: cid,
      service: 'scoring-service',
      eventType: 'ANSWER_KEY_REVISED',
      message: `Shift ${shiftId} answer key v${nextVersion} published; ${upheldCount} objections upheld; ${sheets.length} sheets queued for re-scoring`,
    });

    res.json({ shiftId: Number(shiftId), version: nextVersion, isFinal, upheldCount, queuedSheets: sheets.length });
  });

  // Normalisation computation across all scored sheets
  app.post('/normalisation/compute', requireAuth(['admin']), async (req, res) => {
    const cid = getCorrelationId(req);
    const { overrideShiftStats } = req.body || {};

    // Check Invariant 6: Are there any sheets still in HUMAN_REVIEW or UPLOADED?
    const pendingReview = await db.select().from(answerSheets).where(eq(answerSheets.status, 'HUMAN_REVIEW'));
    const scoredSheets = await db.select().from(answerSheets).where(eq(answerSheets.status, 'SCORED'));

    if (scoredSheets.length === 0) {
      res.status(400).json({ error: 'No scored sheets available to normalise' });
      return;
    }

    const byShift = new Map<number, number[]>();
    const allRaw: number[] = [];
    for (const s of scoredSheets) {
      const r = s.rawMarks ?? 0;
      allRaw.push(r);
      const arr = byShift.get(s.shiftId) || [];
      arr.push(r);
      byShift.set(s.shiftId, arr);
    }

    const mean = (arr: number[]) => arr.reduce((a, b) => a + b, 0) / (arr.length || 1);
    const stdDev = (arr: number[], m: number) => Math.sqrt(arr.reduce((a, b) => a + (b - m) ** 2, 0) / (arr.length || 1));

    const overallMean = mean(allRaw);
    const overallStdDev = stdDev(allRaw, overallMean);

    const shiftStats: Record<string, { mean: number; stdDev: number; count: number }> = {};
    for (const [shiftId, arr] of byShift.entries()) {
      const m = mean(arr);
      shiftStats[String(shiftId)] = {
        mean: overrideShiftStats?.[shiftId]?.mean ?? m,
        stdDev: overrideShiftStats?.[shiftId]?.stdDev ?? stdDev(arr, m),
        count: arr.length,
      };
    }

    const existingNorms = await db.select().from(normalisations).orderBy(desc(normalisations.version));
    const nextNormVer = existingNorms.length > 0 ? existingNorms[0].version + 1 : 1;

    await db.insert(normalisations).values({
      id: `norm-v${nextNormVer}`,
      version: nextNormVer,
      shiftStatsJson: shiftStats,
      overallMean,
      overallStdDev,
    });

    // Fetch candidate DOBs from identity-service (no cross-DB read)
    const { candidates: allCands } = (await (
      await fetch(`${config.urls.identity}/candidates`, {
        headers: { authorization: req.headers.authorization || '', 'x-correlation-id': cid },
      })
    ).json()) as { candidates: Array<{ id: string; dob: string }> };
    const dobMap = new Map(allCands.map((c) => [c.id, c.dob]));

    for (const s of scoredSheets) {
      const st = shiftStats[String(s.shiftId)];
      const raw = s.rawMarks ?? 0;
      const norm =
        st.stdDev === 0 ? Number(overallMean.toFixed(2)) : Number((((raw - st.mean) / st.stdDev) * overallStdDev + overallMean).toFixed(2));

      await db
        .insert(candidateScores)
        .values({
          id: `score-${s.candidateId}`,
          candidateId: s.candidateId,
          shiftId: s.shiftId,
          rawMarks: raw,
          normalisedMarks: norm,
          wrongCount: s.wrongCount ?? 0,
          dob: dobMap.get(s.candidateId) || '1998-01-01',
          sheetImageKey: s.imageKey,
          answerKeyVersion: s.answerKeyVersion ?? 1,
          normalisationVersion: nextNormVer,
        })
        .onConflictDoUpdate({
          target: candidateScores.candidateId,
          set: {
            rawMarks: raw,
            normalisedMarks: norm,
            wrongCount: s.wrongCount ?? 0,
            sheetImageKey: s.imageKey,
            answerKeyVersion: s.answerKeyVersion ?? 1,
            normalisationVersion: nextNormVer,
            updatedAt: new Date(),
          },
        });
    }

    await broker.publish(STREAMS.RESULTS_EVENTS, {
      eventId: randomUUID(),
      eventType: 'SCORES_NORMALISED',
      schemaVersion: 'v2',
      correlationId: cid,
      occurredAt: new Date().toISOString(),
      producer: 'scoring-service',
      payload: {
        normalisationVersion: nextNormVer,
        scoredCount: scoredSheets.length,
        pendingHumanReview: pendingReview.length,
      },
    });

    res.json({
      normalisationVersion: nextNormVer,
      scoredCount: scoredSheets.length,
      pendingHumanReview: pendingReview.length,
      shiftStats,
      overallMean: Number(overallMean.toFixed(2)),
      overallStdDev: Number(overallStdDev.toFixed(2)),
    });
  });

  app.get('/scores', requireAuth(['admin', 'helpdesk']), async (_req, res) => {
    const rows = await db.select().from(candidateScores);
    res.json({ scores: rows });
  });

  app.get('/scores/:candidateId', requireAuth(['candidate', 'admin', 'helpdesk']), async (req, res) => {
    const user = getAuthUser(req)!;
    const candidateId = String(req.params.candidateId);
    if (user.role === 'candidate' && user.id !== `user-${candidateId}` && !user.email.includes(candidateId.replace('cand-', ''))) {
      res.status(403).json({ error: 'Forbidden: cannot view another candidate score' });
      return;
    }
    const [score] = await db.select().from(candidateScores).where(eq(candidateScores.candidateId, candidateId));
    const [sheet] = await db.select().from(answerSheets).where(eq(answerSheets.candidateId, candidateId));
    res.json({ score: score || null, sheet: sheet || null });
  });

  app.get('/sheets/stats', async (_req, res) => {
    const rows = await db.select().from(answerSheets);
    const counts: Record<string, number> = {};
    for (const r of rows) {
      counts[r.status] = (counts[r.status] || 0) + 1;
    }
    res.json({ total: rows.length, byStatus: counts });
  });

  return app;
}

if (import.meta.url === `file://${process.argv[1]}` || process.argv[1]?.endsWith('scoring-service/src/index.ts') || process.argv[1]?.endsWith('scoring-service/dist/index.js')) {
  const app = createScoringApp();
  app.listen(config.ports.scoring, () => {
    logger.info(`scoring-service listening on ${config.ports.scoring}`);
  });
}
