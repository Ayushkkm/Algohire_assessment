import { createHash, randomUUID } from 'node:crypto';
import express from 'express';
import cors from 'cors';
import { eq, desc } from 'drizzle-orm';
import {
  config,
  correlationMiddleware,
  getCorrelationId,
  createLogger,
  requireAuth,
  getAuthUser,
  createBrokerClient,
  SystemClock,
  STREAMS,
} from '@parikshahub/shared';
import { getDb, runTx, publicationConfig, resultRevisions, meritList, departments, departmentNotifications, traceEvents } from '@parikshahub/db';

const logger = createLogger('results-service');

interface ScoreRecord {
  candidateId: string;
  shiftId: number;
  rawMarks: number;
  normalisedMarks: number;
  wrongCount: number;
  dob: string;
  sheetImageKey: string;
  answerKeyVersion: number;
  normalisationVersion: number;
}

export function rankScores(scores: ScoreRecord[], depts: Array<{ id: string; name: string; postsQuota: number }>) {
  const sorted = [...scores].sort((a, b) => {
    if (b.normalisedMarks !== a.normalisedMarks) return b.normalisedMarks - a.normalisedMarks;
    if (a.wrongCount !== b.wrongCount) return a.wrongCount - b.wrongCount;
    if (a.dob !== b.dob) return a.dob.localeCompare(b.dob);
    return a.candidateId.localeCompare(b.candidateId);
  });

  let deptIdx = 0;
  let deptFilled = 0;
  return sorted.map((s, idx) => {
    let departmentId: string | null = null;
    let postName: string | null = null;
    while (deptIdx < depts.length && deptFilled >= depts[deptIdx].postsQuota) {
      deptIdx++;
      deptFilled = 0;
    }
    if (deptIdx < depts.length) {
      departmentId = depts[deptIdx].id;
      postName = `${depts[deptIdx].name} Officer`;
      deptFilled++;
    }
    return {
      ...s,
      rank: idx + 1,
      departmentId,
      postName,
    };
  });
}

export function computeMeritHash(rows: Array<{ candidateId: string; rank: number; normalisedMarks: number; departmentId: string | null }>) {
  const canonical = rows.map((r) => `${r.rank}:${r.candidateId}:${r.normalisedMarks}:${r.departmentId ?? ''}`).join('|');
  return createHash('sha256').update(canonical).digest('hex');
}

export function createResultsApp(broker = createBrokerClient()) {
  const app = express();
  app.use(cors());
  app.use(express.json());
  app.use(correlationMiddleware('results-service'));

  const db = getDb();
  SystemClock.attachBroker(broker);

  app.get('/health', (_req, res) => {
    res.json({ status: 'ok', service: 'results-service' });
  });

  app.post('/results/schedule', requireAuth(['admin']), async (req, res) => {
    const { publishAt } = req.body || {};
    if (!publishAt) {
      res.status(400).json({ error: 'publishAt ISO timestamp required' });
      return;
    }
    await db
      .insert(publicationConfig)
      .values({ id: 'default', publishAt: new Date(publishAt), isPublished: false, currentRevision: 0 })
      .onConflictDoUpdate({
        target: publicationConfig.id,
        set: { publishAt: new Date(publishAt), updatedAt: new Date() },
      });
    await broker.set('results:publish_at', new Date(publishAt).toISOString());
    res.json({ publishAt: new Date(publishAt).toISOString() });
  });

  // Publish or publish corrected revision (Scenario 12 & 14)
  app.post('/results/publish', requireAuth(['admin']), async (req, res) => {
    const cid = getCorrelationId(req);
    const { reason = 'INITIAL_PUBLICATION', force = false } = req.body || {};

    // Invariant 6: Verify all sheets are scored (unless none uploaded or forced)
    if (!force) {
      const statsRes = await fetch(`${config.urls.scoring}/sheets/stats`, { headers: { 'x-correlation-id': cid } });
      if (statsRes.ok) {
        const stats = (await statsRes.json()) as { byStatus: Record<string, number> };
        const pending = (stats.byStatus.HUMAN_REVIEW || 0) + (stats.byStatus.UPLOADED || 0);
        if (pending > 0) {
          res.status(409).json({ error: `Cannot publish: ${pending} sheets still pending scoring/human review` });
          return;
        }
      }
    }

    const scoresRes = await fetch(`${config.urls.scoring}/scores`, {
      headers: { authorization: req.headers.authorization || '', 'x-correlation-id': cid },
    });
    if (!scoresRes.ok) {
      res.status(502).json({ error: 'Failed to fetch scores from scoring-service' });
      return;
    }
    const { scores } = (await scoresRes.json()) as { scores: ScoreRecord[] };
    const depts = (await db.select().from(departments)).sort((a, b) => a.id.localeCompare(b.id));
    const ranked = rankScores(scores, depts);
    const meritHash = computeMeritHash(ranked);

    const [cfg] = await db.select().from(publicationConfig).where(eq(publicationConfig.id, 'default'));
    const nextRev = (cfg?.currentRevision ?? 0) + 1;
    const now = await SystemClock.now();
    const scheduledIso = await broker.get('results:publish_at');
    const cfgPublishAtMs = scheduledIso
      ? new Date(scheduledIso).getTime()
      : cfg?.publishAt
        ? new Date(cfg.publishAt).getTime()
        : 0;
    const publishAt = cfgPublishAtMs > now.getTime() ? new Date(cfgPublishAtMs) : now;

    await runTx(db, async (tx) => {
      await tx.insert(resultRevisions).values({
        id: `rev-${nextRev}`,
        revisionNumber: nextRev,
        reason,
        publishedAt: now,
        meritHash,
      });

      for (const r of ranked) {
        await tx.insert(meritList).values({
          id: `merit-r${nextRev}-${r.candidateId}`,
          revisionNumber: nextRev,
          candidateId: r.candidateId,
          rank: r.rank,
          normalisedMarks: r.normalisedMarks,
          rawMarks: r.rawMarks,
          wrongCount: r.wrongCount,
          dob: r.dob,
          departmentId: r.departmentId,
          postName: r.postName,
          status: 'ACTIVE',
          sheetImageKey: r.sheetImageKey,
          answerKeyVersion: r.answerKeyVersion,
          normalisationVersion: r.normalisationVersion,
        });
      }

      await tx
        .insert(publicationConfig)
        .values({ id: 'default', publishAt, isPublished: true, currentRevision: nextRev, updatedAt: now })
        .onConflictDoUpdate({
          target: publicationConfig.id,
          set: { isPublished: true, currentRevision: nextRev, publishAt, updatedAt: now },
        });
    });

    // Populate Read Model in Redis/Broker so lookups survive scoring-service going down!
    await broker.set('results:publish_at', publishAt.toISOString());
    await broker.set('results:is_published', 'true');
    await broker.set('results:current_revision', String(nextRev));
    await broker.set(`results:revision_reason:${nextRev}`, reason);

    for (const r of ranked) {
      await broker.set(
        `result:cand:${r.candidateId}`,
        JSON.stringify({
          ...r,
          revisionNumber: nextRev,
          reason,
        })
      );

      await broker.publish(STREAMS.NOTIFY_DISPATCH, {
        eventId: randomUUID(),
        eventType: nextRev === 1 ? 'RESULT_PUBLISHED' : 'RESULT_REVISED',
        schemaVersion: 'v2',
        correlationId: cid,
        occurredAt: now.toISOString(),
        producer: 'results-service',
        payload: {
          candidateId: r.candidateId,
          rank: r.rank,
          normalisedMarks: r.normalisedMarks,
          revisionNumber: nextRev,
          reason,
          dedupKey: `result-rev-${nextRev}:${r.candidateId}`,
        },
      });
    }

    // Enqueue signed department notifications
    for (const d of depts) {
      const selectedForDept = ranked.filter((r) => r.departmentId === d.id);
      const notifId = `dnotif-${randomUUID().slice(0, 8)}`;
      const payload = {
        departmentId: d.id,
        revisionNumber: nextRev,
        reason,
        selectedCount: selectedForDept.length,
        candidates: selectedForDept.map((c) => ({
          candidateId: c.candidateId,
          rank: c.rank,
          normalisedMarks: c.normalisedMarks,
          postName: c.postName,
        })),
      };
      await db.insert(departmentNotifications).values({
        id: notifId,
        departmentId: d.id,
        revisionNumber: nextRev,
        payloadJson: payload,
        status: 'PENDING',
        attempts: 0,
      });
      await broker.publish(STREAMS.DEPT_WEBHOOK, {
        eventId: randomUUID(),
        eventType: 'DEPARTMENT_SELECTION_UPDATED',
        schemaVersion: 'v2',
        correlationId: cid,
        occurredAt: now.toISOString(),
        producer: 'results-service',
        payload: {
          notificationId: notifId,
          departmentId: d.id,
          webhookUrl: d.webhookUrl,
          webhookSecret: d.webhookSecret,
          body: payload,
        },
      });
    }

    await db.insert(traceEvents).values({
      correlationId: cid,
      service: 'results-service',
      eventType: 'RESULTS_PUBLISHED',
      message: `Published revision ${nextRev} (${ranked.length} candidates, hash=${meritHash.slice(0, 12)})`,
    });

    res.json({ revisionNumber: nextRev, reason, publishedCount: ranked.length, meritHash, publishAt: publishAt.toISOString() });
  });

  // Read-Model Result Lookup (Scenario 12: survives scoring-service down, enforces publishAt minute!)
  app.get('/results/:candidateId', requireAuth(['candidate', 'admin', 'helpdesk']), async (req, res) => {
    const user = getAuthUser(req)!;
    const candidateId = String(req.params.candidateId);
    if (user.role === 'candidate' && user.id !== `user-${candidateId}` && !user.email.includes(candidateId.replace('cand-', ''))) {
      res.status(403).json({ error: 'Forbidden: cannot view another candidate result' });
      return;
    }

    const now = await SystemClock.now();
    const cachedPublishAt = await broker.get('results:publish_at');
    const cachedIsPub = await broker.get('results:is_published');

    if (cachedIsPub !== 'true' || !cachedPublishAt || now.getTime() < new Date(cachedPublishAt).getTime()) {
      res.status(403).json({ error: 'Results are not live yet', publishAt: cachedPublishAt });
      return;
    }

    // Fast path from Redis/Broker Read Model
    const cachedResult = await broker.get(`result:cand:${candidateId}`);
    if (cachedResult) {
      res.json({ source: 'read-model-cache', result: JSON.parse(cachedResult) });
      return;
    }

    // Fallback to results DB
    const currentRev = Number((await broker.get('results:current_revision')) || '1');
    const rows = await db
      .select()
      .from(meritList)
      .where(eq(meritList.candidateId, candidateId))
      .orderBy(desc(meritList.revisionNumber));

    if (rows.length === 0) {
      res.status(404).json({ error: 'Result not found for candidate' });
      return;
    }
    const latest = rows[0];
    await broker.set(`result:cand:${candidateId}`, JSON.stringify({ ...latest, revisionNumber: currentRev }));
    res.json({ source: 'read-model-db', result: latest, revisions: rows });
  });

  app.get('/merit', requireAuth(['admin', 'helpdesk', 'department']), async (_req, res) => {
    const now = await SystemClock.now();
    const [cfg] = await db.select().from(publicationConfig).where(eq(publicationConfig.id, 'default'));
    if (!cfg || !cfg.isPublished || now.getTime() < new Date(cfg.publishAt).getTime()) {
      res.status(403).json({ error: 'Results not published yet' });
      return;
    }
    const rows = await db.select().from(meritList).where(eq(meritList.revisionNumber, cfg.currentRevision));
    const revisions = await db.select().from(resultRevisions).orderBy(desc(resultRevisions.revisionNumber));
    res.json({ currentRevision: cfg.currentRevision, meritList: rows.sort((a, b) => a.rank - b.rank), revisions });
  });

  // Scenario 18: Delete merit list and rebuild identically from system history
  app.post('/results/rebuild', requireAuth(['admin']), async (req, res) => {
    const cid = getCorrelationId(req);
    const [cfg] = await db.select().from(publicationConfig).where(eq(publicationConfig.id, 'default'));
    if (!cfg || cfg.currentRevision === 0) {
      res.status(400).json({ error: 'No published revision to rebuild' });
      return;
    }
    const revNum = cfg.currentRevision;
    const [revRow] = await db.select().from(resultRevisions).where(eq(resultRevisions.revisionNumber, revNum));

    // Delete merit list for current revision
    await db.delete(meritList).where(eq(meritList.revisionNumber, revNum));

    // Rebuild from scoring-service history + departments
    const scoresRes = await fetch(`${config.urls.scoring}/scores`, {
      headers: { authorization: req.headers.authorization || '', 'x-correlation-id': cid },
    });
    const { scores } = (await scoresRes.json()) as { scores: ScoreRecord[] };
    const depts = (await db.select().from(departments)).sort((a, b) => a.id.localeCompare(b.id));
    const ranked = rankScores(scores, depts);
    const rebuiltHash = computeMeritHash(ranked);

    for (const r of ranked) {
      await db.insert(meritList).values({
        id: `merit-r${revNum}-${r.candidateId}`,
        revisionNumber: revNum,
        candidateId: r.candidateId,
        rank: r.rank,
        normalisedMarks: r.normalisedMarks,
        rawMarks: r.rawMarks,
        wrongCount: r.wrongCount,
        dob: r.dob,
        departmentId: r.departmentId,
        postName: r.postName,
        status: 'ACTIVE',
        sheetImageKey: r.sheetImageKey,
        answerKeyVersion: r.answerKeyVersion,
        normalisationVersion: r.normalisationVersion,
      });
    }

    res.json({
      rebuiltRevision: revNum,
      originalHash: revRow.meritHash,
      rebuiltHash,
      exactMatch: revRow.meritHash === rebuiltHash,
      rowCount: ranked.length,
    });
  });

  app.get('/departments/notifications', requireAuth(['admin', 'department']), async (_req, res) => {
    const rows = await db.select().from(departmentNotifications);
    res.json({ notifications: rows });
  });

  return app;
}

if (import.meta.url === `file://${process.argv[1]}` || process.argv[1]?.endsWith('results-service/src/index.ts') || process.argv[1]?.endsWith('results-service/dist/index.js')) {
  const app = createResultsApp();
  app.listen(config.ports.results, () => {
    logger.info(`results-service listening on ${config.ports.results}`);
  });
}
