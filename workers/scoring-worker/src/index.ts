import { randomUUID } from 'node:crypto';
import { eq, and, desc } from 'drizzle-orm';
import {
  createLogger,
  createBrokerClient,
  STREAMS,
  type DomainEvent,
  type StreamMessage,
} from '@parikshahub/shared';
import { getDb, answerSheets, answerKeys, attendance, traceEvents } from '@parikshahub/db';

const logger = createLogger('scoring-worker');
const GROUP = 'scoring-workers';

function scoreResponses(
  responses: Record<string, string | null>,
  keyMap: Record<string, string[]>,
  droppedQuestions: number[]
) {
  const droppedSet = new Set(droppedQuestions);
  let raw = 0;
  let wrongCount = 0;
  let blankCount = 0;

  for (const [qStr, validAnswers] of Object.entries(keyMap)) {
    const qNo = Number(qStr);
    if (droppedSet.has(qNo)) {
      raw += 1;
      continue;
    }
    const ans = responses[qStr];
    if (!ans) {
      blankCount += 1;
    } else if (validAnswers.includes(ans)) {
      raw += 1;
    } else {
      raw -= 0.25;
      wrongCount += 1;
    }
  }
  return { rawMarks: Number(raw.toFixed(2)), wrongCount, blankCount };
}

export async function processScoringMessage(
  msg: StreamMessage,
  broker: ReturnType<typeof createBrokerClient>,
  consumerName: string
) {
  const db = getDb();
  const event = msg.data as unknown as DomainEvent<{
    sheetId: string;
    candidateId: string;
    shiftId: number;
    corrupt?: boolean;
    unreadable?: boolean;
    answerKeyVersion?: number;
  }>;
  const p = event.payload;
  const cid = event.correlationId || randomUUID();

  // Scenario 16: Corrupt sheet goes to DLQ & alert without blocking queue
  if (p.corrupt) {
    await db.update(answerSheets).set({ status: 'CORRUPT', updatedAt: new Date() }).where(eq(answerSheets.id, p.sheetId));
    await broker.publish(STREAMS.DLQ, {
      eventId: randomUUID(),
      eventType: 'CORRUPT_SHEET_DETECTED',
      schemaVersion: 'v2',
      correlationId: cid,
      occurredAt: new Date().toISOString(),
      producer: `scoring-worker:${consumerName}`,
      payload: { sheetId: p.sheetId, candidateId: p.candidateId, reason: 'Corrupt image data' },
    });
    await db.insert(traceEvents).values({
      correlationId: cid,
      service: `scoring-worker:${consumerName}`,
      eventType: 'CORRUPT_SHEET_DLQ',
      message: `Sheet ${p.sheetId} corrupt -> sent to DLQ`,
    });
    await broker.ack(msg.stream, GROUP, msg.id);
    return;
  }

  // Scenario 8: Unreadable sheet goes to human review queue
  if (p.unreadable) {
    await db.update(answerSheets).set({ status: 'HUMAN_REVIEW', updatedAt: new Date() }).where(eq(answerSheets.id, p.sheetId));
    await db.insert(traceEvents).values({
      correlationId: cid,
      service: `scoring-worker:${consumerName}`,
      eventType: 'SHEET_HUMAN_REVIEW',
      message: `Sheet ${p.sheetId} unreadable -> sent to human review queue`,
    });
    await broker.ack(msg.stream, GROUP, msg.id);
    return;
  }

  // Scenario 15: Check attendance before scoring
  const [att] = await db
    .select()
    .from(attendance)
    .where(and(eq(attendance.candidateId, p.candidateId), eq(attendance.shiftId, p.shiftId)));
  if (att && !att.present) {
    await db.update(answerSheets).set({ status: 'ABSENT_FLAGGED', rawMarks: null, updatedAt: new Date() }).where(eq(answerSheets.id, p.sheetId));
    await broker.ack(msg.stream, GROUP, msg.id);
    return;
  }

  const [sheet] = await db.select().from(answerSheets).where(eq(answerSheets.id, p.sheetId));
  if (!sheet || sheet.status === 'CORRUPT' || sheet.status === 'ABSENT_FLAGGED') {
    await broker.ack(msg.stream, GROUP, msg.id);
    return;
  }

  const keys = await db
    .select()
    .from(answerKeys)
    .where(eq(answerKeys.shiftId, p.shiftId))
    .orderBy(desc(answerKeys.version));
  if (keys.length === 0) {
    await broker.ack(msg.stream, GROUP, msg.id);
    return;
  }
  const activeKey = p.answerKeyVersion ? keys.find((k) => k.version === p.answerKeyVersion) || keys[0] : keys[0];

  const scored = scoreResponses(
    (sheet.responsesJson as Record<string, string | null>) || {},
    activeKey.keyJson as Record<string, string[]>,
    activeKey.droppedQuestionsJson as number[]
  );

  await db
    .update(answerSheets)
    .set({
      status: 'SCORED',
      rawMarks: scored.rawMarks,
      wrongCount: scored.wrongCount,
      blankCount: scored.blankCount,
      answerKeyVersion: activeKey.version,
      updatedAt: new Date(),
    })
    .where(eq(answerSheets.id, sheet.id));

  await db.insert(traceEvents).values({
    correlationId: cid,
    service: `scoring-worker:${consumerName}`,
    eventType: 'SHEET_SCORED',
    message: `Scored sheet ${sheet.id} (raw=${scored.rawMarks}, key=v${activeKey.version})`,
    metadataJson: { sheetId: sheet.id, candidateId: p.candidateId, rawMarks: scored.rawMarks, keyVersion: activeKey.version },
  });

  await broker.ack(msg.stream, GROUP, msg.id);
}

export async function startScoringWorker(consumerName = `scoring-${process.pid}`) {
  const broker = createBrokerClient();
  await broker.ensureGroup(STREAMS.SCAN_INGEST, GROUP);
  await broker.ensureGroup(STREAMS.SCORING_PROCESS, GROUP);

  logger.info(`Started scoring-worker (${consumerName})`);

  let stopped = false;
  const run = async () => {
    let tick = 0;
    while (!stopped) {
      try {
        let msgs = await broker.consume(STREAMS.SCAN_INGEST, GROUP, consumerName, 10, 50);
        if (msgs.length === 0) {
          msgs = await broker.consume(STREAMS.SCORING_PROCESS, GROUP, consumerName, 10, 50);
        }
        if (msgs.length === 0 && tick % 5 === 0) {
          const claimed1 = await broker.autoclaim(STREAMS.SCAN_INGEST, GROUP, consumerName, 2000, 10);
          const claimed2 = await broker.autoclaim(STREAMS.SCORING_PROCESS, GROUP, consumerName, 2000, 10);
          msgs = [...claimed1, ...claimed2];
        }
        for (const msg of msgs) {
          await processScoringMessage(msg, broker, consumerName);
        }
        tick++;
      } catch (err) {
        logger.error('scoring-worker loop error', { error: String(err) });
        await new Promise((r) => setTimeout(r, 300));
      }
    }
  };
  void run();
  return async () => {
    stopped = true;
    await broker.close();
  };
}

if (import.meta.url === `file://${process.argv[1]}` || process.argv[1]?.endsWith('scoring-worker/src/index.ts') || process.argv[1]?.endsWith('scoring-worker/dist/index.js')) {
  void startScoringWorker(process.env.WORKER_NAME || `scoring-${process.pid}`);
}
