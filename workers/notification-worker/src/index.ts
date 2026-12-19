import { randomUUID } from 'node:crypto';
import { eq } from 'drizzle-orm';
import {
  config,
  createLogger,
  createBrokerClient,
  signHmac,
  STREAMS,
  type DomainEvent,
  type StreamMessage,
} from '@parikshahub/shared';
import { getDb, notifications, departmentNotifications, traceEvents } from '@parikshahub/db';

const logger = createLogger('notification-worker');
const GROUP = 'notification-workers';

export async function processNotifyDispatch(
  msg: StreamMessage,
  broker: ReturnType<typeof createBrokerClient>,
  consumerName: string
) {
  const db = getDb();
  const event = msg.data as unknown as DomainEvent<{
    candidateId: string;
    dedupKey: string;
    [key: string]: unknown;
  }>;
  const p = event.payload;
  const cid = event.correlationId || randomUUID();

  // Invariant 9: Deduplicate by (dedupKey, 'SMS')
  const notifId = `notif-${randomUUID().slice(0, 10)}`;
  const inserted = await db
    .insert(notifications)
    .values({
      id: notifId,
      candidateId: p.candidateId,
      eventType: event.eventType,
      dedupKey: p.dedupKey,
      channel: 'SMS',
      status: 'PENDING',
      correlationId: cid,
    })
    .onConflictDoNothing()
    .returning();

  if (inserted.length === 0) {
    // Already dispatched on SMS for this dedupKey!
    await broker.ack(msg.stream, GROUP, msg.id);
    return;
  }

  // Call SMS vendor with back-pressure retry on 429
  let smsRes: Response | null = null;
  for (let attempt = 0; attempt < 5; attempt++) {
    smsRes = await fetch(`${config.urls.simulators}/sim/sms/send`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-correlation-id': cid },
      body: JSON.stringify({
        candidateId: p.candidateId,
        message: `ParikshaHub: ${event.eventType}`,
      }),
    });
    if (smsRes.status !== 429) break;
    await new Promise((r) => setTimeout(r, 100 * (attempt + 1)));
  }

  if (smsRes && smsRes.ok) {
    const data = (await smsRes.json()) as { msgId: string };
    await db
      .update(notifications)
      .set({ status: 'SENT', providerMsgId: data.msgId, updatedAt: new Date() })
      .where(eq(notifications.id, notifId));

    // Enqueue reconciliation check to detect 2% silent drops
    await broker.publish(STREAMS.NOTIFY_RECONCILE, {
      eventId: randomUUID(),
      eventType: 'SMS_RECONCILE_CHECK',
      schemaVersion: 'v2',
      correlationId: cid,
      occurredAt: new Date().toISOString(),
      producer: `notification-worker:${consumerName}`,
      payload: {
        notificationId: notifId,
        providerMsgId: data.msgId,
        candidateId: p.candidateId,
        dedupKey: p.dedupKey,
        originalEventType: event.eventType,
      },
    });
  } else {
    await db.update(notifications).set({ status: 'FAILED', updatedAt: new Date() }).where(eq(notifications.id, notifId));
  }

  await broker.ack(msg.stream, GROUP, msg.id);
}

export async function processNotifyReconcile(
  msg: StreamMessage,
  broker: ReturnType<typeof createBrokerClient>,
  consumerName: string
) {
  const db = getDb();
  const event = msg.data as unknown as DomainEvent<{
    notificationId: string;
    providerMsgId: string;
    candidateId: string;
    dedupKey: string;
    originalEventType: string;
  }>;
  const p = event.payload;
  const cid = event.correlationId || randomUUID();

  const statusRes = await fetch(`${config.urls.simulators}/sim/sms/status/${p.providerMsgId}`);
  if (statusRes.ok) {
    const st = (await statusRes.json()) as { status: string };
    if (st.status === 'DELIVERED') {
      await db.update(notifications).set({ status: 'DELIVERED', updatedAt: new Date() }).where(eq(notifications.id, p.notificationId));
      await broker.ack(msg.stream, GROUP, msg.id);
      return;
    }

    // SMS was silently dropped! Fallback to WhatsApp (deduped by (dedupKey, 'WHATSAPP'))
    await db.update(notifications).set({ status: 'FAILED', updatedAt: new Date() }).where(eq(notifications.id, p.notificationId));
    const waId = `notif-${randomUUID().slice(0, 10)}`;
    const insertedWa = await db
      .insert(notifications)
      .values({
        id: waId,
        candidateId: p.candidateId,
        eventType: p.originalEventType,
        dedupKey: p.dedupKey,
        channel: 'WHATSAPP',
        status: 'PENDING',
        correlationId: cid,
      })
      .onConflictDoNothing()
      .returning();

    if (insertedWa.length > 0) {
      const waRes = await fetch(`${config.urls.simulators}/sim/whatsapp/send`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'x-correlation-id': cid },
        body: JSON.stringify({
          candidateId: p.candidateId,
          message: `ParikshaHub (Fallback): ${p.originalEventType}`,
          receiptCallbackUrl: `${config.urls.notification}/notifications/whatsapp-receipt`,
        }),
      });
      if (waRes.ok) {
        const waData = (await waRes.json()) as { msgId: string };
        await db
          .update(notifications)
          .set({ status: 'SENT', providerMsgId: waData.msgId, updatedAt: new Date() })
          .where(eq(notifications.id, waId));
        await db.insert(traceEvents).values({
          correlationId: cid,
          service: `notification-worker:${consumerName}`,
          eventType: 'SMS_DROPPED_WHATSAPP_FALLBACK',
          message: `SMS ${p.providerMsgId} dropped -> sent WhatsApp ${waData.msgId} to ${p.candidateId}`,
        });
      }
    }
  }

  await broker.ack(msg.stream, GROUP, msg.id);
}

export async function processDeptWebhook(
  msg: StreamMessage,
  broker: ReturnType<typeof createBrokerClient>,
  consumerName: string
) {
  const db = getDb();
  const event = msg.data as unknown as DomainEvent<{
    notificationId: string;
    departmentId: string;
    webhookUrl: string;
    webhookSecret: string;
    body: Record<string, unknown>;
    attempt?: number;
  }>;
  const p = event.payload;
  const cid = event.correlationId || randomUUID();
  const attempt = (p.attempt || 0) + 1;

  const bodyStr = JSON.stringify(p.body);
  const sig = signHmac(bodyStr, p.webhookSecret);

  try {
    const res = await fetch(p.webhookUrl, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-parikshahub-signature': sig,
        'x-correlation-id': cid,
      },
      body: bodyStr,
      signal: AbortSignal.timeout(2000),
    });

    if (res.ok) {
      await db
        .update(departmentNotifications)
        .set({ status: 'DELIVERED', attempts: attempt, updatedAt: new Date() })
        .where(eq(departmentNotifications.id, p.notificationId));
      await broker.ack(msg.stream, GROUP, msg.id);
      return;
    }
    throw new Error(`HTTP ${res.status}`);
  } catch (err) {
    await db
      .update(departmentNotifications)
      .set({ status: 'PENDING', attempts: attempt, lastError: String(err), updatedAt: new Date() })
      .where(eq(departmentNotifications.id, p.notificationId));

    // Retry with backoff by re-queueing if under max attempts, else leave in PENDING/DLQ
    if (attempt < 10) {
      setTimeout(() => {
        void broker.publish(STREAMS.DEPT_WEBHOOK, {
          ...event,
          payload: { ...p, attempt },
        });
      }, Math.min(200 * attempt, 1500));
    } else {
      await db
        .update(departmentNotifications)
        .set({ status: 'DLQ', attempts: attempt, lastError: String(err), updatedAt: new Date() })
        .where(eq(departmentNotifications.id, p.notificationId));
      await broker.publish(STREAMS.DLQ, {
        eventId: randomUUID(),
        eventType: 'DEPT_WEBHOOK_DLQ',
        schemaVersion: 'v2',
        correlationId: cid,
        occurredAt: new Date().toISOString(),
        producer: `notification-worker:${consumerName}`,
        payload: p,
      });
    }
    await broker.ack(msg.stream, GROUP, msg.id);
  }
}

export async function startNotificationWorker(consumerName = `notify-${process.pid}`) {
  const broker = createBrokerClient();
  await broker.ensureGroup(STREAMS.NOTIFY_DISPATCH, GROUP);
  await broker.ensureGroup(STREAMS.NOTIFY_RECONCILE, GROUP);
  await broker.ensureGroup(STREAMS.DEPT_WEBHOOK, GROUP);

  logger.info(`Started notification-worker (${consumerName})`);

  let stopped = false;
  const run = async () => {
    while (!stopped) {
      try {
        const dispatchMsgs = await broker.consume(STREAMS.NOTIFY_DISPATCH, GROUP, consumerName, 15, 50);
        for (const m of dispatchMsgs) await processNotifyDispatch(m, broker, consumerName);

        const reconcileMsgs = await broker.consume(STREAMS.NOTIFY_RECONCILE, GROUP, consumerName, 15, 50);
        for (const m of reconcileMsgs) await processNotifyReconcile(m, broker, consumerName);

        const deptMsgs = await broker.consume(STREAMS.DEPT_WEBHOOK, GROUP, consumerName, 10, 50);
        for (const m of deptMsgs) await processDeptWebhook(m, broker, consumerName);
      } catch (err) {
        logger.error('notification-worker loop error', { error: String(err) });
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

if (import.meta.url === `file://${process.argv[1]}` || process.argv[1]?.endsWith('notification-worker/src/index.ts') || process.argv[1]?.endsWith('notification-worker/dist/index.js')) {
  void startNotificationWorker(process.env.WORKER_NAME || `notify-${process.pid}`);
}
