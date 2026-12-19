import express from 'express';
import cors from 'cors';
import { eq, desc } from 'drizzle-orm';
import { config, correlationMiddleware, createLogger, requireAuth } from '@parikshahub/shared';
import { getDb, notifications, traceEvents } from '@parikshahub/db';

const logger = createLogger('notification-service');

export function createNotificationApp() {
  const app = express();
  app.use(cors());
  app.use(express.json());
  app.use(correlationMiddleware('notification-service'));

  const db = getDb();

  app.get('/health', (_req, res) => {
    res.json({ status: 'ok', service: 'notification-service' });
  });

  app.get('/notifications', requireAuth(['admin', 'helpdesk', 'candidate']), async (req, res) => {
    const candidateId = req.query.candidateId ? String(req.query.candidateId) : null;
    const rows = candidateId
      ? await db.select().from(notifications).where(eq(notifications.candidateId, candidateId))
      : await db.select().from(notifications).orderBy(desc(notifications.createdAt)).limit(200);
    res.json({ notifications: rows });
  });

  app.post('/notifications/whatsapp-receipt', async (req, res) => {
    const { providerMsgId, status } = req.body || {};
    if (!providerMsgId) {
      res.status(400).json({ error: 'providerMsgId required' });
      return;
    }
    await db
      .update(notifications)
      .set({ status: status === 'DELIVERED' ? 'DELIVERED' : 'FAILED', updatedAt: new Date() })
      .where(eq(notifications.providerMsgId, providerMsgId));
    res.json({ ok: true });
  });

  app.get('/traces/:correlationId', requireAuth(['admin', 'helpdesk']), async (req, res) => {
    const cid = String(req.params.correlationId);
    const rows = await db
      .select()
      .from(traceEvents)
      .where(eq(traceEvents.correlationId, cid))
      .orderBy(traceEvents.id);
    res.json({ correlationId: cid, events: rows });
  });

  app.get('/traces', requireAuth(['admin', 'helpdesk']), async (_req, res) => {
    const rows = await db.select().from(traceEvents).orderBy(desc(traceEvents.id)).limit(100);
    res.json({ events: rows });
  });

  return app;
}

if (import.meta.url === `file://${process.argv[1]}` || process.argv[1]?.endsWith('notification-service/src/index.ts') || process.argv[1]?.endsWith('notification-service/dist/index.js')) {
  const app = createNotificationApp();
  app.listen(config.ports.notification, () => {
    logger.info(`notification-service listening on ${config.ports.notification}`);
  });
}
