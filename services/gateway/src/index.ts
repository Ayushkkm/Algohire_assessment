import fs from 'node:fs';
import path from 'node:path';
import express from 'express';
import cors from 'cors';
import { config, correlationMiddleware, getCorrelationId, createLogger, createBrokerClient, SystemClock } from '@parikshahub/shared';

const logger = createLogger('gateway');

export function createGatewayApp(broker = createBrokerClient()) {
  const app = express();
  app.use(cors());
  app.use(express.json({ limit: '10mb' }));
  app.use(correlationMiddleware('gateway'));

  SystemClock.attachBroker(broker);

  app.get('/health', async (_req, res) => {
    const clock = await SystemClock.now();
    res.json({ status: 'ok', service: 'gateway', clock: clock.toISOString() });
  });

  app.post('/api/system/clock', async (req, res) => {
    const { isoTime } = req.body || {};
    if (isoTime) {
      const parsed = new Date(isoTime);
      if (Number.isNaN(parsed.getTime())) {
        res.status(400).json({ error: 'Invalid ISO timestamp (e.g. 2026-12-20T10:00:00Z)' });
        return;
      }
      await SystemClock.setSimulatedTime(parsed.toISOString());
    } else {
      await SystemClock.setSimulatedTime(null);
    }
    const now = await SystemClock.now();
    res.json({ simulated: Boolean(isoTime), now: now.toISOString() });
  });

  const proxy = (targetBase: string, stripPrefix = '') => {
    return async (req: express.Request, res: express.Response) => {
      const cid = getCorrelationId(req);
      const targetPath = stripPrefix && req.originalUrl.startsWith(stripPrefix)
        ? req.originalUrl.slice(stripPrefix.length) || '/'
        : req.originalUrl;
      const url = `${targetBase}${targetPath}`;

      try {
        const headers: Record<string, string> = {
          'x-correlation-id': cid,
        };
        if (req.headers.authorization) headers['authorization'] = req.headers.authorization;
        if (req.headers['content-type']) headers['content-type'] = req.headers['content-type'];

        const init: RequestInit = {
          method: req.method,
          headers,
        };
        if (!['GET', 'HEAD'].includes(req.method) && req.body !== undefined) {
          init.body = JSON.stringify(req.body);
          headers['content-type'] = 'application/json';
        }

        const upstream = await fetch(url, init);
        const contentType = upstream.headers.get('content-type') || 'application/json';
        res.status(upstream.status).setHeader('content-type', contentType);
        const buf = Buffer.from(await upstream.arrayBuffer());
        res.send(buf);
      } catch (err) {
        res.status(502).json({ error: `Upstream ${targetBase} unavailable`, detail: String(err) });
      }
    };
  };

  app.use('/api/auth', proxy(config.urls.identity, '/api'));
  app.use('/api/candidates', proxy(config.urls.identity, '/api'));
  app.use('/api/payments', proxy(config.urls.identity, '/api'));

  app.use('/api/centres', proxy(config.urls.allocation, '/api'));
  app.use('/api/allocations', proxy(config.urls.allocation, '/api'));
  app.use('/api/admit-cards', proxy(config.urls.allocation, '/api'));
  app.use('/api/qr', proxy(config.urls.allocation, '/api'));

  app.use('/api/scans', proxy(config.urls.scoring, '/api'));
  app.use('/api/attendance', proxy(config.urls.scoring, '/api'));
  app.use('/api/review-queue', proxy(config.urls.scoring, '/api'));
  app.use('/api/objections', proxy(config.urls.scoring, '/api'));
  app.use('/api/answer-keys', proxy(config.urls.scoring, '/api'));
  app.use('/api/normalisation', proxy(config.urls.scoring, '/api'));
  app.use('/api/scores', proxy(config.urls.scoring, '/api'));
  app.use('/api/sheets', proxy(config.urls.scoring, '/api'));

  app.use('/api/results', proxy(config.urls.results, '/api'));
  app.use('/api/merit', proxy(config.urls.results, '/api'));
  app.use('/api/departments', proxy(config.urls.results, '/api'));

  app.use('/api/notifications', proxy(config.urls.notification, '/api'));
  app.use('/api/traces', proxy(config.urls.notification, '/api'));

  app.use('/api/sim', proxy(config.urls.simulators, '/api'));

  // Serve built React frontend in single-URL / Render deployments
  const frontendDist = path.resolve(process.cwd(), 'frontend/dist');
  if (fs.existsSync(frontendDist)) {
    app.use(express.static(frontendDist));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(frontendDist, 'index.html'));
    });
  }

  return app;
}

if (import.meta.url === `file://${process.argv[1]}` || process.argv[1]?.endsWith('gateway/src/index.ts') || process.argv[1]?.endsWith('gateway/dist/index.js')) {
  const app = createGatewayApp();
  app.listen(config.ports.gateway, () => {
    logger.info(`gateway listening on ${config.ports.gateway}`);
  });
}
