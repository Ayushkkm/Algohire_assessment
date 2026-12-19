import { randomUUID } from 'node:crypto';
import express from 'express';
import cors from 'cors';
import { config, correlationMiddleware, createLogger, verifyHmac } from '@parikshahub/shared';

const logger = createLogger('simulators');

export interface SimFaultConfig {
  paymentTimeout: boolean;
  paymentDuplicateCallback: boolean;
  smsDropRate: number;
  smsRateLimitPerSec: number;
  whatsappDelayMs: number;
  departmentDown: Record<string, boolean>;
}

export function createSimulatorsApp() {
  const app = express();
  app.use(cors());
  app.use(express.json());
  app.use(correlationMiddleware('simulators'));

  const faults: SimFaultConfig = {
    paymentTimeout: false,
    paymentDuplicateCallback: false,
    smsDropRate: 0.02,
    smsRateLimitPerSec: 100,
    whatsappDelayMs: 100,
    departmentDown: {},
  };

  const paymentRecords = new Map<string, { status: string; gatewayTxnId: string }>();
  const smsRecords = new Map<string, { candidateId: string; delivered: boolean }>();
  const deptReceived = new Map<string, Array<{ headers: Record<string, unknown>; body: unknown; signatureValid: boolean }>>();

  let smsWindowStart = Date.now();
  let smsWindowCount = 0;

  app.get('/health', (_req, res) => {
    res.json({ status: 'ok', service: 'simulators' });
  });

  app.get('/sim/config', (_req, res) => {
    res.json({ faults });
  });

  app.post('/sim/config', (req, res) => {
    Object.assign(faults, req.body || {});
    if (req.body?.departmentDown) {
      faults.departmentDown = { ...faults.departmentDown, ...req.body.departmentDown };
    }
    res.json({ faults });
  });

  // Payment Gateway Simulator
  app.post('/sim/payment/charge', async (req, res) => {
    const { paymentId, idempotencyKey, callbackUrl } = req.body || {};
    const gatewayTxnId = `gw-${randomUUID().slice(0, 8)}`;
    paymentRecords.set(paymentId, { status: 'PAID', gatewayTxnId });

    const fireCallback = async () => {
      if (!callbackUrl) return;
      await fetch(callbackUrl, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ paymentId, idempotencyKey, gatewayTxnId, status: 'SUCCESS' }),
      }).catch(() => {});
    };

    if (faults.paymentTimeout) {
      // Simulate timeout, then fire duplicate callbacks asynchronously
      setTimeout(() => void fireCallback(), 150);
      if (faults.paymentDuplicateCallback) {
        setTimeout(() => void fireCallback(), 350);
      }
      setTimeout(() => {
        if (!res.headersSent) res.status(504).json({ error: 'Gateway timeout' });
      }, 2500);
      return;
    }

    setTimeout(() => void fireCallback(), 50);
    if (faults.paymentDuplicateCallback) {
      setTimeout(() => void fireCallback(), 150);
    }
    res.json({ status: 'ACCEPTED', gatewayTxnId });
  });

  app.get('/sim/payment/status/:paymentId', (req, res) => {
    const rec = paymentRecords.get(String(req.params.paymentId));
    if (!rec) {
      res.status(404).json({ error: 'Unknown payment' });
      return;
    }
    res.json(rec);
  });

  // SMS Vendor Simulator (100/sec limit + configurable silent drop)
  app.post('/sim/sms/send', (req, res) => {
    const now = Date.now();
    if (now - smsWindowStart >= 1000) {
      smsWindowStart = now;
      smsWindowCount = 0;
    }
    smsWindowCount += 1;
    if (smsWindowCount > faults.smsRateLimitPerSec) {
      res.status(429).json({ error: 'SMS vendor rate limit exceeded' });
      return;
    }

    const { candidateId, message } = req.body || {};
    const msgId = `sms-${randomUUID().slice(0, 8)}`;
    const dropped = Math.random() < faults.smsDropRate;
    smsRecords.set(msgId, { candidateId, delivered: !dropped });

    // Vendor always says 202 Accepted even when it silently drops 2%!
    res.status(202).json({ accepted: true, msgId, length: String(message || '').length });
  });

  app.get('/sim/sms/status/:msgId', (req, res) => {
    const rec = smsRecords.get(String(req.params.msgId));
    if (!rec) {
      res.status(404).json({ error: 'Not found' });
      return;
    }
    res.json({ msgId: req.params.msgId, status: rec.delivered ? 'DELIVERED' : 'DROPPED' });
  });

  app.get('/sim/sms/stats', (_req, res) => {
    let delivered = 0;
    let dropped = 0;
    for (const r of smsRecords.values()) {
      if (r.delivered) delivered++;
      else dropped++;
    }
    res.json({ total: smsRecords.size, delivered, dropped });
  });

  // WhatsApp Vendor Simulator (reliable, delayed delivery receipt)
  app.post('/sim/whatsapp/send', (req, res) => {
    const { candidateId, receiptCallbackUrl } = req.body || {};
    const msgId = `wa-${randomUUID().slice(0, 8)}`;
    if (receiptCallbackUrl) {
      setTimeout(() => {
        void fetch(receiptCallbackUrl, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ providerMsgId: msgId, candidateId, status: 'DELIVERED' }),
        }).catch(() => {});
      }, faults.whatsappDelayMs);
    }
    res.status(202).json({ accepted: true, msgId });
  });

  // Department Webhook Receiver Simulator (verifies HMAC signature!)
  app.post('/sim/department/:deptId/webhook', (req, res) => {
    const deptId = String(req.params.deptId);
    if (faults.departmentDown[deptId]) {
      res.status(503).json({ error: `Department ${deptId} endpoint temporarily down` });
      return;
    }
    const sig = String(req.headers['x-parikshahub-signature'] || '');
    const secret = `secret-${deptId}`;
    const signatureValid = verifyHmac(JSON.stringify(req.body), sig, secret);
    const list = deptReceived.get(deptId) || [];
    list.push({ headers: { signature: sig }, body: req.body, signatureValid });
    deptReceived.set(deptId, list);
    res.json({ received: true, signatureValid });
  });

  app.get('/sim/department/:deptId/received', (req, res) => {
    const deptId = String(req.params.deptId);
    res.json({ departmentId: deptId, messages: deptReceived.get(deptId) || [] });
  });

  return app;
}

if (import.meta.url === `file://${process.argv[1]}` || process.argv[1]?.endsWith('simulators/src/index.ts') || process.argv[1]?.endsWith('simulators/dist/index.js')) {
  const app = createSimulatorsApp();
  app.listen(config.ports.simulators, () => {
    logger.info(`simulators listening on ${config.ports.simulators}`);
  });
}
