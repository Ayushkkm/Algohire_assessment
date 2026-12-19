import { randomUUID } from 'node:crypto';
import type { Request, Response, NextFunction } from 'express';

export interface LogContext {
  correlationId?: string;
  service: string;
  [key: string]: unknown;
}

export function createLogger(service: string) {
  const log = (level: 'INFO' | 'WARN' | 'ERROR' | 'DEBUG', msg: string, meta?: Record<string, unknown>) => {
    const entry = {
      ts: new Date().toISOString(),
      level,
      service,
      msg,
      ...meta,
    };
    if (level === 'ERROR') {
      console.error(JSON.stringify(entry));
    } else {
      console.log(JSON.stringify(entry));
    }
  };

  return {
    info: (msg: string, meta?: Record<string, unknown>) => log('INFO', msg, meta),
    warn: (msg: string, meta?: Record<string, unknown>) => log('WARN', msg, meta),
    error: (msg: string, meta?: Record<string, unknown>) => log('ERROR', msg, meta),
    debug: (msg: string, meta?: Record<string, unknown>) => log('DEBUG', msg, meta),
  };
}

export function correlationMiddleware(service: string) {
  const logger = createLogger(service);
  return (req: Request, res: Response, next: NextFunction) => {
    const cid = (req.headers['x-correlation-id'] as string) || randomUUID();
    (req as Request & { correlationId: string }).correlationId = cid;
    res.setHeader('x-correlation-id', cid);
    const start = Date.now();
    res.on('finish', () => {
      if (req.path !== '/health') {
        logger.info(`${req.method} ${req.path}`, {
          correlationId: cid,
          status: res.statusCode,
          durationMs: Date.now() - start,
        });
      }
    });
    next();
  };
}

export function getCorrelationId(req: Request): string {
  return (req as Request & { correlationId?: string }).correlationId || (req.headers['x-correlation-id'] as string) || randomUUID();
}
