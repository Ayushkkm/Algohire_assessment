import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { PGlite } from '@electric-sql/pglite';
import { Pool } from 'pg';
import { drizzle as drizzlePg } from 'drizzle-orm/node-postgres';
import { drizzle as drizzleProxy } from 'drizzle-orm/pg-proxy';
import { config } from '@parikshahub/shared';
import * as schema from './schema.js';
import { INITIAL_MIGRATION_SQL } from './migrations.js';

export type DbClient = ReturnType<typeof drizzlePg<typeof schema>>;

let cachedDb: DbClient | null = null;
let cachedPool: Pool | null = null;

export function getDb(): DbClient {
  if (cachedDb) return cachedDb;

  if (config.databaseUrl.startsWith('postgres://') || config.databaseUrl.startsWith('postgresql://')) {
    cachedPool = new Pool({ connectionString: config.databaseUrl, max: 20 });
    cachedDb = drizzlePg(cachedPool, { schema });
    return cachedDb;
  }

  // Local zero-Docker PGlite HTTP proxy mode
  cachedDb = drizzleProxy(
    async (sql, params, method) => {
      const res = await fetch(`${config.databaseUrl}/query`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ sql, params, method }),
      });
      if (!res.ok) {
        const text = await res.text();
        throw new Error(`PG Proxy Error: ${text}`);
      }
      return (await res.json()) as { rows: unknown[] };
    },
    { schema }
  ) as unknown as DbClient;

  return cachedDb;
}

export async function runMigrations(): Promise<void> {
  if (config.databaseUrl.startsWith('postgres://') || config.databaseUrl.startsWith('postgresql://')) {
    const pool = new Pool({ connectionString: config.databaseUrl });
    await pool.query(INITIAL_MIGRATION_SQL);
    await pool.end();
    return;
  }
  const res = await fetch(`${config.databaseUrl}/exec`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ sql: INITIAL_MIGRATION_SQL }),
  });
  if (!res.ok) throw new Error(`Migration failed: ${await res.text()}`);
}

export async function execRawSql(sql: string, params: unknown[] = []): Promise<unknown[]> {
  if (config.databaseUrl.startsWith('postgres://') || config.databaseUrl.startsWith('postgresql://')) {
    if (!cachedPool) cachedPool = new Pool({ connectionString: config.databaseUrl, max: 20 });
    const res = await cachedPool.query(sql, params);
    return res.rows;
  }
  const res = await fetch(`${config.databaseUrl}/query`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ sql, params, method: 'all' }),
  });
  if (!res.ok) throw new Error(await res.text());
  const data = (await res.json()) as { rows: unknown[] };
  return data.rows;
}

export async function runTx<T>(db: DbClient, fn: (tx: DbClient) => Promise<T>): Promise<T> {
  if (config.databaseUrl.startsWith('postgres://') || config.databaseUrl.startsWith('postgresql://')) {
    return db.transaction(async (tx) => fn(tx as unknown as DbClient));
  }
  return fn(db);
}

export async function startLocalPgServer(
  port = config.ports.pglite,
  dataDir = path.resolve(process.cwd(), '.local-data/pgdata')
): Promise<{ server: http.Server; pg: PGlite }> {
  if (dataDir !== 'memory') {
    fs.mkdirSync(dataDir, { recursive: true });
  }
  const pg = new PGlite(dataDir === 'memory' ? undefined : dataDir);
  await pg.waitReady;
  await pg.exec(INITIAL_MIGRATION_SQL);

  const server = http.createServer(async (req, res) => {
    if (req.url === '/health') {
      res.writeHead(200);
      res.end('ok');
      return;
    }
    const chunks: Buffer[] = [];
    for await (const c of req) chunks.push(Buffer.from(c));
    const body = JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}');

    try {
      if (req.url === '/exec') {
        await pg.exec(body.sql);
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: true }));
        return;
      }
      if (req.url === '/query') {
        const result = await pg.query(body.sql, body.params || [], {
          rowMode: body.method === 'execute' ? 'object' : 'array',
        });
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ rows: result.rows }));
        return;
      }
      res.writeHead(404);
      res.end();
    } catch (err: unknown) {
      res.writeHead(500, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: err instanceof Error ? err.message : String(err) }));
    }
  });

  return new Promise((resolve) => {
    server.listen(port, '127.0.0.1', () => resolve({ server, pg }));
  });
}
