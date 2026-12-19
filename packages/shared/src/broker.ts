import net from 'node:net';
import { Redis } from 'ioredis';
import { config } from './config.js';
import type { DomainEvent } from './events.js';

export interface StreamMessage {
  id: string;
  stream: string;
  data: Record<string, unknown>;
}

export interface BrokerClient {
  publish(stream: string, data: DomainEvent | Record<string, unknown>): Promise<string>;
  ensureGroup(stream: string, group: string): Promise<void>;
  consume(stream: string, group: string, consumer: string, count?: number, blockMs?: number): Promise<StreamMessage[]>;
  autoclaim(stream: string, group: string, consumer: string, minIdleMs?: number, count?: number): Promise<StreamMessage[]>;
  ack(stream: string, group: string, id: string): Promise<void>;
  get(key: string): Promise<string | null>;
  set(key: string, value: string, ttlSec?: number): Promise<void>;
  del(key: string): Promise<void>;
  incr(key: string): Promise<number>;
  streamLength(stream: string): Promise<number>;
  close(): Promise<void>;
}

export class RedisBroker implements BrokerClient {
  private redis: Redis;

  constructor(redisUrl: string) {
    this.redis = new Redis(redisUrl, { maxRetriesPerRequest: null });
  }

  async publish(stream: string, data: DomainEvent | Record<string, unknown>): Promise<string> {
    const id = await this.redis.xadd(stream, '*', 'payload', JSON.stringify(data));
    return id ?? '';
  }

  async ensureGroup(stream: string, group: string): Promise<void> {
    try {
      await this.redis.xgroup('CREATE', stream, group, '0', 'MKSTREAM');
    } catch (err: unknown) {
      if (err instanceof Error && err.message.includes('BUSYGROUP')) {
        return;
      }
      throw err;
    }
  }

  async consume(stream: string, group: string, consumer: string, count = 10, blockMs = 500): Promise<StreamMessage[]> {
    const res = (await this.redis.xreadgroup(
      'GROUP',
      group,
      consumer,
      'COUNT',
      count,
      'BLOCK',
      blockMs,
      'STREAMS',
      stream,
      '>'
    )) as [string, [string, string[]][]][] | null;

    if (!res) return [];
    const messages: StreamMessage[] = [];
    for (const [, entries] of res) {
      for (const [id, fields] of entries) {
        const idx = fields.indexOf('payload');
        const raw = idx >= 0 ? fields[idx + 1] : '{}';
        messages.push({ id, stream, data: JSON.parse(raw) });
      }
    }
    return messages;
  }

  async autoclaim(stream: string, group: string, consumer: string, minIdleMs = 5000, count = 10): Promise<StreamMessage[]> {
    try {
      const res = (await this.redis.xautoclaim(stream, group, consumer, minIdleMs, '0-0', 'COUNT', count)) as [
        string,
        [string, string[]][],
        string[]?
      ];
      const entries = res?.[1] || [];
      return entries.map(([id, fields]) => {
        const idx = fields.indexOf('payload');
        const raw = idx >= 0 ? fields[idx + 1] : '{}';
        return { id, stream, data: JSON.parse(raw) };
      });
    } catch {
      return [];
    }
  }

  async ack(stream: string, group: string, id: string): Promise<void> {
    await this.redis.xack(stream, group, id);
  }

  async get(key: string): Promise<string | null> {
    return this.redis.get(key);
  }

  async set(key: string, value: string, ttlSec?: number): Promise<void> {
    if (ttlSec) {
      await this.redis.set(key, value, 'EX', ttlSec);
    } else {
      await this.redis.set(key, value);
    }
  }

  async del(key: string): Promise<void> {
    await this.redis.del(key);
  }

  async incr(key: string): Promise<number> {
    return this.redis.incr(key);
  }

  async streamLength(stream: string): Promise<number> {
    return this.redis.xlen(stream);
  }

  async close(): Promise<void> {
    await this.redis.quit();
  }
}

// ---------- Local TCP Broker (zero-Docker multi-process Redis Streams equivalent) ----------

interface LocalStreamEntry {
  id: string;
  data: Record<string, unknown>;
}

interface LocalGroupState {
  lastDeliveredIdx: number;
  pel: Map<string, { consumer: string; deliveredAt: number; entry: LocalStreamEntry }>;
}

export function startLocalBrokerServer(port = config.ports.broker): Promise<net.Server> {
  const streams = new Map<string, LocalStreamEntry[]>();
  const groups = new Map<string, Map<string, LocalGroupState>>();
  const kv = new Map<string, { value: string; expiresAt?: number }>();
  let seq = 0;

  const getStream = (name: string) => {
    let s = streams.get(name);
    if (!s) {
      s = [];
      streams.set(name, s);
    }
    return s;
  };

  const getGroup = (stream: string, group: string) => {
    let sg = groups.get(stream);
    if (!sg) {
      sg = new Map();
      groups.set(stream, sg);
    }
    let g = sg.get(group);
    if (!g) {
      g = { lastDeliveredIdx: -1, pel: new Map() };
      sg.set(group, g);
    }
    return g;
  };

  const handleOp = (req: { op: string; args: Record<string, unknown> }) => {
    const { op, args } = req;
    switch (op) {
      case 'publish': {
        const stream = String(args.stream);
        const s = getStream(stream);
        const id = `${Date.now()}-${++seq}`;
        s.push({ id, data: args.data as Record<string, unknown> });
        return { ok: true, result: id };
      }
      case 'ensureGroup': {
        getGroup(String(args.stream), String(args.group));
        return { ok: true, result: 'OK' };
      }
      case 'consume': {
        const stream = String(args.stream);
        const group = String(args.group);
        const consumer = String(args.consumer);
        const count = Number(args.count || 10);
        const s = getStream(stream);
        const g = getGroup(stream, group);
        const out: StreamMessage[] = [];
        const now = Date.now();
        while (out.length < count && g.lastDeliveredIdx + 1 < s.length) {
          g.lastDeliveredIdx++;
          const entry = s[g.lastDeliveredIdx];
          g.pel.set(entry.id, { consumer, deliveredAt: now, entry });
          out.push({ id: entry.id, stream, data: entry.data });
        }
        return { ok: true, result: out };
      }
      case 'autoclaim': {
        const stream = String(args.stream);
        const group = String(args.group);
        const consumer = String(args.consumer);
        const minIdleMs = Number(args.minIdleMs || 5000);
        const count = Number(args.count || 10);
        const g = getGroup(stream, group);
        const now = Date.now();
        const out: StreamMessage[] = [];
        for (const [id, item] of g.pel.entries()) {
          if (out.length >= count) break;
          if (now - item.deliveredAt >= minIdleMs) {
            item.consumer = consumer;
            item.deliveredAt = now;
            out.push({ id, stream, data: item.entry.data });
          }
        }
        return { ok: true, result: out };
      }
      case 'ack': {
        const g = getGroup(String(args.stream), String(args.group));
        g.pel.delete(String(args.id));
        return { ok: true, result: 1 };
      }
      case 'get': {
        const item = kv.get(String(args.key));
        if (!item) return { ok: true, result: null };
        if (item.expiresAt && Date.now() > item.expiresAt) {
          kv.delete(String(args.key));
          return { ok: true, result: null };
        }
        return { ok: true, result: item.value };
      }
      case 'set': {
        const ttlSec = args.ttlSec ? Number(args.ttlSec) : undefined;
        kv.set(String(args.key), {
          value: String(args.value),
          expiresAt: ttlSec ? Date.now() + ttlSec * 1000 : undefined,
        });
        return { ok: true, result: 'OK' };
      }
      case 'del': {
        kv.delete(String(args.key));
        return { ok: true, result: 1 };
      }
      case 'incr': {
        const key = String(args.key);
        const cur = kv.get(key);
        const next = (cur ? Number(cur.value) : 0) + 1;
        kv.set(key, { value: String(next), expiresAt: cur?.expiresAt });
        return { ok: true, result: next };
      }
      case 'streamLength': {
        return { ok: true, result: getStream(String(args.stream)).length };
      }
      default:
        return { ok: false, error: `Unknown op: ${op}` };
    }
  };

  const server = net.createServer((socket) => {
    socket.on('error', () => {});
    let buffer = '';
    socket.on('data', (chunk) => {
      buffer += chunk.toString('utf8');
      let idx: number;
      while ((idx = buffer.indexOf('\n')) >= 0) {
        const line = buffer.slice(0, idx).trim();
        buffer = buffer.slice(idx + 1);
        if (!line) continue;
        try {
          const msg = JSON.parse(line);
          const res = handleOp(msg);
          socket.write(JSON.stringify({ reqId: msg.reqId, ...res }) + '\n');
        } catch (e) {
          socket.write(JSON.stringify({ ok: false, error: String(e) }) + '\n');
        }
      }
    });
  });

  return new Promise((resolve) => {
    server.listen(port, '127.0.0.1', () => resolve(server));
  });
}

export class LocalTcpBrokerClient implements BrokerClient {
  private socket: net.Socket | null = null;
  private pending = new Map<number, { resolve: (v: unknown) => void; reject: (e: Error) => void }>();
  private reqSeq = 0;
  private buffer = '';

  constructor(private host = config.localBrokerHost, private port = config.localBrokerPort) {}

  private async connect(): Promise<net.Socket> {
    if (this.socket && !this.socket.destroyed) return this.socket;
    return new Promise((resolve, reject) => {
      const sock = net.createConnection({ host: this.host, port: this.port }, () => {
        this.socket = sock;
        resolve(sock);
      });
      sock.on('data', (chunk) => {
        this.buffer += chunk.toString('utf8');
        let idx: number;
        while ((idx = this.buffer.indexOf('\n')) >= 0) {
          const line = this.buffer.slice(0, idx).trim();
          this.buffer = this.buffer.slice(idx + 1);
          if (!line) continue;
          const msg = JSON.parse(line);
          const handler = this.pending.get(msg.reqId);
          if (handler) {
            this.pending.delete(msg.reqId);
            if (msg.ok) handler.resolve(msg.result);
            else handler.reject(new Error(msg.error || 'Broker error'));
          }
        }
      });
      sock.on('error', (err) => {
        if (!this.socket) reject(err);
      });
      sock.on('close', () => {
        this.socket = null;
      });
    });
  }

  private async rpc<T>(op: string, args: Record<string, unknown>): Promise<T> {
    const sock = await this.connect();
    const reqId = ++this.reqSeq;
    return new Promise((resolve, reject) => {
      this.pending.set(reqId, {
        resolve: resolve as (v: unknown) => void,
        reject,
      });
      sock.write(JSON.stringify({ reqId, op, args }) + '\n');
    });
  }

  publish(stream: string, data: DomainEvent | Record<string, unknown>) {
    return this.rpc<string>('publish', { stream, data });
  }
  ensureGroup(stream: string, group: string) {
    return this.rpc<void>('ensureGroup', { stream, group });
  }
  async consume(stream: string, group: string, consumer: string, count = 10, blockMs = 200) {
    const res = await this.rpc<StreamMessage[]>('consume', { stream, group, consumer, count });
    if (res.length === 0 && blockMs > 0) {
      await new Promise((r) => setTimeout(r, Math.min(blockMs, 200)));
    }
    return res;
  }
  autoclaim(stream: string, group: string, consumer: string, minIdleMs = 5000, count = 10) {
    return this.rpc<StreamMessage[]>('autoclaim', { stream, group, consumer, minIdleMs, count });
  }
  ack(stream: string, group: string, id: string) {
    return this.rpc<void>('ack', { stream, group, id });
  }
  get(key: string) {
    return this.rpc<string | null>('get', { key });
  }
  set(key: string, value: string, ttlSec?: number) {
    return this.rpc<void>('set', { key, value, ttlSec });
  }
  del(key: string) {
    return this.rpc<void>('del', { key });
  }
  incr(key: string) {
    return this.rpc<number>('incr', { key });
  }
  streamLength(stream: string) {
    return this.rpc<number>('streamLength', { stream });
  }
  async close() {
    if (this.socket) {
      this.socket.destroy();
      this.socket = null;
    }
  }
}

export function createBrokerClient(): BrokerClient {
  if (config.redisUrl) {
    return new RedisBroker(config.redisUrl);
  }
  return new LocalTcpBrokerClient(config.localBrokerHost, config.localBrokerPort);
}
