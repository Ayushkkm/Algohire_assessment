import fs from 'node:fs/promises';
import path from 'node:path';
import http from 'node:http';
import { S3Client, PutObjectCommand, GetObjectCommand, CreateBucketCommand, HeadBucketCommand } from '@aws-sdk/client-s3';
import { config } from './config.js';

export interface ObjectStore {
  putObject(key: string, body: Buffer | string, contentType?: string): Promise<string>;
  getObject(key: string): Promise<Buffer | null>;
}

export class S3ObjectStore implements ObjectStore {
  private client: S3Client;
  private bucketReady = false;

  constructor() {
    this.client = new S3Client({
      region: config.s3Region,
      endpoint: config.s3Endpoint,
      forcePathStyle: true,
      credentials: {
        accessKeyId: config.s3AccessKey,
        secretAccessKey: config.s3SecretKey,
      },
    });
  }

  private async ensureBucket() {
    if (this.bucketReady) return;
    try {
      await this.client.send(new HeadBucketCommand({ Bucket: config.s3Bucket }));
    } catch {
      try {
        await this.client.send(new CreateBucketCommand({ Bucket: config.s3Bucket }));
      } catch {
        // ignore if already created concurrently
      }
    }
    this.bucketReady = true;
  }

  async putObject(key: string, body: Buffer | string, contentType = 'application/octet-stream'): Promise<string> {
    await this.ensureBucket();
    const buf = typeof body === 'string' ? Buffer.from(body) : body;
    await this.client.send(
      new PutObjectCommand({
        Bucket: config.s3Bucket,
        Key: key,
        Body: buf,
        ContentType: contentType,
      })
    );
    return key;
  }

  async getObject(key: string): Promise<Buffer | null> {
    await this.ensureBucket();
    try {
      const res = await this.client.send(
        new GetObjectCommand({
          Bucket: config.s3Bucket,
          Key: key,
        })
      );
      if (!res.Body) return null;
      const bytes = await res.Body.transformToByteArray();
      return Buffer.from(bytes);
    } catch {
      return null;
    }
  }
}

export class LocalHttpObjectStore implements ObjectStore {
  constructor(private baseUrl = config.s3Endpoint) {}

  async putObject(key: string, body: Buffer | string, contentType = 'application/octet-stream'): Promise<string> {
    const buf = typeof body === 'string' ? Buffer.from(body) : body;
    const res = await fetch(`${this.baseUrl}/objects/${encodeURIComponent(key)}`, {
      method: 'PUT',
      headers: { 'content-type': contentType },
      body: new Uint8Array(buf),
    });
    if (!res.ok) throw new Error(`LocalS3 PUT failed: ${res.status}`);
    return key;
  }

  async getObject(key: string): Promise<Buffer | null> {
    const res = await fetch(`${this.baseUrl}/objects/${encodeURIComponent(key)}`);
    if (res.status === 404) return null;
    if (!res.ok) throw new Error(`LocalS3 GET failed: ${res.status}`);
    const arr = await res.arrayBuffer();
    return Buffer.from(arr);
  }
}

export function startLocalS3Server(
  port = config.ports.s3,
  storageDir = path.resolve(process.cwd(), '.local-data/s3')
): Promise<http.Server> {
  const server = http.createServer(async (req, res) => {
    const url = req.url || '/';
    if (url === '/health') {
      res.writeHead(200);
      res.end('ok');
      return;
    }
    if (!url.startsWith('/objects/')) {
      res.writeHead(404);
      res.end();
      return;
    }
    const key = decodeURIComponent(url.slice('/objects/'.length)).replace(/\.\./g, '_');
    const filePath = path.join(storageDir, key);

    if (req.method === 'PUT') {
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(Buffer.from(chunk));
      await fs.mkdir(path.dirname(filePath), { recursive: true });
      await fs.writeFile(filePath, Buffer.concat(chunks));
      res.writeHead(200);
      res.end('OK');
      return;
    }

    if (req.method === 'GET') {
      try {
        const data = await fs.readFile(filePath);
        res.writeHead(200);
        res.end(data);
      } catch {
        res.writeHead(404);
        res.end();
      }
      return;
    }

    res.writeHead(405);
    res.end();
  });

  return new Promise((resolve) => {
    server.listen(port, '127.0.0.1', () => resolve(server));
  });
}

export function createObjectStore(): ObjectStore {
  if (config.s3Endpoint.includes('4092') || process.env.LOCAL_S3 === '1') {
    return new LocalHttpObjectStore(config.s3Endpoint);
  }
  return new S3ObjectStore();
}
