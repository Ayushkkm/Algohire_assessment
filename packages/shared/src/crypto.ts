import { createHmac, timingSafeEqual } from 'node:crypto';
import { config } from './config.js';

export function signHmac(payload: string, secret = config.hmacSecret): string {
  return createHmac('sha256', secret).update(payload).digest('hex');
}

export function verifyHmac(payload: string, signature: string, secret = config.hmacSecret): boolean {
  const expected = signHmac(payload, secret);
  try {
    return timingSafeEqual(Buffer.from(expected, 'hex'), Buffer.from(signature, 'hex'));
  } catch {
    return false;
  }
}

export interface QrPayload {
  admitCardId: string;
  candidateId: string;
  centreId: string;
  shiftId: number;
  version: number;
}

export function signQrPayload(data: QrPayload): string {
  const encoded = Buffer.from(JSON.stringify(data)).toString('base64url');
  const sig = signHmac(encoded);
  return `${encoded}.${sig}`;
}

export function verifyQrToken(token: string): QrPayload | null {
  const parts = token.split('.');
  if (parts.length !== 2) return null;
  const [encoded, sig] = parts;
  if (!verifyHmac(encoded, sig)) return null;
  try {
    return JSON.parse(Buffer.from(encoded, 'base64url').toString('utf8')) as QrPayload;
  } catch {
    return null;
  }
}
