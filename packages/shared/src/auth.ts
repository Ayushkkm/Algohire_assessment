import jwt from 'jsonwebtoken';
import type { Request, Response, NextFunction } from 'express';
import { config } from './config.js';

export type UserRole = 'candidate' | 'admin' | 'department' | 'helpdesk' | 'hub' | 'reviewer';

export interface AuthUser {
  id: string;
  email: string;
  role: UserRole;
  departmentId?: string;
}

export function signToken(user: AuthUser): string {
  return jwt.sign(user, config.jwtSecret, { expiresIn: '24h' });
}

export function verifyToken(token: string): AuthUser {
  return jwt.verify(token, config.jwtSecret) as AuthUser;
}

export function requireAuth(roles?: UserRole[]) {
  return (req: Request, res: Response, next: NextFunction) => {
    const authHeader = req.headers.authorization;
    if (!authHeader || !authHeader.startsWith('Bearer ')) {
      res.status(401).json({ error: 'Unauthorized: missing Bearer token' });
      return;
    }
    try {
      const token = authHeader.slice(7);
      const user = verifyToken(token);
      if (roles && roles.length > 0 && !roles.includes(user.role)) {
        res.status(403).json({ error: `Forbidden: requires role ${roles.join(' or ')}` });
        return;
      }
      (req as Request & { user: AuthUser }).user = user;
      next();
    } catch {
      res.status(401).json({ error: 'Unauthorized: invalid token' });
    }
  };
}

export function getAuthUser(req: Request): AuthUser | undefined {
  return (req as Request & { user?: AuthUser }).user;
}
