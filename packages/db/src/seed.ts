import { createHash } from 'node:crypto';
import { config } from '@parikshahub/shared';
import { getDb, runMigrations } from './client.js';
import { users, candidates, applications, centres, departments, answerKeys, publicationConfig } from './schema.js';

function hashPassword(pw: string): string {
  return createHash('sha256').update(pw).digest('hex');
}

export async function seedDatabase(candidateCount = 60): Promise<void> {
  await runMigrations();
  const db = getDb();

  const staffUsers = [
    { id: 'user-admin', email: 'admin@ssrb.gov.in', passwordHash: hashPassword('admin123'), role: 'admin', departmentId: null },
    { id: 'user-helpdesk', email: 'helpdesk@ssrb.gov.in', passwordHash: hashPassword('help123'), role: 'helpdesk', departmentId: null },
    { id: 'user-reviewer', email: 'reviewer@ssrb.gov.in', passwordHash: hashPassword('review123'), role: 'reviewer', departmentId: null },
    { id: 'user-hub', email: 'hub1@ssrb.gov.in', passwordHash: hashPassword('hub123'), role: 'hub', departmentId: null },
    { id: 'user-dept-1', email: 'dept1@ssrb.gov.in', passwordHash: hashPassword('dept123'), role: 'department', departmentId: 'dept-1' },
  ];

  for (const u of staffUsers) {
    await db.insert(users).values(u).onConflictDoNothing();
  }

  const districts = ['Saptagiri-North', 'Saptagiri-South', 'Saptagiri-East', 'Saptagiri-West', 'Coastal-1', 'Hill-2'];
  for (let i = 0; i < districts.length; i++) {
    for (let j = 1; j <= 2; j++) {
      const cid = `centre-${i + 1}-${j}`;
      await db
        .insert(centres)
        .values({
          id: cid,
          name: `${districts[i]} Govt College #${j}`,
          district: districts[i],
          totalSeats: 30,
          groundFloorSeats: 8,
          isCancelled: false,
        })
        .onConflictDoNothing();
    }
  }

  const deptList = [
    { id: 'dept-1', name: 'Revenue & Land Administration', postsQuota: 10 },
    { id: 'dept-2', name: 'State Treasury & Finance', postsQuota: 8 },
    { id: 'dept-3', name: 'Public Works & Infrastructure', postsQuota: 8 },
    { id: 'dept-4', name: 'School Education Directorate', postsQuota: 8 },
    { id: 'dept-5', name: 'Health & Family Welfare', postsQuota: 6 },
  ];

  for (const d of deptList) {
    await db
      .insert(departments)
      .values({
        id: d.id,
        name: d.name,
        postsQuota: d.postsQuota,
        webhookUrl: `${config.urls.simulators}/sim/department/${d.id}/webhook`,
        webhookSecret: `secret-${d.id}`,
      })
      .onConflictDoNothing();
  }

  const baseTime = new Date('2026-11-01T10:00:00Z').getTime();
  for (let i = 1; i <= candidateCount; i++) {
    const userId = `user-cand-${i}`;
    const candId = `cand-${i}`;
    const email = `candidate${i}@example.com`;
    await db
      .insert(users)
      .values({
        id: userId,
        email,
        passwordHash: hashPassword('pass123'),
        role: 'candidate',
        departmentId: null,
      })
      .onConflictDoNothing();

    const isPwd = i % 10 === 0;
    const needsScribe = i % 20 === 0;
    const year = 1995 + (i % 8);
    const month = String((i % 12) + 1).padStart(2, '0');
    const day = String((i % 28) + 1).padStart(2, '0');

    await db
      .insert(candidates)
      .values({
        id: candId,
        userId,
        fullName: `Candidate ${i}`,
        dob: `${year}-${month}-${day}`,
        phone: `+9198000${String(i).padStart(5, '0')}`,
        isPwd,
        needsScribe,
        photoKey: `photos/${candId}-v1.png`,
        photoVersion: 1,
      })
      .onConflictDoNothing();

    const d1 = districts[i % districts.length];
    const d2 = districts[(i + 1) % districts.length];
    const d3 = districts[(i + 2) % districts.length];

    await db
      .insert(applications)
      .values({
        id: `app-${i}`,
        candidateId: candId,
        prefDistrict1: d1,
        prefDistrict2: d2,
        prefDistrict3: d3,
        feeWaiver: i % 15 === 0,
        feeStatus: i % 15 === 0 ? 'WAIVED' : 'PAID',
        appliedAt: new Date(baseTime + i * 60_000),
      })
      .onConflictDoNothing();
  }

  // Provisional answer keys for Shifts 1, 2, 3 (20 questions each)
  const opts = ['A', 'B', 'C', 'D'];
  for (const shiftId of [1, 2, 3]) {
    const keyMap: Record<string, string[]> = {};
    for (let q = 1; q <= 20; q++) {
      keyMap[String(q)] = [opts[(q + shiftId) % 4]];
    }
    await db
      .insert(answerKeys)
      .values({
        id: `key-s${shiftId}-v1`,
        shiftId,
        version: 1,
        isFinal: false,
        keyJson: keyMap,
        droppedQuestionsJson: [],
      })
      .onConflictDoNothing();
  }

  await db
    .insert(publicationConfig)
    .values({
      id: 'default',
      publishAt: new Date('2026-12-20T10:00:00Z'),
      isPublished: false,
      currentRevision: 0,
    })
    .onConflictDoNothing();
}

if (import.meta.url === `file://${process.argv[1]}` || process.argv[1]?.endsWith('seed.ts')) {
  seedDatabase()
    .then(() => {
      console.log('Seed completed successfully');
      process.exit(0);
    })
    .catch((err) => {
      console.error('Seed failed:', err);
      process.exit(1);
    });
}
