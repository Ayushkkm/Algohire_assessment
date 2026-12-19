import { randomUUID } from 'node:crypto';
import PDFDocument from 'pdfkit';
import QRCode from 'qrcode';
import { eq, and, desc } from 'drizzle-orm';
import {
  createLogger,
  createBrokerClient,
  createObjectStore,
  signQrPayload,
  normalizeCandidateAllocatedEvent,
  STREAMS,
  type DomainEvent,
  type StreamMessage,
} from '@parikshahub/shared';
import { getDb, runTx, admitCards, allocations, traceEvents } from '@parikshahub/db';

const logger = createLogger('admit-worker');
const GROUP = 'admit-workers';

async function generateAdmitPdf(params: {
  admitCardId: string;
  candidateId: string;
  centreId: string;
  shiftId: number;
  seatNumber: string;
  photoVersion: number;
  version: number;
  qrToken: string;
}): Promise<Buffer> {
  const qrDataUrl = await QRCode.toDataURL(params.qrToken);
  const qrImgBuf = Buffer.from(qrDataUrl.split(',')[1], 'base64');

  return new Promise((resolve) => {
    const doc = new PDFDocument({ size: 'A4', margin: 50 });
    const chunks: Buffer[] = [];
    doc.on('data', (c) => chunks.push(Buffer.from(c)));
    doc.on('end', () => resolve(Buffer.concat(chunks)));

    doc.fontSize(18).text('SAPTAGIRI STATE RECRUITMENT BOARD', { align: 'center' });
    doc.fontSize(13).text('ParikshaHub - Official Admit Card', { align: 'center' });
    doc.moveDown();
    doc.fontSize(11).text(`Admit Card ID: ${params.admitCardId}`);
    doc.text(`Candidate ID: ${params.candidateId}`);
    doc.text(`Centre ID: ${params.centreId}`);
    doc.text(`Shift: ${params.shiftId}`);
    doc.text(`Seat Number: ${params.seatNumber}`);
    doc.text(`Photo Version: v${params.photoVersion}`);
    doc.text(`Card Version: v${params.version}`);
    doc.moveDown();
    doc.image(qrImgBuf, { width: 120, height: 120 });
    doc.end();
  });
}

export async function processAdmitMessage(
  msg: StreamMessage,
  broker: ReturnType<typeof createBrokerClient>,
  objectStore: ReturnType<typeof createObjectStore>,
  consumerName: string
) {
  const db = getDb();
  const event = msg.data as unknown as DomainEvent<Record<string, unknown>>;
  const data = normalizeCandidateAllocatedEvent(event);
  const cid = event.correlationId || randomUUID();

  // Fetch current allocation if photo update didn't include centre/shift
  let centreId = data.centreId;
  let shiftId = data.shiftId;
  let seatNumber = data.seatNumber;
  let allocationId = `alloc-${data.candidateId}`;

  if (!centreId || centreId === 'undefined' || Number.isNaN(shiftId)) {
    const [alloc] = await db.select().from(allocations).where(eq(allocations.candidateId, data.candidateId));
    if (!alloc) {
      await broker.ack(msg.stream, GROUP, msg.id);
      return;
    }
    centreId = alloc.centreId;
    shiftId = alloc.shiftId;
    seatNumber = alloc.seatNumber;
    allocationId = alloc.id;
  }

  // Idempotency check: if a READY card already exists for this exact (candidateId, centreId, shiftId, seatNumber, photoVersion), skip!
  const existingCards = await db
    .select()
    .from(admitCards)
    .where(eq(admitCards.candidateId, data.candidateId))
    .orderBy(desc(admitCards.version));

  const latest = existingCards[0];
  if (
    latest &&
    latest.status === 'READY' &&
    latest.centreId === centreId &&
    latest.shiftId === shiftId &&
    latest.seatNumber === seatNumber &&
    latest.photoVersion === data.photoVersion
  ) {
    await broker.ack(msg.stream, GROUP, msg.id);
    return;
  }

  const nextVersion = latest ? latest.version + 1 : 1;
  const admitCardId = `card-${data.candidateId}-v${nextVersion}`;
  const qrToken = signQrPayload({
    admitCardId,
    candidateId: data.candidateId,
    centreId,
    shiftId,
    version: nextVersion,
  });

  const pdfBuf = await generateAdmitPdf({
    admitCardId,
    candidateId: data.candidateId,
    centreId,
    shiftId,
    seatNumber,
    photoVersion: data.photoVersion,
    version: nextVersion,
    qrToken,
  });
  const pdfKey = `admit-cards/${admitCardId}.pdf`;
  await objectStore.putObject(pdfKey, pdfBuf, 'application/pdf');

  await runTx(db, async (tx) => {
    await tx
      .update(admitCards)
      .set({ status: 'INVALIDATED', invalidatedReason: data.reason || 'SUPERSEDED' })
      .where(and(eq(admitCards.candidateId, data.candidateId), eq(admitCards.status, 'READY')));

    await tx
      .insert(admitCards)
      .values({
        id: admitCardId,
        candidateId: data.candidateId,
        allocationId,
        centreId,
        shiftId,
        seatNumber,
        photoVersion: data.photoVersion,
        version: nextVersion,
        qrToken,
        pdfKey,
        status: 'READY',
      })
      .onConflictDoNothing();

    await tx.insert(traceEvents).values({
      correlationId: cid,
      service: `admit-worker:${consumerName}`,
      eventType: 'ADMIT_CARD_GENERATED',
      message: `Generated ${admitCardId} (priority=${data.isPriority})`,
      metadataJson: { candidateId: data.candidateId, version: nextVersion, isPriority: data.isPriority },
    });
  });

  await broker.ack(msg.stream, GROUP, msg.id);
}

export async function startAdmitWorker(consumerName = `admit-${process.pid}`) {
  const broker = createBrokerClient();
  const objectStore = createObjectStore();

  await broker.ensureGroup(STREAMS.ADMIT_HIGH, GROUP);
  await broker.ensureGroup(STREAMS.ADMIT_BULK, GROUP);

  logger.info(`Started admit-worker (${consumerName})`);

  let stopped = false;
  const run = async () => {
    let tick = 0;
    while (!stopped) {
      try {
        // 1. Always drain HIGH priority queue first (Scenario 5 & 3)
        let msgs = await broker.consume(STREAMS.ADMIT_HIGH, GROUP, consumerName, 5, 50);
        if (msgs.length === 0) {
          // 2. Periodically reclaim idle PEL messages from crashed workers (Scenario 4)
          if (tick % 5 === 0) {
            const claimedHigh = await broker.autoclaim(STREAMS.ADMIT_HIGH, GROUP, consumerName, 2000, 5);
            const claimedBulk = await broker.autoclaim(STREAMS.ADMIT_BULK, GROUP, consumerName, 2000, 5);
            msgs = [...claimedHigh, ...claimedBulk];
          }
          if (msgs.length === 0) {
            msgs = await broker.consume(STREAMS.ADMIT_BULK, GROUP, consumerName, 5, 150);
          }
        }

        for (const msg of msgs) {
          await processAdmitMessage(msg, broker, objectStore, consumerName);
        }
        tick++;
      } catch (err) {
        logger.error('admit-worker loop error', { error: String(err) });
        await new Promise((r) => setTimeout(r, 300));
      }
    }
  };

  void run();
  return async () => {
    stopped = true;
    await broker.close();
  };
}

if (import.meta.url === `file://${process.argv[1]}` || process.argv[1]?.endsWith('admit-worker/src/index.ts') || process.argv[1]?.endsWith('admit-worker/dist/index.js')) {
  void startAdmitWorker(process.env.WORKER_NAME || `admit-${process.pid}`);
}
