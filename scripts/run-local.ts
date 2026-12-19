import { startLocalBrokerServer, createLogger, config } from '@parikshahub/shared';
import { startLocalPgServer } from '@parikshahub/db';
import { startLocalS3Server } from '@parikshahub/shared';
import { seedDatabase } from '../packages/db/src/seed.js';
import { createIdentityApp, startOutboxRelay } from '../services/identity-service/src/index.js';
import { createAllocationApp } from '../services/allocation-service/src/index.js';
import { createScoringApp } from '../services/scoring-service/src/index.js';
import { createResultsApp } from '../services/results-service/src/index.js';
import { createNotificationApp } from '../services/notification-service/src/index.js';
import { createSimulatorsApp } from '../services/simulators/src/index.js';
import { createGatewayApp } from '../services/gateway/src/index.js';
import { startAdmitWorker } from '../workers/admit-worker/src/index.js';
import { startScoringWorker } from '../workers/scoring-worker/src/index.js';
import { startNotificationWorker } from '../workers/notification-worker/src/index.js';

const logger = createLogger('run-local');

async function main() {
  logger.info('Starting local infrastructure (PGlite, LocalTcpBroker, LocalS3)...');
  await startLocalPgServer(config.ports.pglite);
  await startLocalBrokerServer(config.ports.broker);
  await startLocalS3Server(config.ports.s3);

  logger.info('Seeding demo data...');
  await seedDatabase(60);

  createIdentityApp().listen(config.ports.identity, () => logger.info(`identity-service on ${config.ports.identity}`));
  startOutboxRelay();
  createAllocationApp().listen(config.ports.allocation, () => logger.info(`allocation-service on ${config.ports.allocation}`));
  createScoringApp().listen(config.ports.scoring, () => logger.info(`scoring-service on ${config.ports.scoring}`));
  createResultsApp().listen(config.ports.results, () => logger.info(`results-service on ${config.ports.results}`));
  createNotificationApp().listen(config.ports.notification, () => logger.info(`notification-service on ${config.ports.notification}`));
  createSimulatorsApp().listen(config.ports.simulators, () => logger.info(`simulators on ${config.ports.simulators}`));
  createGatewayApp().listen(config.ports.gateway, () => logger.info(`gateway on ${config.ports.gateway}`));

  await startAdmitWorker('admit-local-1');
  await startAdmitWorker('admit-local-2');
  await startScoringWorker('scoring-local-1');
  await startScoringWorker('scoring-local-2');
  await startNotificationWorker('notify-local-1');

  logger.info('ParikshaHub full local platform is UP! Gateway: http://localhost:4000');
}

main().catch((err) => {
  console.error('Fatal startup error:', err);
  process.exit(1);
});
