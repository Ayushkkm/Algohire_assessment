import { startLocalBrokerServer, startLocalS3Server, createLogger, config } from '../packages/shared/dist/index.js';
import { startLocalPgServer } from '../packages/db/dist/index.js';
import { seedDatabase } from '../packages/db/dist/seed.js';
import { createIdentityApp, startOutboxRelay } from '../services/identity-service/dist/index.js';
import { createAllocationApp } from '../services/allocation-service/dist/index.js';
import { createScoringApp } from '../services/scoring-service/dist/index.js';
import { createResultsApp } from '../services/results-service/dist/index.js';
import { createNotificationApp } from '../services/notification-service/dist/index.js';
import { createSimulatorsApp } from '../services/simulators/dist/index.js';
import { createGatewayApp } from '../services/gateway/dist/index.js';
import { startAdmitWorker } from '../workers/admit-worker/dist/index.js';
import { startScoringWorker } from '../workers/scoring-worker/dist/index.js';
import { startNotificationWorker } from '../workers/notification-worker/dist/index.js';

const logger = createLogger('run-prod');

async function main() {
  logger.info('Starting ParikshaHub (compiled production mode)...');
  if (!config.databaseUrl.startsWith('postgres://') && !config.databaseUrl.startsWith('postgresql://')) {
    await startLocalPgServer(config.ports.pglite, 'memory');
  }
  await startLocalBrokerServer(config.ports.broker);
  await startLocalS3Server(config.ports.s3);

  logger.info('Seeding demo data...');
  await seedDatabase(30);

  createIdentityApp().listen(config.ports.identity, () => logger.info(`identity-service on ${config.ports.identity}`));
  startOutboxRelay();
  createAllocationApp().listen(config.ports.allocation, () => logger.info(`allocation-service on ${config.ports.allocation}`));
  createScoringApp().listen(config.ports.scoring, () => logger.info(`scoring-service on ${config.ports.scoring}`));
  createResultsApp().listen(config.ports.results, () => logger.info(`results-service on ${config.ports.results}`));
  createNotificationApp().listen(config.ports.notification, () => logger.info(`notification-service on ${config.ports.notification}`));
  createSimulatorsApp().listen(config.ports.simulators, () => logger.info(`simulators on ${config.ports.simulators}`));
  createGatewayApp().listen(config.ports.gateway, () => logger.info(`gateway on ${config.ports.gateway}`));

  await startAdmitWorker('admit-prod-1');
  await startScoringWorker('scoring-prod-1');
  await startNotificationWorker('notify-prod-1');

  logger.info(`ParikshaHub is UP on port ${config.ports.gateway}`);
}

main().catch((err) => {
  console.error('Fatal startup error:', err);
  process.exit(1);
});
