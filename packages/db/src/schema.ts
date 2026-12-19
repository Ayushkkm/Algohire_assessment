import {
  pgSchema,
  text,
  integer,
  boolean,
  doublePrecision,
  timestamp,
  jsonb,
  serial,
  uniqueIndex,
} from 'drizzle-orm/pg-core';

// 1. Identity & Application Schema
export const identitySchema = pgSchema('identity');

export const users = identitySchema.table('users', {
  id: text('id').primaryKey(),
  email: text('email').notNull().unique(),
  passwordHash: text('password_hash').notNull(),
  role: text('role').notNull(), // candidate | admin | department | helpdesk | hub | reviewer
  departmentId: text('department_id'),
  createdAt: timestamp('created_at').defaultNow().notNull(),
});

export const candidates = identitySchema.table('candidates', {
  id: text('id').primaryKey(),
  userId: text('user_id').notNull().unique(),
  fullName: text('full_name').notNull(),
  dob: text('dob').notNull(), // YYYY-MM-DD
  phone: text('phone').notNull(),
  isPwd: boolean('is_pwd').default(false).notNull(),
  needsScribe: boolean('needs_scribe').default(false).notNull(),
  photoKey: text('photo_key').notNull(),
  photoVersion: integer('photo_version').default(1).notNull(),
  updatedAt: timestamp('updated_at').defaultNow().notNull(),
});

export const applications = identitySchema.table('applications', {
  id: text('id').primaryKey(),
  candidateId: text('candidate_id').notNull().unique(),
  prefDistrict1: text('pref_district_1').notNull(),
  prefDistrict2: text('pref_district_2').notNull(),
  prefDistrict3: text('pref_district_3').notNull(),
  feeWaiver: boolean('fee_waiver').default(false).notNull(),
  feeStatus: text('fee_status').default('PENDING').notNull(), // PENDING | PAID | WAIVED
  appliedAt: timestamp('applied_at').defaultNow().notNull(),
});

export const payments = identitySchema.table('payments', {
  id: text('id').primaryKey(),
  candidateId: text('candidate_id').notNull(),
  purpose: text('purpose').notNull(), // EXAM_FEE | OBJECTION_FEE
  referenceId: text('reference_id').notNull(),
  amountInr: integer('amount_inr').notNull(),
  idempotencyKey: text('idempotency_key').notNull().unique(),
  gatewayTxnId: text('gateway_txn_id'),
  status: text('status').default('PENDING').notNull(), // PENDING | PAID | REFUNDED | FAILED
  refundCount: integer('refund_count').default(0).notNull(),
  createdAt: timestamp('created_at').defaultNow().notNull(),
  updatedAt: timestamp('updated_at').defaultNow().notNull(),
});

export const outboxEvents = identitySchema.table('outbox_events', {
  id: text('id').primaryKey(),
  stream: text('stream').notNull(),
  eventType: text('event_type').notNull(),
  schemaVersion: text('schema_version').default('v2').notNull(),
  correlationId: text('correlation_id').notNull(),
  payload: jsonb('payload').notNull(),
  published: boolean('published').default(false).notNull(),
  createdAt: timestamp('created_at').defaultNow().notNull(),
});

// 2. Allocation & Admit Card Schema
export const allocationSchema = pgSchema('allocation');

export const centres = allocationSchema.table('centres', {
  id: text('id').primaryKey(),
  name: text('name').notNull(),
  district: text('district').notNull(),
  totalSeats: integer('total_seats').notNull(),
  groundFloorSeats: integer('ground_floor_seats').notNull(),
  isCancelled: boolean('is_cancelled').default(false).notNull(),
  createdAt: timestamp('created_at').defaultNow().notNull(),
});

export const allocations = allocationSchema.table('allocations', {
  id: text('id').primaryKey(),
  candidateId: text('candidate_id').notNull().unique(),
  centreId: text('centre_id').notNull(),
  shiftId: integer('shift_id').notNull(), // 1, 2, 3
  seatNumber: text('seat_number').notNull(),
  isGroundFloor: boolean('is_ground_floor').default(false).notNull(),
  isScribe: boolean('is_scribe').default(false).notNull(),
  allocationRunId: text('allocation_run_id').notNull(),
  status: text('status').default('ACTIVE').notNull(), // ACTIVE | CANCELLED
  createdAt: timestamp('created_at').defaultNow().notNull(),
});

export const admitCards = allocationSchema.table('admit_cards', {
  id: text('id').primaryKey(),
  candidateId: text('candidate_id').notNull(),
  allocationId: text('allocation_id').notNull(),
  centreId: text('centre_id').notNull(),
  shiftId: integer('shift_id').notNull(),
  seatNumber: text('seat_number').notNull(),
  photoVersion: integer('photo_version').notNull(),
  version: integer('version').default(1).notNull(),
  qrToken: text('qr_token').notNull().unique(),
  pdfKey: text('pdf_key'),
  status: text('status').default('PENDING').notNull(), // PENDING | READY | INVALIDATED
  invalidatedReason: text('invalidated_reason'),
  createdAt: timestamp('created_at').defaultNow().notNull(),
});

// 3. Scanning & Scoring Schema
export const scoringSchema = pgSchema('scoring');

export const scanBatches = scoringSchema.table('scan_batches', {
  id: text('id').primaryKey(),
  hubId: text('hub_id').notNull(),
  batchHash: text('batch_hash').notNull().unique(),
  totalSheets: integer('total_sheets').notNull(),
  uploadedSheets: integer('uploaded_sheets').default(0).notNull(),
  status: text('status').default('IN_PROGRESS').notNull(), // IN_PROGRESS | COMPLETED
  createdAt: timestamp('created_at').defaultNow().notNull(),
});

export const answerSheets = scoringSchema.table('answer_sheets', {
  id: text('id').primaryKey(),
  batchId: text('batch_id').notNull(),
  candidateId: text('candidate_id').notNull(),
  shiftId: integer('shift_id').notNull(),
  sheetHash: text('sheet_hash').notNull().unique(),
  imageKey: text('image_key').notNull(),
  responsesJson: jsonb('responses_json'), // Record<string, string | null>
  status: text('status').default('UPLOADED').notNull(), // UPLOADED | SCORED | HUMAN_REVIEW | CORRUPT | ABSENT_FLAGGED
  rawMarks: doublePrecision('raw_marks'),
  wrongCount: integer('wrong_count'),
  blankCount: integer('blank_count'),
  answerKeyVersion: integer('answer_key_version'),
  createdAt: timestamp('created_at').defaultNow().notNull(),
  updatedAt: timestamp('updated_at').defaultNow().notNull(),
});

export const attendance = scoringSchema.table(
  'attendance',
  {
    id: text('id').primaryKey(),
    candidateId: text('candidate_id').notNull(),
    centreId: text('centre_id').notNull(),
    shiftId: integer('shift_id').notNull(),
    present: boolean('present').notNull(),
    recordedAt: timestamp('recorded_at').defaultNow().notNull(),
  },
  (t) => [uniqueIndex('attendance_cand_shift_idx').on(t.candidateId, t.shiftId)]
);

export const answerKeys = scoringSchema.table(
  'answer_keys',
  {
    id: text('id').primaryKey(),
    shiftId: integer('shift_id').notNull(),
    version: integer('version').notNull(),
    isFinal: boolean('is_final').default(false).notNull(),
    keyJson: jsonb('key_json').notNull(), // Record<string, string[]> (supports multiple correct answers!)
    droppedQuestionsJson: jsonb('dropped_questions_json').notNull(), // number[]
    createdAt: timestamp('created_at').defaultNow().notNull(),
  },
  (t) => [uniqueIndex('answer_keys_shift_ver_idx').on(t.shiftId, t.version)]
);

export const objections = scoringSchema.table('objections', {
  id: text('id').primaryKey(),
  candidateId: text('candidate_id').notNull(),
  shiftId: integer('shift_id').notNull(),
  questionNo: integer('question_no').notNull(),
  claimedAnswer: text('claimed_answer').notNull(),
  paymentId: text('payment_id').notNull(),
  status: text('status').default('PENDING').notNull(), // PENDING | UPHELD | REJECTED
  refunded: boolean('refunded').default(false).notNull(),
  createdAt: timestamp('created_at').defaultNow().notNull(),
});

export const normalisations = scoringSchema.table('normalisations', {
  id: text('id').primaryKey(),
  version: integer('version').notNull().unique(),
  shiftStatsJson: jsonb('shift_stats_json').notNull(),
  overallMean: doublePrecision('overall_mean').notNull(),
  overallStdDev: doublePrecision('overall_std_dev').notNull(),
  createdAt: timestamp('created_at').defaultNow().notNull(),
});

export const candidateScores = scoringSchema.table('candidate_scores', {
  id: text('id').primaryKey(),
  candidateId: text('candidate_id').notNull().unique(),
  shiftId: integer('shift_id').notNull(),
  rawMarks: doublePrecision('raw_marks').notNull(),
  normalisedMarks: doublePrecision('normalised_marks').notNull(),
  wrongCount: integer('wrong_count').notNull(),
  dob: text('dob').notNull(),
  sheetImageKey: text('sheet_image_key').notNull(),
  answerKeyVersion: integer('answer_key_version').notNull(),
  normalisationVersion: integer('normalisation_version').notNull(),
  updatedAt: timestamp('updated_at').defaultNow().notNull(),
});

// 4. Results & Merit Schema
export const resultsSchema = pgSchema('results');

export const publicationConfig = resultsSchema.table('publication_config', {
  id: text('id').primaryKey(),
  publishAt: timestamp('publish_at').notNull(),
  isPublished: boolean('is_published').default(false).notNull(),
  currentRevision: integer('current_revision').default(0).notNull(),
  updatedAt: timestamp('updated_at').defaultNow().notNull(),
});

export const resultRevisions = resultsSchema.table('result_revisions', {
  id: text('id').primaryKey(),
  revisionNumber: integer('revision_number').notNull().unique(),
  reason: text('reason').notNull(),
  publishedAt: timestamp('published_at').defaultNow().notNull(),
  meritHash: text('merit_hash').notNull(),
});

export const meritList = resultsSchema.table(
  'merit_list',
  {
    id: text('id').primaryKey(),
    revisionNumber: integer('revision_number').notNull(),
    candidateId: text('candidate_id').notNull(),
    rank: integer('rank').notNull(),
    normalisedMarks: doublePrecision('normalised_marks').notNull(),
    rawMarks: doublePrecision('raw_marks').notNull(),
    wrongCount: integer('wrong_count').notNull(),
    dob: text('dob').notNull(),
    departmentId: text('department_id'),
    postName: text('post_name'),
    status: text('status').default('ACTIVE').notNull(), // ACTIVE | WITHDRAWN
    sheetImageKey: text('sheet_image_key').notNull(),
    answerKeyVersion: integer('answer_key_version').notNull(),
    normalisationVersion: integer('normalisation_version').notNull(),
  },
  (t) => [uniqueIndex('merit_rev_cand_idx').on(t.revisionNumber, t.candidateId)]
);

export const departments = resultsSchema.table('departments', {
  id: text('id').primaryKey(),
  name: text('name').notNull(),
  postsQuota: integer('posts_quota').notNull(),
  webhookUrl: text('webhook_url').notNull(),
  webhookSecret: text('webhook_secret').notNull(),
  createdAt: timestamp('created_at').defaultNow().notNull(),
});

export const departmentNotifications = resultsSchema.table('department_notifications', {
  id: text('id').primaryKey(),
  departmentId: text('department_id').notNull(),
  revisionNumber: integer('revision_number').notNull(),
  payloadJson: jsonb('payload_json').notNull(),
  status: text('status').default('PENDING').notNull(), // PENDING | DELIVERED | DLQ
  attempts: integer('attempts').default(0).notNull(),
  lastError: text('last_error'),
  createdAt: timestamp('created_at').defaultNow().notNull(),
  updatedAt: timestamp('updated_at').defaultNow().notNull(),
});

// 5. Notifications Schema
export const notifySchema = pgSchema('notify');

export const notifications = notifySchema.table(
  'notifications',
  {
    id: text('id').primaryKey(),
    candidateId: text('candidate_id').notNull(),
    eventType: text('event_type').notNull(),
    dedupKey: text('dedup_key').notNull(),
    channel: text('channel').notNull(), // SMS | WHATSAPP
    status: text('status').default('PENDING').notNull(), // PENDING | SENT | DELIVERED | FAILED
    providerMsgId: text('provider_msg_id'),
    correlationId: text('correlation_id').notNull(),
    createdAt: timestamp('created_at').defaultNow().notNull(),
    updatedAt: timestamp('updated_at').defaultNow().notNull(),
  },
  (t) => [uniqueIndex('notify_dedup_channel_idx').on(t.dedupKey, t.channel)]
);

// 6. Audit / Tracing Schema
export const auditSchema = pgSchema('audit');

export const traceEvents = auditSchema.table('trace_events', {
  id: serial('id').primaryKey(),
  correlationId: text('correlation_id').notNull(),
  service: text('service').notNull(),
  eventType: text('event_type').notNull(),
  message: text('message').notNull(),
  metadataJson: jsonb('metadata_json'),
  createdAt: timestamp('created_at').defaultNow().notNull(),
});
