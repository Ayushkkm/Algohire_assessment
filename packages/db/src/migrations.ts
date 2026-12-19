export const INITIAL_MIGRATION_SQL = `
CREATE SCHEMA IF NOT EXISTS identity;
CREATE SCHEMA IF NOT EXISTS allocation;
CREATE SCHEMA IF NOT EXISTS scoring;
CREATE SCHEMA IF NOT EXISTS results;
CREATE SCHEMA IF NOT EXISTS notify;
CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS identity.users (
  id TEXT PRIMARY KEY,
  email TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,
  role TEXT NOT NULL,
  department_id TEXT,
  created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS identity.candidates (
  id TEXT PRIMARY KEY,
  user_id TEXT NOT NULL UNIQUE,
  full_name TEXT NOT NULL,
  dob TEXT NOT NULL,
  phone TEXT NOT NULL,
  is_pwd BOOLEAN NOT NULL DEFAULT FALSE,
  needs_scribe BOOLEAN NOT NULL DEFAULT FALSE,
  photo_key TEXT NOT NULL,
  photo_version INTEGER NOT NULL DEFAULT 1,
  updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS identity.applications (
  id TEXT PRIMARY KEY,
  candidate_id TEXT NOT NULL UNIQUE,
  pref_district_1 TEXT NOT NULL,
  pref_district_2 TEXT NOT NULL,
  pref_district_3 TEXT NOT NULL,
  fee_waiver BOOLEAN NOT NULL DEFAULT FALSE,
  fee_status TEXT NOT NULL DEFAULT 'PENDING',
  applied_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS identity.payments (
  id TEXT PRIMARY KEY,
  candidate_id TEXT NOT NULL,
  purpose TEXT NOT NULL,
  reference_id TEXT NOT NULL,
  amount_inr INTEGER NOT NULL,
  idempotency_key TEXT NOT NULL UNIQUE,
  gateway_txn_id TEXT,
  status TEXT NOT NULL DEFAULT 'PENDING',
  refund_count INTEGER NOT NULL DEFAULT 0,
  created_at TIMESTAMP NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS identity.outbox_events (
  id TEXT PRIMARY KEY,
  stream TEXT NOT NULL,
  event_type TEXT NOT NULL,
  schema_version TEXT NOT NULL DEFAULT 'v2',
  correlation_id TEXT NOT NULL,
  payload JSONB NOT NULL,
  published BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS allocation.centres (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  district TEXT NOT NULL,
  total_seats INTEGER NOT NULL,
  ground_floor_seats INTEGER NOT NULL,
  is_cancelled BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS allocation.allocations (
  id TEXT PRIMARY KEY,
  candidate_id TEXT NOT NULL UNIQUE,
  centre_id TEXT NOT NULL,
  shift_id INTEGER NOT NULL,
  seat_number TEXT NOT NULL,
  is_ground_floor BOOLEAN NOT NULL DEFAULT FALSE,
  is_scribe BOOLEAN NOT NULL DEFAULT FALSE,
  allocation_run_id TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'ACTIVE',
  created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS allocation.admit_cards (
  id TEXT PRIMARY KEY,
  candidate_id TEXT NOT NULL,
  allocation_id TEXT NOT NULL,
  centre_id TEXT NOT NULL,
  shift_id INTEGER NOT NULL,
  seat_number TEXT NOT NULL,
  photo_version INTEGER NOT NULL,
  version INTEGER NOT NULL DEFAULT 1,
  qr_token TEXT NOT NULL UNIQUE,
  pdf_key TEXT,
  status TEXT NOT NULL DEFAULT 'PENDING',
  invalidated_reason TEXT,
  created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS scoring.scan_batches (
  id TEXT PRIMARY KEY,
  hub_id TEXT NOT NULL,
  batch_hash TEXT NOT NULL UNIQUE,
  total_sheets INTEGER NOT NULL,
  uploaded_sheets INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'IN_PROGRESS',
  created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS scoring.answer_sheets (
  id TEXT PRIMARY KEY,
  batch_id TEXT NOT NULL,
  candidate_id TEXT NOT NULL,
  shift_id INTEGER NOT NULL,
  sheet_hash TEXT NOT NULL UNIQUE,
  image_key TEXT NOT NULL,
  responses_json JSONB,
  status TEXT NOT NULL DEFAULT 'UPLOADED',
  raw_marks DOUBLE PRECISION,
  wrong_count INTEGER,
  blank_count INTEGER,
  answer_key_version INTEGER,
  created_at TIMESTAMP NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS scoring.attendance (
  id TEXT PRIMARY KEY,
  candidate_id TEXT NOT NULL,
  centre_id TEXT NOT NULL,
  shift_id INTEGER NOT NULL,
  present BOOLEAN NOT NULL,
  recorded_at TIMESTAMP NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS attendance_cand_shift_idx ON scoring.attendance (candidate_id, shift_id);

CREATE TABLE IF NOT EXISTS scoring.answer_keys (
  id TEXT PRIMARY KEY,
  shift_id INTEGER NOT NULL,
  version INTEGER NOT NULL,
  is_final BOOLEAN NOT NULL DEFAULT FALSE,
  key_json JSONB NOT NULL,
  dropped_questions_json JSONB NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS answer_keys_shift_ver_idx ON scoring.answer_keys (shift_id, version);

CREATE TABLE IF NOT EXISTS scoring.objections (
  id TEXT PRIMARY KEY,
  candidate_id TEXT NOT NULL,
  shift_id INTEGER NOT NULL,
  question_no INTEGER NOT NULL,
  claimed_answer TEXT NOT NULL,
  payment_id TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'PENDING',
  refunded BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS scoring.normalisations (
  id TEXT PRIMARY KEY,
  version INTEGER NOT NULL UNIQUE,
  shift_stats_json JSONB NOT NULL,
  overall_mean DOUBLE PRECISION NOT NULL,
  overall_std_dev DOUBLE PRECISION NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS scoring.candidate_scores (
  id TEXT PRIMARY KEY,
  candidate_id TEXT NOT NULL UNIQUE,
  shift_id INTEGER NOT NULL,
  raw_marks DOUBLE PRECISION NOT NULL,
  normalised_marks DOUBLE PRECISION NOT NULL,
  wrong_count INTEGER NOT NULL,
  dob TEXT NOT NULL,
  sheet_image_key TEXT NOT NULL,
  answer_key_version INTEGER NOT NULL,
  normalisation_version INTEGER NOT NULL,
  updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS results.publication_config (
  id TEXT PRIMARY KEY,
  publish_at TIMESTAMP NOT NULL,
  is_published BOOLEAN NOT NULL DEFAULT FALSE,
  current_revision INTEGER NOT NULL DEFAULT 0,
  updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS results.result_revisions (
  id TEXT PRIMARY KEY,
  revision_number INTEGER NOT NULL UNIQUE,
  reason TEXT NOT NULL,
  published_at TIMESTAMP NOT NULL DEFAULT NOW(),
  merit_hash TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS results.merit_list (
  id TEXT PRIMARY KEY,
  revision_number INTEGER NOT NULL,
  candidate_id TEXT NOT NULL,
  rank INTEGER NOT NULL,
  normalised_marks DOUBLE PRECISION NOT NULL,
  raw_marks DOUBLE PRECISION NOT NULL,
  wrong_count INTEGER NOT NULL,
  dob TEXT NOT NULL,
  department_id TEXT,
  post_name TEXT,
  status TEXT NOT NULL DEFAULT 'ACTIVE',
  sheet_image_key TEXT NOT NULL,
  answer_key_version INTEGER NOT NULL,
  normalisation_version INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS merit_rev_cand_idx ON results.merit_list (revision_number, candidate_id);

CREATE TABLE IF NOT EXISTS results.departments (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  posts_quota INTEGER NOT NULL,
  webhook_url TEXT NOT NULL,
  webhook_secret TEXT NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS results.department_notifications (
  id TEXT PRIMARY KEY,
  department_id TEXT NOT NULL,
  revision_number INTEGER NOT NULL,
  payload_json JSONB NOT NULL,
  status TEXT NOT NULL DEFAULT 'PENDING',
  attempts INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  created_at TIMESTAMP NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS notify.notifications (
  id TEXT PRIMARY KEY,
  candidate_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  dedup_key TEXT NOT NULL,
  channel TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'PENDING',
  provider_msg_id TEXT,
  correlation_id TEXT NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS notify_dedup_channel_idx ON notify.notifications (dedup_key, channel);

CREATE TABLE IF NOT EXISTS audit.trace_events (
  id SERIAL PRIMARY KEY,
  correlation_id TEXT NOT NULL,
  service TEXT NOT NULL,
  event_type TEXT NOT NULL,
  message TEXT NOT NULL,
  metadata_json JSONB,
  created_at TIMESTAMP NOT NULL DEFAULT NOW()
);
`;
