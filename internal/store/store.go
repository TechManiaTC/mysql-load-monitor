package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mysql-load-monitor/internal/protocol"

	_ "modernc.org/sqlite"
)

var (
	ErrNotFound                = errors.New("store: not found")
	ErrUserExists              = errors.New("store: user exists")
	ErrCredentialExists        = errors.New("store: credential exists")
	ErrInstanceConflict        = errors.New("store: instance conflict")
	ErrInstanceMismatch        = errors.New("store: instance mismatch")
	ErrEventNotConfirmed       = errors.New("store: event not confirmed")
	ErrWindowExpired           = errors.New("store: event window expired")
	ErrInvalidEventWindowQuery = errors.New("store: invalid event window query")
)

type Config struct {
	DatabasePath string
	Now          func() time.Time
	DiskFree     func(string) (uint64, error)
}

type UserCredential struct {
	UserID       int64
	PasswordHash string
}

type Session struct {
	Username  string
	ExpiresAt time.Time
}

type AgentCredentialRegistration struct {
	CredentialID   string
	InstanceID     string
	Alias          string
	InstanceNumber string
	TargetDatabase string
	TokenHash      []byte
	CreatedAt      time.Time
}

type AgentCredential struct {
	ID             string
	InstanceID     string
	Alias          string
	InstanceNumber string
	TargetDatabase string
}

type BatchReceipt struct {
	Duplicate  bool
	ReceivedAt time.Time
}

type BatchRecord struct {
	SchemaVersion     string
	RuleVersion       string
	InstanceID        string
	CaptureGeneration string
	Sequence          int64
	CollectedAt       time.Time
	MonotonicNS       int64
	ReceivedAt        time.Time
	Quality           protocol.Quality
	CapabilitySummary protocol.CapabilitySummary
	CapabilityDetails []protocol.CapabilityDetail
	BudgetState       *protocol.BudgetState
	Observations      *protocol.Observations
}

type InstanceLatest struct {
	CaptureGeneration string
	Sequence          int64
	CollectedAt       time.Time
	MonotonicNS       int64
	ReceivedAt        time.Time
	Quality           protocol.Quality
	CapabilitySummary protocol.CapabilitySummary
	CapabilityDetails []protocol.CapabilityDetail
	BudgetState       *protocol.BudgetState
	LastObservationAt *time.Time
}

type InstanceOverview struct {
	InstanceID     string
	Alias          string
	InstanceNumber string
	TargetDatabase string
	Latest         *InstanceLatest
}

type Store struct {
	db           *sql.DB
	databasePath string
	now          func() time.Time
	diskFree     func(string) (uint64, error)
}

func Open(config Config) (*Store, error) {
	if strings.TrimSpace(config.DatabasePath) == "" {
		return nil, errors.New("database path is required")
	}
	absolute, err := filepath.Abs(config.DatabasePath)
	if err != nil {
		return nil, fmt.Errorf("resolve database path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(absolute), 0o700); err != nil {
		return nil, fmt.Errorf("create database directory: %w", err)
	}
	now := config.Now
	if now == nil {
		now = time.Now
	}
	diskFree := config.DiskFree
	if diskFree == nil {
		diskFree = availableDiskBytes
	}
	dsn := "file:" + filepath.ToSlash(absolute) +
		"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_pragma=synchronous(NORMAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	statements := []string{
		`CREATE TABLE IF NOT EXISTS users (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			username TEXT NOT NULL UNIQUE,
			password_hash TEXT NOT NULL,
			created_at INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS sessions (
			token_hash BLOB PRIMARY KEY,
			user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
			created_at INTEGER NOT NULL,
			expires_at INTEGER NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS sessions_expires_at_idx ON sessions (expires_at)`,
		`CREATE TABLE IF NOT EXISTS instances (
			id TEXT PRIMARY KEY,
			alias TEXT NOT NULL,
			instance_number TEXT NOT NULL UNIQUE,
			target_database TEXT NOT NULL,
			registered_at INTEGER NOT NULL,
			latest_capture_generation TEXT,
			latest_sequence INTEGER,
			latest_collected_at INTEGER,
			latest_monotonic_ns INTEGER,
			latest_received_at INTEGER,
			latest_quality_status TEXT,
			latest_quality_flags TEXT,
			latest_capability_status TEXT,
			latest_capability_available TEXT,
			latest_capability_missing TEXT,
			latest_capability_details TEXT,
			latest_budget_state TEXT,
			latest_observation_at INTEGER
		)`,
		`CREATE TABLE IF NOT EXISTS agent_credentials (
			id TEXT PRIMARY KEY,
			instance_id TEXT NOT NULL REFERENCES instances(id) ON DELETE CASCADE,
			token_hash BLOB NOT NULL UNIQUE CHECK(length(token_hash) = 32),
			created_at INTEGER NOT NULL,
			revoked_at INTEGER
		)`,
		`CREATE INDEX IF NOT EXISTS agent_credentials_instance_idx ON agent_credentials (instance_id)`,
		`CREATE TABLE IF NOT EXISTS batches (
			instance_id TEXT NOT NULL REFERENCES instances(id) ON DELETE CASCADE,
			capture_generation TEXT NOT NULL,
			sequence INTEGER NOT NULL,
			schema_version TEXT NOT NULL,
			rule_version TEXT NOT NULL,
			collected_at INTEGER NOT NULL,
			monotonic_ns INTEGER NOT NULL,
			received_at INTEGER NOT NULL,
			credential_id TEXT NOT NULL REFERENCES agent_credentials(id),
			quality_status TEXT NOT NULL,
			quality_flags TEXT NOT NULL,
			capability_status TEXT NOT NULL,
			capability_available TEXT NOT NULL,
			capability_missing TEXT NOT NULL,
			capability_details TEXT NOT NULL DEFAULT '[]',
			budget_state TEXT,
			observations_present INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (instance_id, capture_generation, sequence)
		)`,
		`CREATE INDEX IF NOT EXISTS batches_collected_at_idx ON batches (instance_id, collected_at)`,
		`CREATE INDEX IF NOT EXISTS batches_cleanup_idx ON batches (collected_at)`,
		`CREATE TABLE IF NOT EXISTS batch_observations (
			instance_id TEXT NOT NULL,
			capture_generation TEXT NOT NULL,
			sequence INTEGER NOT NULL,
			collected_at INTEGER NOT NULL,
			monotonic_ns INTEGER NOT NULL,
			server_generation TEXT NOT NULL,
			cpu_json TEXT,
			digest_json TEXT,
			source_json TEXT,
			signal_json TEXT,
			attribution_json TEXT,
			application_json TEXT,
			PRIMARY KEY (instance_id, capture_generation, sequence),
			FOREIGN KEY (instance_id, capture_generation, sequence)
				REFERENCES batches (instance_id, capture_generation, sequence)
				ON DELETE CASCADE
		)`,
		`CREATE INDEX IF NOT EXISTS batch_observations_collected_at_idx
		 ON batch_observations (instance_id, collected_at)`,
		`CREATE INDEX IF NOT EXISTS batch_observations_cleanup_idx
		 ON batch_observations (collected_at)`,
		`CREATE TABLE IF NOT EXISTS ingest_gaps (
			instance_id TEXT NOT NULL REFERENCES instances(id) ON DELETE CASCADE,
			capture_generation TEXT NOT NULL,
			sequence INTEGER NOT NULL,
			collected_at INTEGER NOT NULL,
			received_at INTEGER NOT NULL,
			reason TEXT NOT NULL,
			quality_status TEXT NOT NULL,
			quality_flags TEXT NOT NULL,
			late_history_json TEXT,
			PRIMARY KEY (instance_id, capture_generation, sequence)
		)`,
		`CREATE INDEX IF NOT EXISTS ingest_gaps_collected_at_idx
		 ON ingest_gaps (collected_at)`,
		`CREATE TABLE IF NOT EXISTS batch_tombstones (
			instance_id TEXT NOT NULL REFERENCES instances(id) ON DELETE CASCADE,
			capture_generation TEXT NOT NULL,
			sequence INTEGER NOT NULL,
			collected_at INTEGER NOT NULL,
			received_at INTEGER NOT NULL,
			PRIMARY KEY (instance_id, capture_generation, sequence)
		)`,
		`CREATE INDEX IF NOT EXISTS batch_tombstones_collected_at_idx
		 ON batch_tombstones (collected_at)`,
		`CREATE TABLE IF NOT EXISTS templates (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			template_key TEXT NOT NULL UNIQUE,
			scope TEXT NOT NULL,
			database_name TEXT NOT NULL,
			digest TEXT NOT NULL,
			template TEXT NOT NULL,
			first_collected_at INTEGER NOT NULL,
			last_collected_at INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS sources (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			source_key TEXT NOT NULL UNIQUE,
			kind TEXT NOT NULL,
			app TEXT NOT NULL DEFAULT '',
			method TEXT NOT NULL DEFAULT '',
			route TEXT NOT NULL DEFAULT '',
			task TEXT NOT NULL DEFAULT '',
			reason TEXT NOT NULL DEFAULT '',
			first_collected_at INTEGER NOT NULL,
			last_collected_at INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS history_minute_summaries (
			instance_id TEXT NOT NULL REFERENCES instances(id) ON DELETE CASCADE,
			bucket_start INTEGER NOT NULL,
			category TEXT NOT NULL,
			object_key TEXT NOT NULL,
			dimensions_json TEXT NOT NULL,
			template_id INTEGER REFERENCES templates(id),
			source_id INTEGER REFERENCES sources(id),
			sample_count INTEGER NOT NULL,
			valid_duration_ns INTEGER NOT NULL,
			gap_count INTEGER NOT NULL,
			incomplete INTEGER NOT NULL,
			quality_status TEXT NOT NULL,
			flags_json TEXT NOT NULL,
			missing_json TEXT NOT NULL,
			metrics_json TEXT NOT NULL,
			updated_at INTEGER NOT NULL,
			PRIMARY KEY (instance_id, bucket_start, category, object_key)
		)`,
		`CREATE INDEX IF NOT EXISTS history_minute_cleanup_idx
		 ON history_minute_summaries (bucket_start)`,
		`CREATE INDEX IF NOT EXISTS history_minute_lookup_idx
		 ON history_minute_summaries (instance_id, category, bucket_start)`,
		`CREATE TABLE IF NOT EXISTS history_five_minute_trends (
			instance_id TEXT NOT NULL REFERENCES instances(id) ON DELETE CASCADE,
			bucket_start INTEGER NOT NULL,
			category TEXT NOT NULL,
			object_key TEXT NOT NULL,
			dimensions_json TEXT NOT NULL,
			template_id INTEGER REFERENCES templates(id),
			source_id INTEGER REFERENCES sources(id),
			sample_count INTEGER NOT NULL,
			valid_duration_ns INTEGER NOT NULL,
			gap_count INTEGER NOT NULL,
			incomplete INTEGER NOT NULL,
			quality_status TEXT NOT NULL,
			flags_json TEXT NOT NULL,
			missing_json TEXT NOT NULL,
			metrics_json TEXT NOT NULL,
			updated_at INTEGER NOT NULL,
			PRIMARY KEY (instance_id, bucket_start, category, object_key)
		)`,
		`CREATE INDEX IF NOT EXISTS history_five_minute_cleanup_idx
		 ON history_five_minute_trends (bucket_start)`,
		`CREATE INDEX IF NOT EXISTS history_five_minute_lookup_idx
		 ON history_five_minute_trends (instance_id, category, bucket_start)`,
		`CREATE TABLE IF NOT EXISTS event_templates (
			event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
			template_id INTEGER NOT NULL REFERENCES templates(id),
			PRIMARY KEY (event_id, template_id)
		)`,
		`CREATE INDEX IF NOT EXISTS event_templates_template_idx
		 ON event_templates (template_id)`,
		`CREATE TABLE IF NOT EXISTS event_sources (
			event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
			source_id INTEGER NOT NULL REFERENCES sources(id),
			PRIMARY KEY (event_id, source_id)
		)`,
		`CREATE INDEX IF NOT EXISTS event_sources_source_idx
		 ON event_sources (source_id)`,
		`CREATE TABLE IF NOT EXISTS maintenance_state (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			last_run_at INTEGER,
			checkpoint_mode TEXT NOT NULL DEFAULT '',
			checkpoint_busy INTEGER NOT NULL DEFAULT 0,
			checkpoint_log INTEGER NOT NULL DEFAULT 0,
			checkpointed INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS lifecycle_states (
			instance_id TEXT PRIMARY KEY REFERENCES instances(id) ON DELETE CASCADE,
			schema_version TEXT NOT NULL,
			rule_version TEXT NOT NULL,
			latest_collected_at INTEGER,
			latest_monotonic_ns INTEGER,
			current_json TEXT NOT NULL,
			updated_at INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS events (
			id TEXT PRIMARY KEY,
			instance_id TEXT NOT NULL REFERENCES instances(id) ON DELETE CASCADE,
			state TEXT NOT NULL,
			symptom TEXT NOT NULL,
			confirmed INTEGER NOT NULL,
			started_at INTEGER NOT NULL,
			confirmed_at INTEGER NOT NULL,
			recovered_at INTEGER,
			observation_id TEXT NOT NULL,
			scene_id TEXT NOT NULL,
			capture_generation TEXT NOT NULL,
			support_keys TEXT NOT NULL DEFAULT '[]',
			summary_json TEXT NOT NULL,
			detail_json TEXT NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS events_instance_time_idx
		 ON events (instance_id, started_at DESC, id)`,
		`CREATE TABLE IF NOT EXISTS event_branches (
			event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
			branch_id TEXT NOT NULL,
			kind TEXT NOT NULL,
			status TEXT NOT NULL,
			data_json TEXT NOT NULL,
			PRIMARY KEY (event_id, branch_id)
		)`,
		`CREATE TABLE IF NOT EXISTS event_scenes (
			instance_id TEXT NOT NULL REFERENCES instances(id) ON DELETE CASCADE,
			observation_id TEXT NOT NULL,
			scene_id TEXT NOT NULL,
			event_id TEXT,
			state TEXT NOT NULL,
			started_at INTEGER NOT NULL,
			triggered_at INTEGER NOT NULL,
			data_json TEXT NOT NULL,
			PRIMARY KEY (instance_id, observation_id)
		)`,
		`CREATE INDEX IF NOT EXISTS event_scenes_event_idx ON event_scenes (event_id)`,
		`CREATE INDEX IF NOT EXISTS event_scenes_time_idx
		 ON event_scenes (instance_id, triggered_at DESC)`,
		`CREATE TABLE IF NOT EXISTS event_windows (
			event_id TEXT PRIMARY KEY REFERENCES events(id) ON DELETE CASCADE,
			instance_id TEXT NOT NULL REFERENCES instances(id) ON DELETE CASCADE,
			scene_id TEXT NOT NULL,
			state TEXT NOT NULL,
			window_start INTEGER NOT NULL,
			window_end INTEGER NOT NULL,
			resolution_ns INTEGER NOT NULL,
			downsampled INTEGER NOT NULL,
			quality_status TEXT NOT NULL,
			data_json TEXT NOT NULL,
			updated_at INTEGER NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS event_windows_instance_window_idx
		 ON event_windows (instance_id, window_start, window_end)`,
		`CREATE TABLE IF NOT EXISTS event_timeline (
			instance_id TEXT NOT NULL REFERENCES instances(id) ON DELETE CASCADE,
			sequence INTEGER NOT NULL,
			event_id TEXT,
			observation_id TEXT,
			branch_id TEXT,
			scene_id TEXT,
			at INTEGER NOT NULL,
			kind TEXT NOT NULL,
			state TEXT,
			source TEXT,
			reason TEXT,
			PRIMARY KEY (instance_id, sequence)
		)`,
		`CREATE INDEX IF NOT EXISTS event_timeline_event_idx
		 ON event_timeline (event_id, at, sequence)`,
		`CREATE TABLE IF NOT EXISTS event_notification_intents (
			event_id TEXT NOT NULL,
			instance_id TEXT NOT NULL REFERENCES instances(id) ON DELETE CASCADE,
			kind TEXT NOT NULL CHECK(kind IN ('started', 'recovered')),
			observed_at INTEGER NOT NULL,
			created_at INTEGER NOT NULL,
			status TEXT NOT NULL DEFAULT 'pending',
			attempt_count INTEGER NOT NULL DEFAULT 0,
			next_attempt_at INTEGER NOT NULL DEFAULT 0,
			last_attempt_at INTEGER,
			sent_at INTEGER,
			lease_until INTEGER,
			last_error_code TEXT NOT NULL DEFAULT '',
			updated_at INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (event_id, kind)
		)`,
		`CREATE INDEX IF NOT EXISTS event_notification_instance_idx
		 ON event_notification_intents (instance_id, created_at)`,
	}
	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("initialize database schema: %w", err)
		}
	}
	for _, migration := range []struct {
		table      string
		column     string
		definition string
	}{
		{"instances", "latest_capability_details", "TEXT"},
		{"instances", "latest_budget_state", "TEXT"},
		{"instances", "latest_observation_at", "INTEGER"},
		{"batches", "capability_details", "TEXT NOT NULL DEFAULT '[]'"},
		{"batches", "budget_state", "TEXT"},
		{"batches", "observations_present", "INTEGER NOT NULL DEFAULT 0"},
		{"batch_observations", "application_json", "TEXT"},
		{"ingest_gaps", "late_history_json", "TEXT"},
		{"event_notification_intents", "status", "TEXT NOT NULL DEFAULT 'pending'"},
		{"event_notification_intents", "attempt_count", "INTEGER NOT NULL DEFAULT 0"},
		{"event_notification_intents", "next_attempt_at", "INTEGER NOT NULL DEFAULT 0"},
		{"event_notification_intents", "last_attempt_at", "INTEGER"},
		{"event_notification_intents", "sent_at", "INTEGER"},
		{"event_notification_intents", "lease_until", "INTEGER"},
		{"event_notification_intents", "last_error_code", "TEXT NOT NULL DEFAULT ''"},
		{"event_notification_intents", "updated_at", "INTEGER NOT NULL DEFAULT 0"},
	} {
		if err := ensureColumn(db, migration.table, migration.column, migration.definition); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("migrate database schema: %w", err)
		}
	}
	if _, err := db.Exec(
		`CREATE INDEX IF NOT EXISTS event_notification_due_idx
		 ON event_notification_intents (status, next_attempt_at, observed_at)`,
	); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("create notification due index: %w", err)
	}
	return &Store{
		db:           db,
		databasePath: absolute,
		now:          now,
		diskFree:     diskFree,
	}, nil
}

func (s *Store) Close() error {
	if s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) CreateUser(
	ctx context.Context,
	username string,
	passwordHash string,
	createdAt time.Time,
) error {
	_, err := s.db.ExecContext(
		ctx,
		`INSERT INTO users (username, password_hash, created_at) VALUES (?, ?, ?)`,
		username,
		passwordHash,
		createdAt.UTC().UnixMilli(),
	)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique constraint") {
			return ErrUserExists
		}
		return fmt.Errorf("insert user: %w", err)
	}
	return nil
}

func (s *Store) UserCredentialByUsername(
	ctx context.Context,
	username string,
) (UserCredential, error) {
	var credential UserCredential
	err := s.db.QueryRowContext(
		ctx,
		`SELECT id, password_hash FROM users WHERE username = ?`,
		username,
	).Scan(&credential.UserID, &credential.PasswordHash)
	if errors.Is(err, sql.ErrNoRows) {
		return UserCredential{}, ErrNotFound
	}
	if err != nil {
		return UserCredential{}, err
	}
	return credential, nil
}

func (s *Store) CreateSession(
	ctx context.Context,
	tokenHash []byte,
	userID int64,
	createdAt time.Time,
	expiresAt time.Time,
) error {
	_, err := s.db.ExecContext(
		ctx,
		`INSERT INTO sessions (token_hash, user_id, created_at, expires_at) VALUES (?, ?, ?, ?)`,
		tokenHash,
		userID,
		createdAt.UTC().UnixMilli(),
		expiresAt.UTC().UnixMilli(),
	)
	return err
}

func (s *Store) ActiveSession(
	ctx context.Context,
	tokenHash []byte,
	now time.Time,
) (Session, error) {
	var session Session
	var expiresAtMillis int64
	err := s.db.QueryRowContext(
		ctx,
		`SELECT users.username, sessions.expires_at
		 FROM sessions
		 JOIN users ON users.id = sessions.user_id
		 WHERE sessions.token_hash = ? AND sessions.expires_at > ?`,
		tokenHash,
		now.UTC().UnixMilli(),
	).Scan(&session.Username, &expiresAtMillis)
	if errors.Is(err, sql.ErrNoRows) {
		return Session{}, ErrNotFound
	}
	if err != nil {
		return Session{}, err
	}
	session.ExpiresAt = time.UnixMilli(expiresAtMillis).UTC()
	return session, nil
}

func (s *Store) DeleteSession(ctx context.Context, tokenHash []byte) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM sessions WHERE token_hash = ?`, tokenHash)
	return err
}

func (s *Store) CreateAgentCredential(
	ctx context.Context,
	registration AgentCredentialRegistration,
) error {
	if registration.CredentialID == "" ||
		registration.InstanceID == "" ||
		registration.Alias == "" ||
		registration.InstanceNumber == "" ||
		registration.TargetDatabase == "" ||
		len(registration.TokenHash) != 32 ||
		registration.CreatedAt.IsZero() {
		return errors.New("invalid agent credential registration")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin agent credential transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	var existingAlias, existingNumber, existingDatabase string
	err = tx.QueryRowContext(
		ctx,
		`SELECT alias, instance_number, target_database FROM instances WHERE id = ?`,
		registration.InstanceID,
	).Scan(&existingAlias, &existingNumber, &existingDatabase)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		_, err = tx.ExecContext(
			ctx,
			`INSERT INTO instances (id, alias, instance_number, target_database, registered_at)
			 VALUES (?, ?, ?, ?, ?)`,
			registration.InstanceID,
			registration.Alias,
			registration.InstanceNumber,
			registration.TargetDatabase,
			registration.CreatedAt.UTC().UnixNano(),
		)
		if err != nil {
			if isUniqueConstraint(err) {
				return ErrInstanceConflict
			}
			return fmt.Errorf("insert instance: %w", err)
		}
	case err != nil:
		return fmt.Errorf("read instance: %w", err)
	default:
		if existingAlias != registration.Alias ||
			existingNumber != registration.InstanceNumber ||
			existingDatabase != registration.TargetDatabase {
			return ErrInstanceConflict
		}
	}

	_, err = tx.ExecContext(
		ctx,
		`INSERT INTO agent_credentials (id, instance_id, token_hash, created_at)
		 VALUES (?, ?, ?, ?)`,
		registration.CredentialID,
		registration.InstanceID,
		registration.TokenHash,
		registration.CreatedAt.UTC().UnixNano(),
	)
	if err != nil {
		if isUniqueConstraint(err) {
			return ErrCredentialExists
		}
		return fmt.Errorf("insert agent credential: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit agent credential: %w", err)
	}
	return nil
}

func (s *Store) ActiveAgentCredential(
	ctx context.Context,
	tokenHash []byte,
) (AgentCredential, error) {
	if len(tokenHash) != 32 {
		return AgentCredential{}, ErrNotFound
	}
	var credential AgentCredential
	err := s.db.QueryRowContext(
		ctx,
		`SELECT agent_credentials.id,
		        instances.id,
		        instances.alias,
		        instances.instance_number,
		        instances.target_database
		 FROM agent_credentials
		 JOIN instances ON instances.id = agent_credentials.instance_id
		 WHERE agent_credentials.token_hash = ?
		   AND agent_credentials.revoked_at IS NULL`,
		tokenHash,
	).Scan(
		&credential.ID,
		&credential.InstanceID,
		&credential.Alias,
		&credential.InstanceNumber,
		&credential.TargetDatabase,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return AgentCredential{}, ErrNotFound
	}
	if err != nil {
		return AgentCredential{}, err
	}
	return credential, nil
}

func (s *Store) RevokeAgentCredential(
	ctx context.Context,
	credentialID string,
	revokedAt time.Time,
) (bool, error) {
	if credentialID == "" || revokedAt.IsZero() {
		return false, errors.New("invalid credential revocation")
	}
	result, err := s.db.ExecContext(
		ctx,
		`UPDATE agent_credentials
		 SET revoked_at = ?
		 WHERE id = ? AND revoked_at IS NULL`,
		revokedAt.UTC().UnixNano(),
		credentialID,
	)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if affected > 0 {
		return true, nil
	}
	var exists int
	err = s.db.QueryRowContext(
		ctx,
		`SELECT 1 FROM agent_credentials WHERE id = ?`,
		credentialID,
	).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, ErrNotFound
	}
	if err != nil {
		return false, err
	}
	return false, nil
}

func (s *Store) RecordBatch(
	ctx context.Context,
	credentialID string,
	batch protocol.Batch,
	receivedAt time.Time,
) (BatchReceipt, error) {
	if credentialID == "" || receivedAt.IsZero() {
		return BatchReceipt{}, errors.New("invalid batch receipt")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return BatchReceipt{}, fmt.Errorf("begin batch transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	var instanceID, targetDatabase string
	err = tx.QueryRowContext(
		ctx,
		`SELECT agent_credentials.instance_id, instances.target_database
		 FROM agent_credentials
		 JOIN instances ON instances.id = agent_credentials.instance_id
		 WHERE agent_credentials.id = ? AND agent_credentials.revoked_at IS NULL`,
		credentialID,
	).Scan(&instanceID, &targetDatabase)
	if errors.Is(err, sql.ErrNoRows) {
		return BatchReceipt{}, ErrNotFound
	}
	if err != nil {
		return BatchReceipt{}, fmt.Errorf("resolve credential instance: %w", err)
	}
	if batch.InstanceID != "" && batch.InstanceID != instanceID {
		return BatchReceipt{}, ErrInstanceMismatch
	}
	var existingReceivedAt int64
	err = tx.QueryRowContext(
		ctx,
		`SELECT received_at
		 FROM batches
		 WHERE instance_id = ? AND capture_generation = ? AND sequence = ?`,
		instanceID,
		batch.CaptureGeneration,
		batch.Sequence,
	).Scan(&existingReceivedAt)
	if err == nil {
		return BatchReceipt{
			Duplicate:  true,
			ReceivedAt: time.Unix(0, existingReceivedAt).UTC(),
		}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return BatchReceipt{}, fmt.Errorf("read existing batch: %w", err)
	}
	var tombstoneReceivedAt int64
	err = tx.QueryRowContext(
		ctx,
		`SELECT received_at
		 FROM batch_tombstones
		 WHERE instance_id = ? AND capture_generation = ? AND sequence = ?`,
		instanceID,
		batch.CaptureGeneration,
		batch.Sequence,
	).Scan(&tombstoneReceivedAt)
	if err == nil {
		return BatchReceipt{
			Duplicate:  true,
			ReceivedAt: time.Unix(0, tombstoneReceivedAt).UTC(),
		}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return BatchReceipt{}, fmt.Errorf("read retired batch: %w", err)
	}
	if batch.CollectedAt.UTC().Before(receivedAt.UTC().Add(-RawRetention)) {
		gapReceivedAt, duplicate, err := recordExpiredBatchTx(
			ctx,
			tx,
			instanceID,
			batch,
			receivedAt,
		)
		if err != nil {
			return BatchReceipt{}, err
		}
		if !duplicate && batch.Observations != nil {
			contributions, err := s.materializeLateBatchTx(
				ctx,
				tx,
				instanceID,
				targetDatabase,
				batch,
				receivedAt,
			)
			if err != nil {
				return BatchReceipt{}, fmt.Errorf("materialize late history: %w", err)
			}
			if err := saveLateHistoryContributionsTx(
				ctx,
				tx,
				instanceID,
				batch,
				contributions,
			); err != nil {
				return BatchReceipt{}, fmt.Errorf("store late history: %w", err)
			}
		}
		if err := tx.Commit(); err != nil {
			return BatchReceipt{}, fmt.Errorf("commit expired batch: %w", err)
		}
		return BatchReceipt{
			Duplicate:  duplicate,
			ReceivedAt: gapReceivedAt,
		}, nil
	}
	capabilityDetailsJSON, err := marshalCapabilityDetails(batch.CapabilityDetails)
	if err != nil {
		return BatchReceipt{}, fmt.Errorf("encode capability details: %w", err)
	}
	budgetStateJSON, err := marshalBudgetState(batch.BudgetState)
	if err != nil {
		return BatchReceipt{}, fmt.Errorf("encode budget state: %w", err)
	}
	hasObservations := batch.Observations != nil && observationsHaveSamples(batch.Observations)

	insertResult, err := tx.ExecContext(
		ctx,
		`INSERT INTO batches (
			instance_id,
			capture_generation,
			sequence,
			schema_version,
			rule_version,
			collected_at,
			monotonic_ns,
			received_at,
			credential_id,
			quality_status,
			quality_flags,
			capability_status,
			capability_available,
			capability_missing,
			capability_details,
			budget_state,
			observations_present
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(instance_id, capture_generation, sequence) DO NOTHING`,
		instanceID,
		batch.CaptureGeneration,
		batch.Sequence,
		batch.SchemaVersion,
		batch.RuleVersion,
		batch.CollectedAt.UTC().UnixNano(),
		batch.MonotonicNS,
		receivedAt.UTC().UnixNano(),
		credentialID,
		batch.Quality.Status,
		mustJSONStringList(batch.Quality.Flags),
		batch.CapabilitySummary.Status,
		mustJSONStringList(batch.CapabilitySummary.Available),
		mustJSONStringList(batch.CapabilitySummary.Missing),
		capabilityDetailsJSON,
		budgetStateJSON,
		boolInt(hasObservations),
	)
	if err != nil {
		return BatchReceipt{}, fmt.Errorf("insert batch: %w", err)
	}
	affected, err := insertResult.RowsAffected()
	if err != nil {
		return BatchReceipt{}, fmt.Errorf("read inserted batch count: %w", err)
	}
	if affected == 0 {
		var existingReceivedAt int64
		err := tx.QueryRowContext(
			ctx,
			`SELECT received_at
			 FROM batches
			 WHERE instance_id = ? AND capture_generation = ? AND sequence = ?`,
			instanceID,
			batch.CaptureGeneration,
			batch.Sequence,
		).Scan(&existingReceivedAt)
		if err != nil {
			return BatchReceipt{}, fmt.Errorf("read duplicate batch receipt: %w", err)
		}
		return BatchReceipt{
			Duplicate:  true,
			ReceivedAt: time.Unix(0, existingReceivedAt).UTC(),
		}, nil
	}
	if hasObservations {
		if err := insertBatchObservation(
			ctx,
			tx,
			instanceID,
			batch,
		); err != nil {
			return BatchReceipt{}, fmt.Errorf("insert batch observations: %w", err)
		}
		if err := s.materializeRawBatchTx(
			ctx,
			tx,
			instanceID,
			targetDatabase,
			batch,
			receivedAt,
		); err != nil {
			return BatchReceipt{}, fmt.Errorf("materialize history: %w", err)
		}
	}
	collectedAtNS := batch.CollectedAt.UTC().UnixNano()
	_, err = tx.ExecContext(
		ctx,
		`UPDATE instances
		 SET latest_capture_generation = ?,
		     latest_sequence = ?,
		     latest_collected_at = ?,
		     latest_monotonic_ns = ?,
		     latest_received_at = ?,
		     latest_quality_status = ?,
		     latest_quality_flags = ?,
		     latest_capability_status = ?,
		     latest_capability_available = ?,
		     latest_capability_missing = ?,
		     latest_capability_details = ?,
		     latest_budget_state = ?
		 WHERE id = ?
		   AND (
		     latest_collected_at IS NULL
		     OR ? > latest_collected_at
		     OR (? = latest_collected_at
		         AND latest_capture_generation = ?
		         AND ? > latest_sequence)
		   )`,
		batch.CaptureGeneration,
		batch.Sequence,
		collectedAtNS,
		batch.MonotonicNS,
		receivedAt.UTC().UnixNano(),
		batch.Quality.Status,
		mustJSONStringList(batch.Quality.Flags),
		batch.CapabilitySummary.Status,
		mustJSONStringList(batch.CapabilitySummary.Available),
		mustJSONStringList(batch.CapabilitySummary.Missing),
		capabilityDetailsJSON,
		budgetStateJSON,
		instanceID,
		collectedAtNS,
		collectedAtNS,
		batch.CaptureGeneration,
		batch.Sequence,
	)
	if err != nil {
		return BatchReceipt{}, fmt.Errorf("update instance latest batch: %w", err)
	}
	if hasObservations {
		_, err = tx.ExecContext(
			ctx,
			`UPDATE instances
			 SET latest_observation_at = ?
			 WHERE id = ?
			   AND (
			     latest_observation_at IS NULL
			     OR ? > latest_observation_at
			   )`,
			collectedAtNS,
			instanceID,
			collectedAtNS,
		)
		if err != nil {
			return BatchReceipt{}, fmt.Errorf("update instance observation time: %w", err)
		}
		if err := rebuildLifecycleTx(
			ctx,
			tx,
			instanceID,
			targetDatabase,
			receivedAt,
		); err != nil {
			return BatchReceipt{}, fmt.Errorf("update event lifecycle: %w", err)
		}
	}
	if _, _, err := s.garbageCollectDictionariesTx(ctx, tx, 50); err != nil {
		return BatchReceipt{}, fmt.Errorf("collect dictionary references: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return BatchReceipt{}, fmt.Errorf("commit batch: %w", err)
	}
	return BatchReceipt{ReceivedAt: receivedAt.UTC()}, nil
}

func (s *Store) BatchByKey(
	ctx context.Context,
	instanceID string,
	captureGeneration string,
	sequence int64,
) (BatchRecord, error) {
	var record BatchRecord
	var collectedAtNS, receivedAtNS int64
	var qualityFlagsJSON, availableJSON, missingJSON, capabilityDetailsJSON string
	var budgetStateJSON sql.NullString
	var observationsPresent int
	err := s.db.QueryRowContext(
		ctx,
		`SELECT schema_version,
		        rule_version,
		        instance_id,
		        capture_generation,
		        sequence,
		        collected_at,
		        monotonic_ns,
		        received_at,
		        quality_status,
		        quality_flags,
		        capability_status,
		        capability_available,
		        capability_missing,
		        capability_details,
		        budget_state,
		        observations_present
		 FROM batches
		 WHERE instance_id = ? AND capture_generation = ? AND sequence = ?`,
		instanceID,
		captureGeneration,
		sequence,
	).Scan(
		&record.SchemaVersion,
		&record.RuleVersion,
		&record.InstanceID,
		&record.CaptureGeneration,
		&record.Sequence,
		&collectedAtNS,
		&record.MonotonicNS,
		&receivedAtNS,
		&record.Quality.Status,
		&qualityFlagsJSON,
		&record.CapabilitySummary.Status,
		&availableJSON,
		&missingJSON,
		&capabilityDetailsJSON,
		&budgetStateJSON,
		&observationsPresent,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return BatchRecord{}, ErrNotFound
	}
	if err != nil {
		return BatchRecord{}, err
	}
	record.CollectedAt = time.Unix(0, collectedAtNS).UTC()
	record.ReceivedAt = time.Unix(0, receivedAtNS).UTC()
	if record.Quality.Flags, err = decodeJSONStringList(qualityFlagsJSON); err != nil {
		return BatchRecord{}, err
	}
	if record.CapabilitySummary.Available, err = decodeJSONStringList(availableJSON); err != nil {
		return BatchRecord{}, err
	}
	if record.CapabilitySummary.Missing, err = decodeJSONStringList(missingJSON); err != nil {
		return BatchRecord{}, err
	}
	if strings.TrimSpace(capabilityDetailsJSON) != "" {
		if err := json.Unmarshal([]byte(capabilityDetailsJSON), &record.CapabilityDetails); err != nil {
			return BatchRecord{}, fmt.Errorf("decode capability details: %w", err)
		}
	}
	if budgetStateJSON.Valid && strings.TrimSpace(budgetStateJSON.String) != "" {
		var state protocol.BudgetState
		if err := json.Unmarshal([]byte(budgetStateJSON.String), &state); err != nil {
			return BatchRecord{}, fmt.Errorf("decode budget state: %w", err)
		}
		record.BudgetState = &state
	}
	if observationsPresent != 0 {
		observations, err := readBatchObservation(
			ctx,
			s.db,
			instanceID,
			captureGeneration,
			sequence,
		)
		if err != nil {
			return BatchRecord{}, err
		}
		record.Observations = observations
	}
	return record, nil
}

func (s *Store) ListOverviewInstances(ctx context.Context) ([]InstanceOverview, error) {
	return listOverviewInstances(ctx, s.db)
}

func listOverviewInstances(
	ctx context.Context,
	queryer storeQueryer,
) ([]InstanceOverview, error) {
	rows, err := queryer.QueryContext(
		ctx,
		`SELECT id,
		        alias,
		        instance_number,
		        target_database,
		        latest_capture_generation,
		        latest_sequence,
		        latest_collected_at,
		        latest_monotonic_ns,
		        latest_received_at,
		        latest_quality_status,
		        latest_quality_flags,
		        latest_capability_status,
		        latest_capability_available,
		        latest_capability_missing,
		        latest_capability_details,
		        latest_budget_state,
		        latest_observation_at
		 FROM instances
		 ORDER BY registered_at, instance_number, id`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	instances := make([]InstanceOverview, 0)
	for rows.Next() {
		var instance InstanceOverview
		var captureGeneration sql.NullString
		var sequence, collectedAt, monotonicNS, receivedAt sql.NullInt64
		var qualityStatus, qualityFlags sql.NullString
		var capabilityStatus, capabilityAvailable, capabilityMissing sql.NullString
		var capabilityDetails, budgetState sql.NullString
		var latestObservationAt sql.NullInt64
		if err := rows.Scan(
			&instance.InstanceID,
			&instance.Alias,
			&instance.InstanceNumber,
			&instance.TargetDatabase,
			&captureGeneration,
			&sequence,
			&collectedAt,
			&monotonicNS,
			&receivedAt,
			&qualityStatus,
			&qualityFlags,
			&capabilityStatus,
			&capabilityAvailable,
			&capabilityMissing,
			&capabilityDetails,
			&budgetState,
			&latestObservationAt,
		); err != nil {
			return nil, err
		}
		if collectedAt.Valid {
			latest := &InstanceLatest{
				CaptureGeneration: captureGeneration.String,
				Sequence:          sequence.Int64,
				CollectedAt:       time.Unix(0, collectedAt.Int64).UTC(),
				MonotonicNS:       monotonicNS.Int64,
				ReceivedAt:        time.Unix(0, receivedAt.Int64).UTC(),
				Quality: protocol.Quality{
					Status: qualityStatus.String,
				},
				CapabilitySummary: protocol.CapabilitySummary{
					Status: capabilityStatus.String,
				},
			}
			var err error
			if latest.Quality.Flags, err = decodeJSONStringList(qualityFlags.String); err != nil {
				return nil, err
			}
			if latest.CapabilitySummary.Available, err = decodeJSONStringList(capabilityAvailable.String); err != nil {
				return nil, err
			}
			if latest.CapabilitySummary.Missing, err = decodeJSONStringList(capabilityMissing.String); err != nil {
				return nil, err
			}
			if capabilityDetails.Valid && strings.TrimSpace(capabilityDetails.String) != "" {
				if err := json.Unmarshal([]byte(capabilityDetails.String), &latest.CapabilityDetails); err != nil {
					return nil, fmt.Errorf("decode latest capability details: %w", err)
				}
			}
			if budgetState.Valid && strings.TrimSpace(budgetState.String) != "" {
				var state protocol.BudgetState
				if err := json.Unmarshal([]byte(budgetState.String), &state); err != nil {
					return nil, fmt.Errorf("decode latest budget state: %w", err)
				}
				latest.BudgetState = &state
			}
			if latestObservationAt.Valid {
				observedAt := time.Unix(0, latestObservationAt.Int64).UTC()
				latest.LastObservationAt = &observedAt
			}
			instance.Latest = latest
		}
		instances = append(instances, instance)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return instances, nil
}

type storeQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func mustJSONStringList(values []string) string {
	if values == nil {
		values = []string{}
	}
	encoded, _ := json.Marshal(values)
	return string(encoded)
}

func decodeJSONStringList(value string) ([]string, error) {
	var values []string
	if err := json.Unmarshal([]byte(value), &values); err != nil {
		return nil, fmt.Errorf("decode stored string list: %w", err)
	}
	if values == nil {
		values = []string{}
	}
	return values, nil
}

func isUniqueConstraint(err error) bool {
	return strings.Contains(strings.ToLower(err.Error()), "unique constraint")
}
