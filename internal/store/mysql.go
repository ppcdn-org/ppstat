package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"ppstat/internal/model"
)

const createTableSQL = `
CREATE TABLE IF NOT EXISTS telemetry_events (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  event_id VARBINARY(256) NOT NULL,
  event_type VARCHAR(64) NOT NULL,
  schema_version INT NOT NULL DEFAULT 1,
  app_id VARCHAR(128) NOT NULL,
  stream_name VARCHAR(128) NOT NULL,
  session_id VARCHAR(64) NOT NULL,
  client_id VARCHAR(64) NOT NULL DEFAULT '',
  path VARCHAR(16) NOT NULL DEFAULT '',
  occurred_at DATETIME(3) NOT NULL,
  received_at DATETIME(3) NOT NULL,
  user_agent VARCHAR(255) NOT NULL DEFAULT '',
  ip VARCHAR(45) NOT NULL DEFAULT '',
  properties JSON NOT NULL,
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (id),
  UNIQUE KEY uk_telemetry_event_id (event_id),
  KEY idx_telemetry_app_time (app_id, occurred_at),
  KEY idx_telemetry_type_time (event_type, occurred_at),
  KEY idx_telemetry_session (session_id),
  KEY idx_telemetry_occurred (occurred_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;`

type Store struct{ db *sql.DB }

func Open(dsn string) (*Store, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(16)
	db.SetConnMaxLifetime(30 * time.Minute)
	return &Store{db: db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) DB() *sql.DB { return s.db }

func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func (s *Store) EnsureSchema(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, createTableSQL)
	return err
}

const insertColumns = `(event_id,event_type,schema_version,app_id,stream_name,session_id,client_id,path,occurred_at,received_at,user_agent,ip,properties)`

// InsertBatch leaves an existing event unchanged and propagates other errors.
func (s *Store) InsertBatch(ctx context.Context, events []model.Event) (int64, error) {
	if len(events) == 0 {
		return 0, nil
	}
	var b strings.Builder
	b.Grow(len(events) * 64)
	b.WriteString("INSERT INTO telemetry_events ")
	b.WriteString(insertColumns)
	b.WriteString(" VALUES ")
	args := make([]any, 0, len(events)*13)
	for i, event := range events {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString("(?,?,?,?,?,?,?,?,?,?,?,?,?)")
		args = append(args,
			event.EventID,
			event.EventType,
			event.SchemaVersion,
			event.AppID,
			event.StreamName,
			event.SessionID,
			event.ClientID,
			event.Path,
			event.OccurredAt.UTC(),
			event.ReceivedAt.UTC(),
			event.UserAgent,
			event.IP,
			event.Properties,
		)
	}
	b.WriteString(" ON DUPLICATE KEY UPDATE event_id = event_id")
	result, err := s.db.ExecContext(ctx, b.String(), args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// DeleteOlderThan prunes in bounded chunks so a large backlog cannot hold one
// long lock on the table.
func (s *Store) DeleteOlderThan(ctx context.Context, cutoff time.Time) (int64, error) {
	var total int64
	for {
		res, err := s.db.ExecContext(ctx,
			`DELETE FROM telemetry_events WHERE occurred_at < ? LIMIT 5000`,
			cutoff.UTC())
		if err != nil {
			return total, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return total, err
		}
		total += n
		if n < 5000 {
			return total, nil
		}
		select {
		case <-ctx.Done():
			return total, ctx.Err()
		default:
		}
	}
}

func (s *Store) String() string {
	if s == nil || s.db == nil {
		return "telemetry-store(nil)"
	}
	return fmt.Sprintf("telemetry-store(%p)", s.db)
}
