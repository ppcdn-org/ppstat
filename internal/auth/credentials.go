package auth

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"
)

var ErrUnauthorized = errors.New("invalid credentials")

type Credential struct {
	AppID    string
	Secret   string
	KeyID    string
	Previous map[string]string
}

type Source interface {
	Lookup(ctx context.Context, appID string) (*Credential, error)
}

// StaticSource is intended for local development and tests. Production should
// use MySQLSource so app secrets and rotations stay owned by ppcenter.
type StaticSource struct {
	AppID  string
	Secret string
	KeyID  string
}

func (s StaticSource) Lookup(_ context.Context, appID string) (*Credential, error) {
	if appID == "" || appID != s.AppID {
		return nil, ErrUnauthorized
	}
	keyID := s.KeyID
	if keyID == "" {
		keyID = "default"
	}
	return &Credential{AppID: s.AppID, Secret: s.Secret, KeyID: keyID, Previous: map[string]string{}}, nil
}

type cacheEntry struct {
	credential *Credential
	err        error
	expiresAt  time.Time
}

// Verifier resolves app credentials and verifies pplayer's viewer token. The
// cache is what keeps auth off the MySQL path for the overwhelming majority of
// batches; a rotation is visible within CredentialCacheTTL.
type Verifier struct {
	source Source
	ttl    time.Duration

	mu    sync.Mutex
	cache map[string]cacheEntry
}

func NewVerifier(source Source, ttl time.Duration) *Verifier {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return &Verifier{source: source, ttl: ttl, cache: make(map[string]cacheEntry)}
}

func (v *Verifier) Verify(ctx context.Context, appID, streamName, txTime, txSecret string) error {
	appID = strings.TrimSpace(appID)
	streamName = strings.TrimSpace(streamName)
	if appID == "" || streamName == "" || txTime == "" || txSecret == "" {
		return ErrUnauthorized
	}
	credential, err := v.lookup(ctx, appID)
	if err != nil {
		return err
	}
	if !VerifyTxSecretKeys(credential.KeyID, credential.Secret, credential.Previous,
		appID+"/"+streamName, txTime, txSecret) {
		return ErrUnauthorized
	}
	return nil
}

func (v *Verifier) lookup(ctx context.Context, appID string) (*Credential, error) {
	now := time.Now()
	v.mu.Lock()
	if entry, ok := v.cache[appID]; ok && now.Before(entry.expiresAt) {
		v.mu.Unlock()
		return entry.credential, entry.err
	}
	v.mu.Unlock()

	credential, err := v.source.Lookup(ctx, appID)
	ttl := v.ttl
	if err != nil {
		ttl = 30 * time.Second
	}
	v.mu.Lock()
	v.cache[appID] = cacheEntry{credential: credential, err: err, expiresAt: now.Add(ttl)}
	v.mu.Unlock()
	return credential, err
}

func parsePreviousSecrets(raw string) map[string]string {
	out := map[string]string{}
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "null" {
		return out
	}
	_ = json.Unmarshal([]byte(raw), &out)
	return out
}

// MySQLSource reads a read-only copy of ppcenter's user_apps table. Pointing
// ppstat at a replica is recommended; the query is cached in process anyway.
type MySQLSource struct {
	db *sql.DB
}

func NewMySQLSource(db *sql.DB) *MySQLSource {
	return &MySQLSource{db: db}
}

func (s *MySQLSource) Lookup(ctx context.Context, appID string) (*Credential, error) {
	if s.db == nil {
		return nil, ErrUnauthorized
	}
	var (
		appSecret string
		keyID     string
		previous  sql.NullString
		status    string
	)
	err := s.db.QueryRowContext(ctx,
		`SELECT app_secret, app_secret_key_id, app_secret_previous, status
		   FROM user_apps WHERE app_id = ? LIMIT 1`, appID,
	).Scan(&appSecret, &keyID, &previous, &status)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrUnauthorized
		}
		return nil, err
	}
	if !strings.EqualFold(strings.TrimSpace(status), "active") {
		return nil, ErrUnauthorized
	}
	if keyID == "" {
		keyID = "default"
	}
	return &Credential{
		AppID:    appID,
		Secret:   appSecret,
		KeyID:    keyID,
		Previous: parsePreviousSecrets(previous.String),
	}, nil
}
