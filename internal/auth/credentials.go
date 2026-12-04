package auth

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"
)

var ErrUnauthorized = errors.New("invalid credentials")
var ErrUnavailable = errors.New("credentials unavailable")

const (
	maxConcurrentLookups = 8
	maxCacheEntries      = 4096
)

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

// Verifier checks viewer tokens using cached app credentials. Cache misses
// schedule a bounded background lookup and ask the caller to retry.
type Verifier struct {
	source Source
	ttl    time.Duration

	mu      sync.Mutex
	cache   map[string]cacheEntry
	pending map[string]struct{}
}

func NewVerifier(source Source, ttl time.Duration) *Verifier {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return &Verifier{
		source: source, ttl: ttl,
		cache: make(map[string]cacheEntry), pending: make(map[string]struct{}),
	}
}

func (v *Verifier) Verify(ctx context.Context, appID, streamName, txTime, txSecret string) error {
	appID = strings.TrimSpace(appID)
	streamName = strings.TrimSpace(streamName)
	expiry, err := strconv.ParseUint(txTime, 16, 64)
	if appID == "" || streamName == "" || strings.TrimSpace(txSecret) == "" ||
		err != nil || expiry <= uint64(time.Now().Unix()) {
		return ErrUnauthorized
	}
	var credential *Credential
	if source, ok := v.source.(StaticSource); ok {
		credential, err = source.Lookup(ctx, appID)
	} else {
		credential, err = v.lookup(appID)
	}
	if err != nil {
		return err
	}
	if !VerifyTxSecretKeys(credential.KeyID, credential.Secret, credential.Previous,
		appID+"/"+streamName, txTime, txSecret) {
		return ErrUnauthorized
	}
	return nil
}

func (v *Verifier) lookup(appID string) (*Credential, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if entry, ok := v.cache[appID]; ok && time.Now().Before(entry.expiresAt) {
		return entry.credential, entry.err
	}
	if _, pending := v.pending[appID]; !pending && len(v.pending) < maxConcurrentLookups {
		v.pending[appID] = struct{}{}
		go v.load(appID)
	}
	return nil, ErrUnavailable
}

func (v *Verifier) load(appID string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	credential, err := v.source.Lookup(ctx, appID)
	ttl := v.ttl
	if errors.Is(err, ErrUnauthorized) {
		ttl = 30 * time.Second
	} else if err != nil {
		ttl = time.Second
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	delete(v.pending, appID)
	if len(v.cache) >= maxCacheEntries {
		for key, entry := range v.cache {
			if entry.err != nil || !time.Now().Before(entry.expiresAt) {
				delete(v.cache, key)
				break
			}
		}
		if len(v.cache) >= maxCacheEntries {
			for key := range v.cache {
				delete(v.cache, key)
				break
			}
		}
	}
	v.cache[appID] = cacheEntry{credential: credential, err: err, expiresAt: time.Now().Add(ttl)}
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
