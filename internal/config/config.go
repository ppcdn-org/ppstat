package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	ListenAddr string

	MySQLDSN string
	// PPCenterMySQLDSN is a read-only connection to ppcenter's user_apps
	// table. It is only used to verify pplayer viewer tokens (txTime/txSecret).
	PPCenterMySQLDSN string

	StaticAppID     string
	StaticAppSecret string

	CredentialCacheTTL time.Duration

	QueueSize     int
	Workers       int
	BatchSize     int
	FlushInterval time.Duration

	RetentionDays          int
	RetentionCheckInterval time.Duration

	MaxBodyBytes int64
	CORSOrigins  []string
	TrustProxy   bool
}

func Load() (Config, error) {
	cfg := Config{
		ListenAddr:             env("PPSTAT_LISTEN", ":8090"),
		MySQLDSN:               os.Getenv("PPSTAT_MYSQL_DSN"),
		PPCenterMySQLDSN:       os.Getenv("PPCENTER_MYSQL_DSN"),
		StaticAppID:            strings.TrimSpace(os.Getenv("PPSTAT_STATIC_APP_ID")),
		StaticAppSecret:        os.Getenv("PPSTAT_STATIC_APP_SECRET"),
		CredentialCacheTTL:     durationEnv("PPSTAT_CREDENTIAL_CACHE_TTL", 5*time.Minute),
		QueueSize:              intEnv("PPSTAT_QUEUE_SIZE", 200000),
		Workers:                intEnv("PPSTAT_WORKERS", 4),
		BatchSize:              intEnv("PPSTAT_BATCH_SIZE", 200),
		FlushInterval:          durationEnv("PPSTAT_FLUSH_INTERVAL", 200*time.Millisecond),
		RetentionDays:          intEnv("PPSTAT_RETENTION_DAYS", 30),
		RetentionCheckInterval: durationEnv("PPSTAT_RETENTION_INTERVAL", time.Hour),
		MaxBodyBytes:           int64(intEnv("PPSTAT_MAX_BODY_BYTES", 1<<20)),
		CORSOrigins:            splitCSV(env("PPSTAT_CORS_ORIGINS", "https://pplayer.pp-cdn.org")),
		TrustProxy:             boolEnv("PPSTAT_TRUST_PROXY", false),
	}
	if cfg.MySQLDSN == "" {
		return cfg, fmt.Errorf("PPSTAT_MYSQL_DSN is required")
	}
	if cfg.PPCenterMySQLDSN == "" && (cfg.StaticAppID == "" || cfg.StaticAppSecret == "") {
		return cfg, fmt.Errorf("either PPCENTER_MYSQL_DSN or PPSTAT_STATIC_APP_ID/PPSTAT_STATIC_APP_SECRET is required")
	}
	if cfg.Workers <= 0 {
		return cfg, fmt.Errorf("PPSTAT_WORKERS must be > 0")
	}
	if cfg.BatchSize <= 0 || cfg.QueueSize <= 0 {
		return cfg, fmt.Errorf("PPSTAT_BATCH_SIZE and PPSTAT_QUEUE_SIZE must be > 0")
	}
	return cfg, nil
}

func env(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func intEnv(key string, fallback int) int {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return n
}

func boolEnv(key string, fallback bool) bool {
	value := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	if value == "" {
		return fallback
	}
	return value == "1" || value == "true" || value == "yes"
}

func durationEnv(key string, fallback time.Duration) time.Duration {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return fallback
	}
	return d
}

func splitCSV(value string) []string {
	var out []string
	for _, part := range strings.Split(value, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}
