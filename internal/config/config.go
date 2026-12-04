package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/joho/godotenv"
	"gopkg.in/yaml.v3"
)

type Config struct {
	ListenAddr string `yaml:"listen"`

	MySQLDSN         string `yaml:"-"`
	PPCenterMySQLDSN string `yaml:"-"`
	StaticAppID      string `yaml:"static_app_id"`
	StaticAppSecret  string `yaml:"-"`

	CredentialCacheTTL time.Duration `yaml:"credential_cache_ttl"`
	QueueSize          int           `yaml:"queue_size"`
	Workers            int           `yaml:"workers"`
	BatchSize          int           `yaml:"batch_size"`
	FlushInterval      time.Duration `yaml:"flush_interval"`

	RetentionDays          int           `yaml:"retention_days"`
	RetentionCheckInterval time.Duration `yaml:"retention_interval"`

	MaxBodyBytes int64    `yaml:"max_body_bytes"`
	CORSOrigins  []string `yaml:"cors_origins"`
	TrustProxy   bool     `yaml:"trust_proxy"`
}

type fileConfig struct {
	Config        `yaml:",inline"`
	MySQL         string `yaml:"mysql_dsn"`
	PPCenterMySQL string `yaml:"ppcenter_mysql_dsn"`
}

var environmentName = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

func Load() (Config, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return Config{}, err
	}
	executable, err := os.Executable()
	if err != nil {
		return Config{}, err
	}
	dir, err := findConfigDir(filepath.Dir(executable), cwd)
	if err != nil {
		return Config{}, err
	}
	return load(dir, os.LookupEnv)
}

func findConfigDir(dirs ...string) (string, error) {
	for _, dir := range dirs {
		for _, candidate := range []string{filepath.Join(dir, "bin"), dir} {
			info, err := os.Stat(filepath.Join(candidate, "conf"))
			if err == nil && info.IsDir() {
				return candidate, nil
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return "", err
			}
		}
	}
	return "", errors.New("cannot find bin/conf or conf near the executable or working directory")
}

func load(dir string, lookupEnv func(string) (string, bool)) (Config, error) {
	secrets, err := readDotenv(dir)
	if err != nil {
		return Config{}, err
	}
	lookup := func(key string) string {
		if value, found := lookupEnv(key); found {
			return value
		}
		return secrets[key]
	}

	env := strings.TrimSpace(lookup("APP_ENV"))
	if env == "" {
		env = "local"
	}
	if !environmentName.MatchString(env) {
		return Config{}, errors.New("APP_ENV must contain only letters, numbers, underscores or hyphens")
	}

	path := filepath.Join(dir, "conf", "config."+env+".yml")
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	file := fileConfig{Config: Config{
		ListenAddr:             ":8090",
		CredentialCacheTTL:     5 * time.Minute,
		QueueSize:              200000,
		Workers:                4,
		BatchSize:              200,
		FlushInterval:          200 * time.Millisecond,
		RetentionDays:          30,
		RetentionCheckInterval: time.Hour,
		MaxBodyBytes:           1 << 20,
		CORSOrigins:            []string{"https://pplayer.pp-cdn.org"},
	}}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(&file); err != nil {
		return Config{}, fmt.Errorf("read %s: %w", path, err)
	}
	var extra yaml.Node
	if err := decoder.Decode(&extra); err != io.EOF {
		return Config{}, fmt.Errorf("%s must contain one YAML document", path)
	}

	cfg := file.Config
	cfg.MySQLDSN, err = databaseDSN(file.MySQL, "mysql_dsn", "PPSTAT_MYSQL", lookup)
	if err != nil {
		return Config{}, err
	}
	cfg.PPCenterMySQLDSN, err = databaseDSN(file.PPCenterMySQL, "ppcenter_mysql_dsn", "PPCENTER_MYSQL", lookup)
	if err != nil {
		return Config{}, err
	}
	if cfg.StaticAppID == "" {
		// Existing deployments can migrate the static app ID to YAML separately.
		cfg.StaticAppID = strings.TrimSpace(lookup("PPSTAT_STATIC_APP_ID"))
	}
	cfg.StaticAppSecret = lookup("PPSTAT_STATIC_APP_SECRET")
	return cfg, cfg.validate()
}

func readDotenv(dir string) (map[string]string, error) {
	values := make(map[string]string)
	paths := []string{filepath.Join(dir, ".env")}
	if strings.EqualFold(filepath.Base(dir), "bin") {
		paths = append([]string{filepath.Join(filepath.Dir(dir), ".env")}, paths...)
	}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		parsed, err := godotenv.Parse(bytes.NewReader(bytes.TrimPrefix(data, []byte{0xef, 0xbb, 0xbf})))
		if err != nil {
			return nil, fmt.Errorf("invalid dotenv syntax in %s", path)
		}
		for key, value := range parsed {
			values[key] = value
		}
	}
	return values, nil
}

func databaseDSN(dsn, field, envPrefix string, lookup func(string) string) (string, error) {
	var cfg *mysql.Config
	if dsn != "" {
		parsed, err := mysql.ParseDSN(dsn)
		if err != nil {
			return "", fmt.Errorf("invalid MySQL DSN in %s", field)
		}
		if parsed.Passwd != "" {
			return "", fmt.Errorf("move the password from %s to %s_PASSWORD", field, envPrefix)
		}
		cfg = parsed
	}
	if legacy := lookup(envPrefix + "_DSN"); legacy != "" {
		if _, err := mysql.ParseDSN(legacy); err != nil {
			return "", fmt.Errorf("invalid %s_DSN", envPrefix)
		}
		return legacy, nil
	}
	if cfg == nil {
		return "", nil
	}
	cfg.Passwd = lookup(envPrefix + "_PASSWORD")
	return cfg.FormatDSN(), nil
}

func (cfg Config) validate() error {
	if cfg.MySQLDSN == "" {
		return errors.New("mysql_dsn is required")
	}
	if cfg.PPCenterMySQLDSN == "" && (cfg.StaticAppID == "" || cfg.StaticAppSecret == "") {
		return errors.New("configure ppcenter_mysql_dsn or static_app_id and PPSTAT_STATIC_APP_SECRET")
	}
	if strings.TrimSpace(cfg.ListenAddr) == "" {
		return errors.New("listen must not be empty")
	}
	if cfg.Workers <= 0 || cfg.BatchSize <= 0 || cfg.QueueSize <= 0 {
		return errors.New("workers, batch_size and queue_size must be > 0")
	}
	if cfg.MaxBodyBytes <= 0 || cfg.CredentialCacheTTL <= 0 || cfg.FlushInterval <= 0 || cfg.RetentionCheckInterval <= 0 {
		return errors.New("max_body_bytes and configuration durations must be > 0")
	}
	return nil
}
