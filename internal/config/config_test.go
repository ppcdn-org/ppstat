package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func writeFixture(t *testing.T, root, name, content string) {
	t.Helper()
	path := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestLoadUsesYAMLForSettingsAndDotenvForSecrets(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, ".env", "APP_ENV=unused\nPPSTAT_MYSQL_PASSWORD=root-file\n")
	writeFixture(t, root, "bin/.env", "APP_ENV=test\nPPSTAT_MYSQL_PASSWORD='p@ss $literal #hash'\n"+
		"PPCENTER_MYSQL_PASSWORD=auth-file\nPPSTAT_STATIC_APP_SECRET=static-file\nPPSTAT_WORKERS=99\n")
	writeFixture(t, root, "bin/conf/config.test.yml", `
listen: ":8081"
mysql_dsn: "ppstat@tcp(127.0.0.1:3306)/ppstat?parseTime=true"
ppcenter_mysql_dsn: "ppreader@tcp(127.0.0.1:3306)/ppcenter"
static_app_id: demo
workers: 2
flush_interval: 90ms
cors_origins: ["https://player.example", "https://preview.example"]
`)
	bin := filepath.Join(root, "bin")
	for _, startDir := range []string{root, bin} {
		resolved, err := findConfigDir(t.TempDir(), startDir)
		if err != nil || resolved != bin {
			t.Fatalf("findConfigDir(%q) = %q, %v", startDir, resolved, err)
		}
	}
	cfg, err := load(bin, func(key string) (string, bool) {
		if key == "PPSTAT_STATIC_APP_SECRET" {
			return "static-process", true
		}
		return "", false
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ListenAddr != ":8081" || cfg.Workers != 2 || cfg.FlushInterval != 90*time.Millisecond ||
		cfg.QueueSize != 200000 || len(cfg.CORSOrigins) != 2 {
		t.Fatal("YAML settings or defaults did not load")
	}
	eventDB, err := mysql.ParseDSN(cfg.MySQLDSN)
	if err != nil || eventDB.Passwd != "p@ss $literal #hash" || !eventDB.ParseTime {
		t.Fatal("event DB settings and dotenv password did not merge")
	}
	authDB, err := mysql.ParseDSN(cfg.PPCenterMySQLDSN)
	if err != nil || authDB.Passwd != "auth-file" || authDB.DBName != "ppcenter" {
		t.Fatal("ppcenter DB settings and dotenv password did not merge")
	}
	if cfg.StaticAppID != "demo" || cfg.StaticAppSecret != "static-process" {
		t.Fatal("process environment did not override the static credential")
	}
}

func TestLoadRejectsInvalidProfilesAndYAML(t *testing.T) {
	for _, tc := range []struct {
		env, yaml, want string
	}{
		{"../local", "", "APP_ENV"},
		{"production", "", "config.production.yml"},
		{"local", "mysql_dsn: 'app:secret@tcp(localhost:3306)/ppstat'\n", "move the password"},
		{"local", "unknown_setting: true\n", "unknown_setting"},
		{"local", "listen: ':8081'\n---\nlisten: ':8082'\n", "one YAML document"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			root := t.TempDir()
			writeFixture(t, root, "conf/config.local.yml", tc.yaml)
			_, err := load(root, func(key string) (string, bool) {
				if key == "APP_ENV" {
					return tc.env, true
				}
				return "", false
			})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("expected error containing %q, got %v", tc.want, err)
			}
		})
	}
}

func TestLoadAcceptsLegacyDSNsFromProcessEnvironment(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "bin/conf/config.local.yml", "listen: ':8082'\n")
	writeFixture(t, root, "bin/.env", "APP_ENV=unused\n")
	env := map[string]string{
		"APP_ENV":            "local",
		"PPSTAT_MYSQL_DSN":   "event:example@tcp(localhost:3306)/ppstat",
		"PPCENTER_MYSQL_DSN": "auth:example@tcp(localhost:3306)/ppcenter",
	}
	cfg, err := load(filepath.Join(root, "bin"), func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MySQLDSN != env["PPSTAT_MYSQL_DSN"] || cfg.PPCenterMySQLDSN != env["PPCENTER_MYSQL_DSN"] {
		t.Fatal("legacy environment DSNs did not load")
	}
}
