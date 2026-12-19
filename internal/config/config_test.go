package config_test

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/omnismith-apps/ha-bridge/internal/config"
)

// writeOptions stores an add-on options document in a temporary file.
func writeOptions(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "options.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func envOf(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadAddon_ReadsOptionsAndSupervisorToken(t *testing.T) {
	path := writeOptions(t, `{
		"omnismith_token": "tok-1",
		"project_id": "proj-1",
		"base_url": "https://api.example.test/v1",
		"site_name": "Test site",
		"include": ["sensor.x*"],
		"exclude": ["sensor.y*", "switch.z"],
		"sample_interval": 120,
		"flush_interval": 30,
		"log_level": "warning"
	}`)
	cfg, err := config.LoadAddon(path, envOf(map[string]string{"SUPERVISOR_TOKEN": "sup-1"}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Mode != config.ModeAddon {
		t.Errorf("Mode = %v, want ModeAddon", cfg.Mode)
	}
	if cfg.HAURL != "http://supervisor/core" || cfg.HAToken != "sup-1" {
		t.Errorf("HA connection = %q %q", cfg.HAURL, cfg.HAToken)
	}
	if cfg.OmniToken != "tok-1" || cfg.ProjectID != "proj-1" || cfg.BaseURL != "https://api.example.test/v1" {
		t.Errorf("Omnismith connection = %q %q %q", cfg.OmniToken, cfg.ProjectID, cfg.BaseURL)
	}
	if cfg.SiteName != "Test site" {
		t.Errorf("SiteName = %q", cfg.SiteName)
	}
	if len(cfg.Include) != 1 || cfg.Include[0] != "sensor.x*" || len(cfg.Exclude) != 2 {
		t.Errorf("Include = %v, Exclude = %v", cfg.Include, cfg.Exclude)
	}
	if cfg.SampleInterval != 2*time.Minute || cfg.FlushInterval != 30*time.Second {
		t.Errorf("intervals = %v %v", cfg.SampleInterval, cfg.FlushInterval)
	}
	if cfg.LogLevel != slog.LevelWarn {
		t.Errorf("LogLevel = %v, want warn", cfg.LogLevel)
	}
	if cfg.DataDir != "/data" {
		t.Errorf("DataDir = %q, want /data", cfg.DataDir)
	}
}

func TestLoadAddon_DefaultsWhenOptionsOmitted(t *testing.T) {
	path := writeOptions(t, `{"omnismith_token": "tok-1", "project_id": "proj-1"}`)
	cfg, err := config.LoadAddon(path, envOf(map[string]string{"SUPERVISOR_TOKEN": "sup-1"}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BaseURL != "https://api.omnismith.io/v1" {
		t.Errorf("BaseURL = %q", cfg.BaseURL)
	}
	if cfg.SampleInterval != 5*time.Minute || cfg.FlushInterval != 60*time.Second {
		t.Errorf("intervals = %v %v", cfg.SampleInterval, cfg.FlushInterval)
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("LogLevel = %v, want info", cfg.LogLevel)
	}
	if len(cfg.Include) != 0 || len(cfg.Exclude) != 0 || cfg.SiteName != "" {
		t.Errorf("unexpected selection settings: %+v", cfg)
	}
}

func TestLoadAddon_RejectsBadOptionsFile(t *testing.T) {
	if _, err := config.LoadAddon(filepath.Join(t.TempDir(), "missing.json"), envOf(nil)); err == nil {
		t.Error("missing file: want an error")
	}
	if _, err := config.LoadAddon(writeOptions(t, `{not json`), envOf(nil)); err == nil {
		t.Error("invalid JSON: want an error")
	}
}

func TestLoad_RejectsMissingTokenOrProject(t *testing.T) {
	const secret = "secret-project-value"
	t.Run("addon without token", func(t *testing.T) {
		path := writeOptions(t, `{"project_id": "`+secret+`"}`)
		_, err := config.LoadAddon(path, envOf(nil))
		if err == nil || !strings.Contains(err.Error(), "omnismith_token") {
			t.Fatalf("error = %v, want it to name omnismith_token", err)
		}
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error repeats a configured value: %v", err)
		}
	})
	t.Run("addon without project", func(t *testing.T) {
		path := writeOptions(t, `{"omnismith_token": "`+secret+`"}`)
		_, err := config.LoadAddon(path, envOf(nil))
		if err == nil || !strings.Contains(err.Error(), "project_id") {
			t.Fatalf("error = %v, want it to name project_id", err)
		}
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error repeats a configured value: %v", err)
		}
	})
	t.Run("standalone without token and project", func(t *testing.T) {
		_, err := config.LoadEnv(envOf(nil))
		if err == nil || !strings.Contains(err.Error(), "OMNISMITH_ACCESS_TOKEN") || !strings.Contains(err.Error(), "OMNISMITH_PROJECT_ID") {
			t.Fatalf("error = %v, want it to name both variables", err)
		}
	})
}

func TestLoad_RejectsIntervalOutOfRange(t *testing.T) {
	cases := map[string]string{
		"sample too short": `"sample_interval": 10`,
		"sample too long":  `"sample_interval": 7200`,
		"flush too short":  `"flush_interval": 5`,
		"flush too long":   `"flush_interval": 3600`,
	}
	for name, opt := range cases {
		t.Run(name, func(t *testing.T) {
			path := writeOptions(t, `{"omnismith_token": "t", "project_id": "p", `+opt+`}`)
			_, err := config.LoadAddon(path, envOf(nil))
			if err == nil || !strings.Contains(err.Error(), "interval") {
				t.Fatalf("error = %v, want an interval error", err)
			}
		})
	}
	t.Run("standalone", func(t *testing.T) {
		_, err := config.LoadEnv(envOf(map[string]string{
			"OMNISMITH_ACCESS_TOKEN": "t", "OMNISMITH_PROJECT_ID": "p", "HA_BRIDGE_SAMPLE_INTERVAL": "10s",
		}))
		if err == nil || !strings.Contains(err.Error(), "HA_BRIDGE_SAMPLE_INTERVAL") {
			t.Fatalf("error = %v, want it to name HA_BRIDGE_SAMPLE_INTERVAL", err)
		}
	})
	t.Run("boundaries are allowed", func(t *testing.T) {
		path := writeOptions(t, `{"omnismith_token": "t", "project_id": "p", "sample_interval": 60, "flush_interval": 600}`)
		if _, err := config.LoadAddon(path, envOf(nil)); err != nil {
			t.Fatal(err)
		}
		path = writeOptions(t, `{"omnismith_token": "t", "project_id": "p", "sample_interval": 3600, "flush_interval": 10}`)
		if _, err := config.LoadAddon(path, envOf(nil)); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLoadAddon_MinPointGap(t *testing.T) {
	load := func(t *testing.T, opt string) (config.Config, error) {
		t.Helper()
		return config.LoadAddon(writeOptions(t, `{"omnismith_token": "t", "project_id": "p"`+opt+`}`), envOf(nil))
	}
	cases := []struct {
		name, opt string
		want      time.Duration
	}{
		{"missing key gives the default", "", config.DefaultMinPointGap},
		{"30 seconds", `, "min_point_gap": 30`, 30 * time.Second},
		{"zero writes each change", `, "min_point_gap": 0`, 0},
		{"upper bound", `, "min_point_gap": 600`, 10 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := load(t, tc.opt)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.MinPointGap != tc.want {
				t.Errorf("MinPointGap = %v, want %v", cfg.MinPointGap, tc.want)
			}
		})
	}
	for _, opt := range []string{`, "min_point_gap": 601`, `, "min_point_gap": -1`} {
		t.Run("rejects "+opt, func(t *testing.T) {
			_, err := load(t, opt)
			if err == nil || !strings.Contains(err.Error(), "min_point_gap") {
				t.Fatalf("error = %v, want it to name min_point_gap", err)
			}
		})
	}
}

func TestLoadEnv_MinPointGap(t *testing.T) {
	base := map[string]string{"OMNISMITH_ACCESS_TOKEN": "t", "OMNISMITH_PROJECT_ID": "p"}
	with := func(value string) map[string]string {
		m := map[string]string{"HA_BRIDGE_MIN_POINT_GAP": value}
		for k, v := range base {
			m[k] = v
		}
		return m
	}
	cfg, err := config.LoadEnv(envOf(with("15s")))
	if err != nil || cfg.MinPointGap != 15*time.Second {
		t.Errorf("15s: gap %v, error %v", cfg.MinPointGap, err)
	}
	cfg, err = config.LoadEnv(envOf(with("0")))
	if err != nil || cfg.MinPointGap != 0 {
		t.Errorf("0: gap %v, error %v", cfg.MinPointGap, err)
	}
	cfg, err = config.LoadEnv(envOf(with("")))
	if err != nil || cfg.MinPointGap != config.DefaultMinPointGap {
		t.Errorf("empty: gap %v, error %v", cfg.MinPointGap, err)
	}
	if _, err = config.LoadEnv(envOf(with("abc"))); err == nil || !strings.Contains(err.Error(), "HA_BRIDGE_MIN_POINT_GAP") {
		t.Errorf("abc: error = %v, want it to name HA_BRIDGE_MIN_POINT_GAP", err)
	}
	if _, err = config.LoadEnv(envOf(with("11m"))); err == nil || !strings.Contains(err.Error(), "HA_BRIDGE_MIN_POINT_GAP") {
		t.Errorf("11m: error = %v, want it to name HA_BRIDGE_MIN_POINT_GAP", err)
	}
	if _, err = config.LoadEnv(envOf(with("-1s"))); err == nil || !strings.Contains(err.Error(), "HA_BRIDGE_MIN_POINT_GAP") {
		t.Errorf("-1s: error = %v, want it to name HA_BRIDGE_MIN_POINT_GAP", err)
	}
}

func TestLoadEnv_StandaloneMode(t *testing.T) {
	cfg, err := config.LoadEnv(envOf(map[string]string{
		"OMNISMITH_ACCESS_TOKEN":    "tok-1",
		"OMNISMITH_PROJECT_ID":      "proj-1",
		"HA_URL":                    "http://ha.example.test:8123",
		"HA_TOKEN":                  "ha-1",
		"HA_BRIDGE_INCLUDE":         "sensor.a*, binary_sensor.b* ,",
		"HA_BRIDGE_EXCLUDE":         "sensor.c",
		"HA_BRIDGE_SAMPLE_INTERVAL": "2m",
		"HA_BRIDGE_FLUSH_INTERVAL":  "15s",
		"HA_BRIDGE_LOG_LEVEL":       "debug",
		"HA_BRIDGE_SITE_NAME":       "Test site",
		"OMNISMITH_BASE_URL":        "",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Mode != config.ModeStandalone {
		t.Errorf("Mode = %v, want ModeStandalone", cfg.Mode)
	}
	if cfg.HAURL != "http://ha.example.test:8123" || cfg.HAToken != "ha-1" {
		t.Errorf("HA connection = %q %q", cfg.HAURL, cfg.HAToken)
	}
	if got := strings.Join(cfg.Include, "|"); got != "sensor.a*|binary_sensor.b*" {
		t.Errorf("Include = %q", got)
	}
	if got := strings.Join(cfg.Exclude, "|"); got != "sensor.c" {
		t.Errorf("Exclude = %q", got)
	}
	if cfg.DataDir != "./data" {
		t.Errorf("DataDir = %q, want ./data", cfg.DataDir)
	}
	if cfg.BaseURL != "https://api.omnismith.io/v1" {
		t.Errorf("BaseURL = %q", cfg.BaseURL)
	}
	if cfg.SampleInterval != 2*time.Minute || cfg.FlushInterval != 15*time.Second || cfg.LogLevel != slog.LevelDebug {
		t.Errorf("intervals/level = %v %v %v", cfg.SampleInterval, cfg.FlushInterval, cfg.LogLevel)
	}
	if cfg.SiteName != "Test site" {
		t.Errorf("SiteName = %q", cfg.SiteName)
	}
}

func TestLoadEnv_DataDirOverride(t *testing.T) {
	cfg, err := config.LoadEnv(envOf(map[string]string{
		"OMNISMITH_ACCESS_TOKEN": "t", "OMNISMITH_PROJECT_ID": "p", "HA_BRIDGE_DATA_DIR": "/var/lib/ha-bridge",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DataDir != "/var/lib/ha-bridge" {
		t.Errorf("DataDir = %q", cfg.DataDir)
	}
}

// Load picks the mode from SUPERVISOR_TOKEN.
func TestLoad_ChoosesModeFromSupervisorToken(t *testing.T) {
	cfg, err := config.Load(envOf(map[string]string{"OMNISMITH_ACCESS_TOKEN": "t", "OMNISMITH_PROJECT_ID": "p"}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Mode != config.ModeStandalone {
		t.Errorf("Mode = %v, want ModeStandalone", cfg.Mode)
	}
	if _, err := os.Stat("/data/options.json"); err == nil {
		t.Skip("this host has /data/options.json")
	}
	_, err = config.Load(envOf(map[string]string{"SUPERVISOR_TOKEN": "sup"}))
	if err == nil || !strings.Contains(err.Error(), "options.json") {
		t.Errorf("add-on mode must read options.json, got %v", err)
	}
}

func TestCheckHome(t *testing.T) {
	cfg := config.Config{Mode: config.ModeStandalone}
	err := cfg.CheckHome()
	if err == nil || !strings.Contains(err.Error(), "HA_URL") || !strings.Contains(err.Error(), "HA_TOKEN") {
		t.Fatalf("error = %v, want it to name HA_URL and HA_TOKEN", err)
	}
	cfg.HAURL, cfg.HAToken = "http://ha.example.test", "x"
	if err := cfg.CheckHome(); err != nil {
		t.Fatal(err)
	}
}

// A dry run reads Home Assistant only. It needs no Omnismith token and no project id.
func TestLoadDryRun_NeedsNoOmnismithSettings(t *testing.T) {
	cfg, err := config.LoadDryRun(envOf(map[string]string{"HA_URL": "http://ha.example.test:8123", "HA_TOKEN": "ha-1", "HA_BRIDGE_INCLUDE": "sensor.a*"}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HAURL != "http://ha.example.test:8123" || len(cfg.Include) != 1 || cfg.Mode != config.ModeStandalone {
		t.Errorf("cfg = %+v", cfg)
	}
	// The other checks stay on.
	if _, err := config.LoadDryRun(envOf(map[string]string{"HA_BRIDGE_SAMPLE_INTERVAL": "10s"})); err == nil {
		t.Error("an interval out of range must be an error")
	}
	// The add-on mode has the same rule.
	path := writeOptions(t, `{"site_name": "Test site"}`)
	cfg, err = config.LoadAddonDryRun(path, envOf(map[string]string{"SUPERVISOR_TOKEN": "sup"}))
	if err != nil || cfg.SiteName != "Test site" || cfg.HAToken != "sup" {
		t.Errorf("add-on dry run: %+v, %v", cfg, err)
	}
	if _, err := config.LoadEnv(envOf(nil)); err == nil {
		t.Error("a normal load still needs the token")
	}
}
