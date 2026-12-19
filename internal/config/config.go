// Package config reads the settings of ha-bridge. In add-on mode it reads
// the options file of the Home Assistant Supervisor. In standalone mode it
// reads environment variables.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/omnismith-apps/go-kit/omni"
)

// Mode is the way ha-bridge runs.
type Mode int

// The run modes.
const (
	// ModeAddon runs inside the Home Assistant add-on container.
	ModeAddon Mode = iota
	// ModeStandalone runs outside the add-on, with a long-lived Home Assistant token.
	ModeStandalone
)

// Defaults and limits.
const (
	DefaultBaseURL        = omni.DefaultBaseURL
	DefaultSampleInterval = 5 * time.Minute
	DefaultFlushInterval  = 60 * time.Second
	MinSampleInterval     = time.Minute
	MaxSampleInterval     = time.Hour
	MinFlushInterval      = 10 * time.Second
	MaxFlushInterval      = 10 * time.Minute
	// DefaultMinPointGap is the time that the add-on waits between two points of one numeric value.
	DefaultMinPointGap = 10 * time.Second
	MinMinPointGap     = 0 * time.Second
	MaxMinPointGap     = 10 * time.Minute

	// AddonOptionsPath is the options file that the Supervisor writes.
	AddonOptionsPath = "/data/options.json"
	// AddonDataDir is the persistent folder of the add-on.
	AddonDataDir = "/data"
	// AddonHAURL is the Home Assistant Core proxy of the Supervisor.
	AddonHAURL = "http://supervisor/core"

	defaultDataDir = "./data"
)

// Environment variables of the standalone mode.
const (
	EnvSupervisorToken = "SUPERVISOR_TOKEN"
	EnvOmniToken       = omni.EnvToken
	EnvProjectID       = omni.EnvProjectID
	EnvBaseURL         = omni.EnvBaseURL
	EnvHAURL           = "HA_URL"
	EnvHAToken         = "HA_TOKEN"
	EnvDataDir         = "HA_BRIDGE_DATA_DIR"
	EnvSiteName        = "HA_BRIDGE_SITE_NAME"
	EnvInclude         = "HA_BRIDGE_INCLUDE"
	EnvExclude         = "HA_BRIDGE_EXCLUDE"
	EnvSampleInterval  = "HA_BRIDGE_SAMPLE_INTERVAL"
	EnvFlushInterval   = "HA_BRIDGE_FLUSH_INTERVAL"
	EnvMinPointGap     = "HA_BRIDGE_MIN_POINT_GAP"
	EnvLogLevel        = "HA_BRIDGE_LOG_LEVEL"
)

// Config holds every setting of ha-bridge. OmniToken and HAToken are
// secrets. Never log them.
type Config struct {
	Mode                          Mode
	OmniToken, ProjectID, BaseURL string
	HAURL, HAToken                string
	SiteName                      string
	Include, Exclude              []string
	SampleInterval, FlushInterval time.Duration
	MinPointGap                   time.Duration // the time that the add-on waits between two points of one numeric value. Zero writes each change.
	LogLevel                      slog.Level
	DataDir                       string
}

// Load reads the add-on options when SUPERVISOR_TOKEN is set. Otherwise it
// reads the environment.
func Load(getenv func(string) string) (Config, error) {
	if getenv(EnvSupervisorToken) != "" {
		return LoadAddon(AddonOptionsPath, getenv)
	}
	return LoadEnv(getenv)
}

// LoadDryRun is Load for a dry run. A dry run reads Home Assistant only, so
// it needs no Omnismith token and no project id.
func LoadDryRun(getenv func(string) string) (Config, error) {
	if getenv(EnvSupervisorToken) != "" {
		return LoadAddonDryRun(AddonOptionsPath, getenv)
	}
	return loadEnv(getenv, false)
}

// addonOptions is the shape of the options file. The names are the option
// keys of the add-on. The intervals and the gap are in seconds.
type addonOptions struct {
	OmnismithToken string   `json:"omnismith_token"`
	ProjectID      string   `json:"project_id"`
	BaseURL        string   `json:"base_url"`
	SiteName       string   `json:"site_name"`
	Include        []string `json:"include"`
	Exclude        []string `json:"exclude"`
	SampleInterval *int     `json:"sample_interval"`
	FlushInterval  *int     `json:"flush_interval"`
	MinPointGap    *int     `json:"min_point_gap"`
	LogLevel       string   `json:"log_level"`
}

// LoadAddon reads the options file of the add-on. The Home Assistant token
// comes from SUPERVISOR_TOKEN.
func LoadAddon(optionsPath string, getenv func(string) string) (Config, error) {
	return loadAddon(optionsPath, getenv, true)
}

// LoadAddonDryRun is LoadAddon without the check for the Omnismith token and the project id.
func LoadAddonDryRun(optionsPath string, getenv func(string) string) (Config, error) {
	return loadAddon(optionsPath, getenv, false)
}

func loadAddon(optionsPath string, getenv func(string) string, needOmnismith bool) (Config, error) {
	raw, err := os.ReadFile(optionsPath) //nolint:gosec // the path is a fixed location or a test file
	if err != nil {
		return Config{}, fmt.Errorf("read the add-on options: %w", err)
	}
	var o addonOptions
	if err := json.Unmarshal(raw, &o); err != nil {
		return Config{}, fmt.Errorf("parse the add-on options %s: %w", optionsPath, err)
	}
	cfg := Config{
		Mode:           ModeAddon,
		OmniToken:      strings.TrimSpace(o.OmnismithToken),
		ProjectID:      strings.TrimSpace(o.ProjectID),
		BaseURL:        strings.TrimSpace(o.BaseURL),
		HAURL:          AddonHAURL,
		HAToken:        getenv(EnvSupervisorToken),
		SiteName:       strings.TrimSpace(o.SiteName),
		Include:        cleanList(o.Include),
		Exclude:        cleanList(o.Exclude),
		SampleInterval: DefaultSampleInterval,
		FlushInterval:  DefaultFlushInterval,
		MinPointGap:    DefaultMinPointGap,
		DataDir:        AddonDataDir,
	}
	var errs []error
	if needOmnismith && cfg.OmniToken == "" {
		errs = append(errs, errors.New("option omnismith_token is not set"))
	}
	if needOmnismith && cfg.ProjectID == "" {
		errs = append(errs, errors.New("option project_id is not set"))
	}
	if o.SampleInterval != nil {
		cfg.SampleInterval = time.Duration(*o.SampleInterval) * time.Second
	}
	if o.FlushInterval != nil {
		cfg.FlushInterval = time.Duration(*o.FlushInterval) * time.Second
	}
	if o.MinPointGap != nil {
		cfg.MinPointGap = time.Duration(*o.MinPointGap) * time.Second
	}
	if o.LogLevel != "" {
		lvl, err := parseLevel(o.LogLevel)
		if err != nil {
			errs = append(errs, fmt.Errorf("option log_level: %w", err))
		}
		cfg.LogLevel = lvl
	}
	errs = append(errs, finish(&cfg, "sample_interval", "flush_interval", "min_point_gap")...)
	return cfg, errors.Join(errs...)
}

// LoadEnv reads the standalone settings from environment variables.
func LoadEnv(getenv func(string) string) (Config, error) { return loadEnv(getenv, true) }

func loadEnv(getenv func(string) string, needOmnismith bool) (Config, error) {
	get := func(k string) string { return strings.TrimSpace(getenv(k)) }
	cfg := Config{
		Mode:           ModeStandalone,
		OmniToken:      get(EnvOmniToken),
		ProjectID:      get(EnvProjectID),
		BaseURL:        get(EnvBaseURL),
		HAURL:          get(EnvHAURL),
		HAToken:        get(EnvHAToken),
		SiteName:       get(EnvSiteName),
		Include:        cleanList(strings.Split(get(EnvInclude), ",")),
		Exclude:        cleanList(strings.Split(get(EnvExclude), ",")),
		SampleInterval: DefaultSampleInterval,
		FlushInterval:  DefaultFlushInterval,
		MinPointGap:    DefaultMinPointGap,
		DataDir:        get(EnvDataDir),
	}
	var errs []error
	if needOmnismith && cfg.OmniToken == "" {
		errs = append(errs, fmt.Errorf("%s is not set", EnvOmniToken))
	}
	if needOmnismith && cfg.ProjectID == "" {
		errs = append(errs, fmt.Errorf("%s is not set", EnvProjectID))
	}
	for _, d := range []struct {
		env string
		dst *time.Duration
	}{{EnvSampleInterval, &cfg.SampleInterval}, {EnvFlushInterval, &cfg.FlushInterval}, {EnvMinPointGap, &cfg.MinPointGap}} {
		if v := get(d.env); v != "" {
			parsed, err := time.ParseDuration(v)
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: use a duration such as 5m", d.env))
				continue
			}
			*d.dst = parsed
		}
	}
	if v := get(EnvLogLevel); v != "" {
		lvl, err := parseLevel(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", EnvLogLevel, err))
		}
		cfg.LogLevel = lvl
	}
	errs = append(errs, finish(&cfg, EnvSampleInterval, EnvFlushInterval, EnvMinPointGap)...)
	return cfg, errors.Join(errs...)
}

// CheckHome tells whether the settings can reach Home Assistant. The schema
// commands do not need them. The run command does.
func (c Config) CheckHome() error {
	var errs []error
	if c.HAURL == "" {
		errs = append(errs, fmt.Errorf("%s is not set", EnvHAURL))
	}
	if c.HAToken == "" {
		errs = append(errs, fmt.Errorf("%s is not set", EnvHAToken))
	}
	return errors.Join(errs...)
}

// finish applies the defaults and checks the ranges. The names are the
// option or variable names of the sample interval, the flush interval and the point gap.
func finish(cfg *Config, sampleName, flushName, gapName string) []error {
	var errs []error
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultBaseURL
	}
	if cfg.DataDir == "" {
		cfg.DataDir = defaultDataDir
	}
	if cfg.SampleInterval < MinSampleInterval || cfg.SampleInterval > MaxSampleInterval {
		errs = append(errs, fmt.Errorf("%s: the interval must be between %s and %s", sampleName, MinSampleInterval, MaxSampleInterval))
	}
	if cfg.FlushInterval < MinFlushInterval || cfg.FlushInterval > MaxFlushInterval {
		errs = append(errs, fmt.Errorf("%s: the interval must be between %s and %s", flushName, MinFlushInterval, MaxFlushInterval))
	}
	if cfg.MinPointGap < MinMinPointGap || cfg.MinPointGap > MaxMinPointGap {
		errs = append(errs, fmt.Errorf("%s: the gap must be between %s and %s", gapName, MinMinPointGap, MaxMinPointGap))
	}
	return errs
}

// cleanList trims each item and drops the empty ones.
func cleanList(in []string) []string {
	var out []string
	for _, s := range in {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// parseLevel accepts the level names of the add-on options and of slog.
func parseLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	}
	return slog.LevelInfo, errors.New("use debug, info, warning or error")
}
