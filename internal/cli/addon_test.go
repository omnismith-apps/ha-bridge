package cli_test

import (
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/omnismith-apps/ha-bridge/internal/config"
)

// repoFile reads a file of the repository.
func repoFile(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", path)) //nolint:gosec // a file of this repository
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

type addonConfig struct {
	Name            string         `yaml:"name"`
	Version         string         `yaml:"version"`
	Slug            string         `yaml:"slug"`
	Description     string         `yaml:"description"`
	URL             string         `yaml:"url"`
	Arch            []string       `yaml:"arch"`
	Image           string         `yaml:"image"`
	Init            bool           `yaml:"init"`
	Startup         string         `yaml:"startup"`
	Boot            string         `yaml:"boot"`
	HomeassistantAP bool           `yaml:"homeassistant_api"`
	Map             []addonMap     `yaml:"map"`
	Options         map[string]any `yaml:"options"`
	Schema          map[string]any `yaml:"schema"`
}

type addonMap struct {
	Type     string `yaml:"type"`
	ReadOnly bool   `yaml:"read_only"`
	Path     string `yaml:"path"`
}

func loadAddon(t *testing.T) addonConfig {
	t.Helper()
	var c addonConfig
	if err := yaml.Unmarshal(repoFile(t, "ha_bridge/config.yaml"), &c); err != nil {
		t.Fatal(err)
	}
	return c
}

func keysOf(m map[string]any) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// probes gives, for each option, a value that is not the default and the check that the loader read it.
var probes = map[string]struct {
	json  string
	check func(config.Config) bool
}{
	"omnismith_token": {`"token-probe"`, func(c config.Config) bool { return c.OmniToken == "token-probe" }},
	"project_id":      {`"project-probe"`, func(c config.Config) bool { return c.ProjectID == "project-probe" }},
	"base_url":        {`"https://api.example.test/v1"`, func(c config.Config) bool { return c.BaseURL == "https://api.example.test/v1" }},
	"site_name":       {`"Name probe"`, func(c config.Config) bool { return c.SiteName == "Name probe" }},
	"include":         {`["sensor.probe*"]`, func(c config.Config) bool { return slices.Equal(c.Include, []string{"sensor.probe*"}) }},
	"exclude":         {`["switch.probe*"]`, func(c config.Config) bool { return slices.Equal(c.Exclude, []string{"switch.probe*"}) }},
	"sample_interval": {`120`, func(c config.Config) bool { return c.SampleInterval == 2*time.Minute }},
	"flush_interval":  {`30`, func(c config.Config) bool { return c.FlushInterval == 30*time.Second }},
	"min_point_gap":   {`30`, func(c config.Config) bool { return c.MinPointGap == 30*time.Second }},
	"log_level":       {`"error"`, func(c config.Config) bool { return c.LogLevel == slog.LevelError }},
}

func TestAddonConfig_OptionsMatchLoader(t *testing.T) {
	c := loadAddon(t)

	if !regexp.MustCompile(`^\d+\.\d+\.\d+$`).MatchString(c.Version) {
		t.Errorf("version = %q, want major.minor.patch", c.Version)
	}
	if !slices.Equal(c.Arch, []string{"amd64", "aarch64"}) {
		t.Errorf("arch = %v", c.Arch)
	}
	if c.Image != "ghcr.io/omnismith-apps/ha-bridge-{arch}" || c.Slug != "ha_bridge" || c.Name != "Omnismith Bridge" {
		t.Errorf("name, slug or image: %q %q %q", c.Name, c.Slug, c.Image)
	}
	if c.Init || c.Startup != "application" || c.Boot != "auto" || !c.HomeassistantAP {
		t.Errorf("run settings: init %v, startup %q, boot %q, homeassistant_api %v", c.Init, c.Startup, c.Boot, c.HomeassistantAP)
	}
	if len(c.Map) != 1 || c.Map[0] != (addonMap{Type: "homeassistant_config", ReadOnly: true, Path: "/homeassistant"}) {
		t.Errorf("map = %+v: the add-on reads the Home Assistant folder and never writes it", c.Map)
	}

	// Every option and every schema key is a key that the loader reads.
	allKeys := map[string]bool{}
	for _, k := range keysOf(c.Options) {
		allKeys[k] = true
	}
	for _, k := range keysOf(c.Schema) {
		allKeys[k] = true
	}
	for k := range allKeys {
		p, ok := probes[k]
		if !ok {
			t.Errorf("the key %q of config.yaml has no probe: the loader does not read it", k)
			continue
		}
		cfg := loadWith(t, k, p.json)
		if !p.check(cfg) {
			t.Errorf("the loader ignores the key %q: %+v", k, cfg)
		}
	}
	for k := range probes {
		if _, ok := c.Schema[k]; !ok {
			t.Errorf("the option %q that the loader reads has no entry in the schema", k)
		}
	}

	// The token and the project id have no default. The user must fill them.
	for _, k := range []string{"omnismith_token", "project_id"} {
		if _, ok := c.Options[k]; ok {
			t.Errorf("option %q must have no default", k)
		}
	}
	if c.Schema["omnismith_token"] != "password" || c.Schema["project_id"] != "str" {
		t.Errorf("schema types of the token and the project: %v %v", c.Schema["omnismith_token"], c.Schema["project_id"])
	}

	// The defaults of the options are the defaults of the loader.
	cfg := loadWithOptions(t, c.Options)
	if cfg.BaseURL != config.DefaultBaseURL || cfg.SampleInterval != config.DefaultSampleInterval ||
		cfg.FlushInterval != config.DefaultFlushInterval || cfg.MinPointGap != config.DefaultMinPointGap || cfg.LogLevel != slog.LevelInfo ||
		cfg.SiteName != "" || len(cfg.Include) != 0 || len(cfg.Exclude) != 0 {
		t.Errorf("the defaults of config.yaml differ from the defaults of the loader: %+v", cfg)
	}
}

// The ranges in the schema are the ranges that the loader enforces.
func TestAddonConfig_RangesMatchLoader(t *testing.T) {
	c := loadAddon(t)
	if c.Schema["sample_interval"] != "int(60,3600)" || c.Schema["flush_interval"] != "int(10,600)" {
		t.Errorf("intervals: %v %v", c.Schema["sample_interval"], c.Schema["flush_interval"])
	}
	if int(config.MinSampleInterval.Seconds()) != 60 || int(config.MaxSampleInterval.Seconds()) != 3600 ||
		int(config.MinFlushInterval.Seconds()) != 10 || int(config.MaxFlushInterval.Seconds()) != 600 {
		t.Error("the limits of the loader changed: update config.yaml")
	}
	if c.Schema["min_point_gap"] != "int(0,600)" || c.Options["min_point_gap"] != 10 {
		t.Errorf("min_point_gap: schema %v, default %v", c.Schema["min_point_gap"], c.Options["min_point_gap"])
	}
	if int(config.MinMinPointGap.Seconds()) != 0 || int(config.MaxMinPointGap.Seconds()) != 600 || config.DefaultMinPointGap != 10*time.Second {
		t.Error("the limits of min_point_gap changed: update config.yaml")
	}
	if c.Schema["log_level"] != "list(debug|info|warning|error)" {
		t.Errorf("log_level = %v", c.Schema["log_level"])
	}
}

func TestAddonTranslations_CoverEveryOption(t *testing.T) {
	var tr struct {
		Configuration map[string]struct {
			Name        string `yaml:"name"`
			Description string `yaml:"description"`
		} `yaml:"configuration"`
	}
	if err := yaml.Unmarshal(repoFile(t, "ha_bridge/translations/en.yaml"), &tr); err != nil {
		t.Fatal(err)
	}
	c := loadAddon(t)
	for _, k := range keysOf(c.Schema) {
		e, ok := tr.Configuration[k]
		if !ok || e.Name == "" || e.Description == "" {
			t.Errorf("the translation of %q is incomplete: %+v", k, e)
		}
	}
	for k := range tr.Configuration {
		if _, ok := c.Schema[k]; !ok {
			t.Errorf("the translation names %q, which is not an option", k)
		}
	}
}

func TestAddonFiles(t *testing.T) {
	c := loadAddon(t)
	var repo struct {
		Name       string `yaml:"name"`
		URL        string `yaml:"url"`
		Maintainer string `yaml:"maintainer"`
	}
	if err := yaml.Unmarshal(repoFile(t, "repository.yaml"), &repo); err != nil {
		t.Fatal(err)
	}
	if repo.Name != "Omnismith add-ons" || repo.URL != "https://github.com/omnismith-apps/ha-bridge" || repo.Maintainer != "omnismith-apps" {
		t.Errorf("repository.yaml = %+v", repo)
	}
	if c.URL != repo.URL {
		t.Errorf("add-on url %q differs from the repository url %q", c.URL, repo.URL)
	}
	if !strings.Contains(string(repoFile(t, "ha_bridge/CHANGELOG.md")), "## "+c.Version) {
		t.Errorf("CHANGELOG.md has no entry for version %s", c.Version)
	}
	docker := string(repoFile(t, "ha_bridge/Dockerfile"))
	for _, want := range []string{"ARG BUILD_ARCH", "FROM alpine:3.21", "ca-certificates", "tzdata", "COPY ha-bridge /usr/bin/ha-bridge",
		`ENTRYPOINT ["/usr/bin/ha-bridge", "run"]`, "io.hass.type", "io.hass.arch", "io.hass.version"} {
		if !strings.Contains(docker, want) {
			t.Errorf("Dockerfile lacks %q", want)
		}
	}
	if !strings.Contains(docker, `org.opencontainers.image.source="https://github.com/omnismith-apps/ha-bridge"`) {
		t.Error("the Dockerfile must name the source repository, so that GHCR links the package to it")
	}
	// The queue file holds private data. The default data folder of the standalone mode must stay out of git.
	if !slices.Contains(strings.Split(string(repoFile(t, ".gitignore")), "\n"), "/data/") {
		t.Error(".gitignore must ignore /data/")
	}
	docs := string(repoFile(t, "ha_bridge/DOCS.md"))
	for _, k := range keysOf(c.Schema) {
		if !strings.Contains(docs, "`"+k+"`") {
			t.Errorf("DOCS.md does not describe the option %q", k)
		}
	}
	if !strings.Contains(docs, "no change within") || !strings.Contains(docs, "ha_last_seen_at") {
		t.Error("DOCS.md must explain the offline alert")
	}
}

// loadWith loads an options file with a token, a project id and one more key.
func loadWith(t *testing.T, key, rawJSON string) config.Config {
	t.Helper()
	body := `{"omnismith_token": "t", "project_id": "p", "` + key + `": ` + rawJSON + `}`
	return load(t, []byte(body))
}

// loadWithOptions loads the options of config.yaml with a token and a project id added.
func loadWithOptions(t *testing.T, options map[string]any) config.Config {
	t.Helper()
	doc := map[string]any{"omnismith_token": "t", "project_id": "p"}
	for k, v := range options {
		doc[k] = v
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return load(t, raw)
}

func load(t *testing.T, body []byte) config.Config {
	t.Helper()
	path := filepath.Join(t.TempDir(), "options.json")
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadAddon(path, func(string) string { return "" })
	if err != nil {
		t.Fatalf("%s: %v", body, err)
	}
	return cfg
}
