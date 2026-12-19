package cli_test

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/omnismith-apps/go-kit/omni/omnitest"

	"github.com/omnismith-apps/ha-bridge/internal/cli"
	"github.com/omnismith-apps/ha-bridge/internal/hass/hasstest"
)

func run(args ...string) (code int, stdout, stderr string) {
	var out, errb bytes.Buffer
	code = cli.Run(context.Background(), args, &out, &errb, func(string) string { return "" })
	return code, out.String(), errb.String()
}

// runAgainst runs a command with the connection settings of a fake Omnismith server.
func runAgainst(srv *omnitest.Server, args ...string) (code int, stdout, stderr string) {
	env := map[string]string{
		"OMNISMITH_BASE_URL":     srv.URL,
		"OMNISMITH_ACCESS_TOKEN": omnitest.Token,
		"OMNISMITH_PROJECT_ID":   omnitest.ProjectID,
	}
	var out, errb bytes.Buffer
	code = cli.Run(context.Background(), args, &out, &errb, func(k string) string { return env[k] })
	return code, out.String(), errb.String()
}

func TestCLI_Version(t *testing.T) {
	code, out, _ := run("version")
	if code != 0 {
		t.Fatalf("exit code = %d", code)
	}
	if out != "ha-bridge dev\n" {
		t.Errorf("stdout = %q", out)
	}
}

func TestCLI_UnknownCommand(t *testing.T) {
	code, out, errb := run("frobnicate")
	if code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
	if out != "" {
		t.Errorf("stdout = %q, want empty", out)
	}
	if !strings.Contains(errb, "usage:") || !strings.Contains(errb, "frobnicate") {
		t.Errorf("stderr = %q", errb)
	}
}

func TestCLI_NoCommandPrintsUsage(t *testing.T) {
	code, _, errb := run()
	if code != 2 || !strings.Contains(errb, "usage:") {
		t.Fatalf("exit code = %d, stderr = %q", code, errb)
	}
}

func TestCLI_SchemaPlanOnEmptyProjectExitsTwo(t *testing.T) {
	srv := omnitest.New()
	defer srv.Close()
	code, out, errb := runAgainst(srv, "schema", "plan")
	if code != 2 {
		t.Fatalf("exit code = %d\n%s%s", code, out, errb)
	}
	for _, want := range []string{"+ template ha_site", "+ template ha_device", "+ template ha_entity", "+ attribute ha_value (metric)"} {
		if !strings.Contains(out, want) {
			t.Errorf("plan lacks %q:\n%s", want, out)
		}
	}
	for _, r := range srv.Requests() {
		if r.Method != http.MethodGet {
			t.Errorf("schema plan wrote: %s %s", r.Method, r.Path)
		}
	}
}

func TestCLI_SchemaApplyThenPlanExitsZero(t *testing.T) {
	srv := omnitest.New()
	defer srv.Close()
	if code, out, errb := runAgainst(srv, "schema", "apply"); code != 0 {
		t.Fatalf("apply: exit code = %d\n%s%s", code, out, errb)
	}
	code, out, errb := runAgainst(srv, "schema", "plan")
	if code != 0 || out != "no changes\n" {
		t.Fatalf("plan after apply: exit code = %d\n%s%s", code, out, errb)
	}
	if got := len(srv.Templates()); got != 3 {
		t.Errorf("templates = %d, want 3", got)
	}
	if got := len(srv.Attributes()); got != 20 {
		t.Errorf("attributes = %d, want 20", got)
	}
	target, display := srv.AttributeReference("ha_device")
	if target != "ha_device" || display != "ha_name" {
		t.Errorf("ha_device reference = %q %q", target, display)
	}
	// A second apply changes nothing.
	srv.ResetRequests()
	if code, out, errb := runAgainst(srv, "schema", "apply"); code != 0 {
		t.Fatalf("second apply: exit code = %d\n%s%s", code, out, errb)
	}
	for _, r := range srv.Requests() {
		if r.Method != http.MethodGet {
			t.Errorf("second apply wrote: %s %s", r.Method, r.Path)
		}
	}
}

func TestCLI_SchemaConflictExitsOneAndWritesNothing(t *testing.T) {
	srv := omnitest.New()
	defer srv.Close()
	srv.AddAttribute("ha_name", "number")
	for _, sub := range []string{"plan", "apply"} {
		srv.ResetRequests()
		code, out, errb := runAgainst(srv, "schema", sub)
		if code != 1 {
			t.Fatalf("%s: exit code = %d\n%s%s", sub, code, out, errb)
		}
		for _, r := range srv.Requests() {
			if r.Method != http.MethodGet {
				t.Errorf("%s wrote: %s %s", sub, r.Method, r.Path)
			}
		}
	}
}

func TestCLI_SchemaNeedsPlanOrApply(t *testing.T) {
	code, _, errb := run("schema")
	if code != 2 || !strings.Contains(errb, "plan or apply") {
		t.Fatalf("exit code = %d, stderr = %q", code, errb)
	}
}

func TestCLI_SchemaWithoutSettingsNamesTheVariable(t *testing.T) {
	code, _, errb := run("schema", "plan")
	if code != 1 || !strings.Contains(errb, "OMNISMITH_ACCESS_TOKEN") {
		t.Fatalf("exit code = %d, stderr = %q", code, errb)
	}
}

// The User-Agent names this application, not the library.
func TestCLI_UserAgentNamesTheApplication(t *testing.T) {
	srv := omnitest.New()
	defer srv.Close()
	var agents []string
	srv.Before = func(r *http.Request) { agents = append(agents, r.Header.Get("User-Agent")) }
	runAgainst(srv, "schema", "plan")
	if len(agents) == 0 {
		t.Fatal("no request reached the fake server")
	}
	for _, ua := range agents {
		if ua != "ha-bridge/dev" {
			t.Fatalf("User-Agent = %q, want ha-bridge/dev", ua)
		}
	}
}

const haToken = "ha-test-token"

type fixture struct {
	ha   *hasstest.Server
	omni *omnitest.Server
	env  map[string]string
	data string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{data: t.TempDir()}
	f.ha = hasstest.New(hasstest.LoadSnapshot(t, "../../testdata/snapshot.json"), haToken)
	t.Cleanup(f.ha.Close)
	f.omni = omnitest.New()
	t.Cleanup(f.omni.Close)
	f.env = map[string]string{
		"OMNISMITH_BASE_URL":     f.omni.URL,
		"OMNISMITH_ACCESS_TOKEN": omnitest.Token,
		"OMNISMITH_PROJECT_ID":   omnitest.ProjectID,
		"HA_URL":                 f.ha.URL,
		"HA_TOKEN":               haToken,
		"HA_BRIDGE_DATA_DIR":     f.data,
	}
	return f
}

func (f *fixture) run(ctx context.Context, args ...string) (code int, stdout, stderr string) {
	var out, errb bytes.Buffer
	code = cli.Run(ctx, args, &out, &errb, func(k string) string { return f.env[k] })
	return code, out.String(), errb.String()
}

func TestCLI_RunDryRunWritesNothing(t *testing.T) {
	f := newFixture(t)
	code, out, errb := f.run(context.Background(), "run", "--dry-run")
	if code != 0 {
		t.Fatalf("exit code = %d\n%s%s", code, out, errb)
	}
	for _, r := range f.omni.Requests() {
		if r.Method != http.MethodGet {
			t.Errorf("dry run wrote: %s %s", r.Method, r.Path)
		}
	}
	if len(f.omni.Entities()) != 0 {
		t.Error("dry run created records")
	}
	for _, want := range []string{"ha_site ", "Test Home", "ha_device ", "Kitchen Climate", "ha_entity ", "Kitchen Temperature", "selected entities: 13", "metric points per month"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	for _, bad := range []string{"person.", "Resident One", "Phone One", "latitude"} {
		if strings.Contains(out, bad) {
			t.Errorf("output contains %q", bad)
		}
	}
	entries, _ := os.ReadDir(f.data)
	if len(entries) != 0 {
		t.Errorf("dry run made files in the data folder: %v", entries)
	}
}

func TestCLI_RunDryRunNeedsNoOmnismithSettings(t *testing.T) {
	f := newFixture(t)
	delete(f.env, "OMNISMITH_ACCESS_TOKEN")
	delete(f.env, "OMNISMITH_PROJECT_ID")
	delete(f.env, "OMNISMITH_BASE_URL")
	code, out, errb := f.run(context.Background(), "run", "--dry-run")
	if code != 0 || !strings.Contains(out, "selected entities: 13") {
		t.Fatalf("exit code = %d\n%s%s", code, out, errb)
	}
	if got := len(f.omni.Requests()); got != 0 {
		t.Errorf("a dry run sent %d requests to Omnismith", got)
	}
	// The real run still needs them.
	code, _, errb = f.run(context.Background(), "run")
	if code != 1 || !strings.Contains(errb, "OMNISMITH_ACCESS_TOKEN") {
		t.Fatalf("exit code = %d, stderr = %q", code, errb)
	}
}

func TestCLI_RunNeedsHomeAssistantSettings(t *testing.T) {
	f := newFixture(t)
	delete(f.env, "HA_URL")
	delete(f.env, "HA_TOKEN")
	code, _, errb := f.run(context.Background(), "run")
	if code != 1 || !strings.Contains(errb, "HA_URL") || !strings.Contains(errb, "HA_TOKEN") {
		t.Fatalf("exit code = %d, stderr = %q", code, errb)
	}
	if strings.Contains(errb, omnitest.Token) {
		t.Error("an error message must not print a token")
	}
}

func TestCLI_RunRejectsABadPattern(t *testing.T) {
	f := newFixture(t)
	f.env["HA_BRIDGE_EXCLUDE"] = "sensor.[bad"
	code, _, errb := f.run(context.Background(), "run", "--dry-run")
	if code != 1 || !strings.Contains(errb, "sensor.[bad") {
		t.Fatalf("exit code = %d, stderr = %q", code, errb)
	}
}

func TestCLI_RunRejectsUnknownFlags(t *testing.T) {
	f := newFixture(t)
	if code, _, errb := f.run(context.Background(), "run", "--frobnicate"); code != 2 || !strings.Contains(errb, "usage:") {
		t.Fatalf("exit code = %d, stderr = %q", code, errb)
	}
	if code, _, _ := f.run(context.Background(), "run", "extra"); code != 2 {
		t.Fatalf("exit code = %d", code)
	}
}

func TestCLI_RunStopsOnASchemaConflict(t *testing.T) {
	f := newFixture(t)
	f.omni.AddAttribute("ha_name", "number")
	code, _, errb := f.run(context.Background(), "run")
	if code != 1 || !strings.Contains(errb, "ha_name") {
		t.Fatalf("exit code = %d, stderr = %q", code, errb)
	}
	for _, r := range f.omni.Requests() {
		if r.Method != http.MethodGet {
			t.Errorf("a conflict must stop before any write: %s %s", r.Method, r.Path)
		}
	}
}

func TestCLI_RunStopsOnAnInvalidOmnismithToken(t *testing.T) {
	f := newFixture(t)
	f.env["OMNISMITH_ACCESS_TOKEN"] = "wrong"
	code, _, errb := f.run(context.Background(), "run")
	if code != 1 || !strings.Contains(errb, "OMNISMITH_ACCESS_TOKEN") {
		t.Fatalf("exit code = %d, stderr = %q", code, errb)
	}
}

func TestCLI_RunStopsOnAnInvalidHomeAssistantToken(t *testing.T) {
	f := newFixture(t)
	f.env["HA_TOKEN"] = "wrong"
	code, _, errb := f.run(context.Background(), "run")
	if code != 1 || !strings.Contains(errb, "HA_TOKEN") {
		t.Fatalf("exit code = %d, stderr = %q", code, errb)
	}
}

func TestCLI_RunAppliesTheSchemaAndSendsTheSite(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	go func() {
		code, _, _ := f.run(ctx, "run")
		done <- code
	}()
	deadline := time.Now().Add(15 * time.Second)
	for len(f.omni.Entities()) != 19 {
		if time.Now().After(deadline) {
			t.Fatalf("records in Omnismith = %d, want 19", len(f.omni.Entities()))
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := len(f.omni.Templates()); got != 3 {
		t.Errorf("templates = %d, want 3: run applies the schema", got)
	}
	site, err := os.ReadFile(filepath.Join(f.data, "site_id"))
	if err != nil {
		t.Fatalf("the site id file: %v", err)
	}
	var siteRecord bool
	for _, e := range f.omni.Entities() {
		if e.TemplateSlug == "ha_site" && e.ExternalKey == strings.TrimSpace(string(site)) {
			siteRecord = true
		}
	}
	if !siteRecord {
		t.Error("the site record must have the site id as key")
	}
	if _, err := os.Stat(filepath.Join(f.data, "queue.db")); err != nil {
		t.Errorf("the queue file: %v", err)
	}
	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Errorf("exit code after a stop = %d, want 0", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not stop")
	}
}

func TestCLI_RunRetriesTheSchemaCheckWhenOmnismithIsUnreachable(t *testing.T) {
	f := newFixture(t)
	cli.SetSchemaRetry(10 * time.Millisecond)
	defer cli.SetSchemaRetry(0)
	// The first discovery reads fail. The client retries three times, so six faults make two failed attempts of the loop.
	f.omni.FailNext(omnitest.Fault{Method: "GET", PathPrefix: "/discovery/project-schema", Status: 503, Times: 8})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	go func() {
		code, _, _ := f.run(ctx, "run")
		done <- code
	}()
	deadline := time.Now().Add(30 * time.Second)
	for len(f.omni.Templates()) != 3 {
		if time.Now().After(deadline) {
			t.Fatal("run did not apply the schema after the outage")
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
}
