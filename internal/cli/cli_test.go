package cli_test

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/omnismith-apps/go-kit/omni/omnitest"

	"github.com/omnismith-apps/ha-bridge/internal/cli"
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
