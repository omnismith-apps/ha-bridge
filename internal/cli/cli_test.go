package cli_test

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/omnismith-apps/ha-bridge/internal/cli"
)

func run(args ...string) (code int, stdout, stderr string) {
	var out, errb bytes.Buffer
	code = cli.Run(context.Background(), args, &out, &errb, func(string) string { return "" })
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
