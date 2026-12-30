//go:build !integration

package main

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestMain installs the hermetic guard (hermetic_test.go) before any test in
// the package runs, and fails the run if any test tried to dial a default
// daemon port or a non-loopback host. The integration build has its own
// TestMain (integration_test.go), which installs the same guard.
func TestMain(m *testing.M) {
	os.Exit(runHermetic(m))
}

func TestDreamDoesNotDispatchDaemon(t *testing.T) {
	if os.Getenv("MUNINN_TEST_DREAM_DISPATCH") == "1" {
		os.Args = []string{"muninn", "dream", "--scope", "--daemon", "--dry-run"}
		main()
		return
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDreamDoesNotDispatchDaemon$")
	cmd.Dir = t.TempDir()
	cmd.Env = []string{
		"MUNINN_TEST_DREAM_DISPATCH=1",
		"MUNINN_BACKUP_INTERVAL=invalid",
		"HOME=" + t.TempDir(),
		"TMPDIR=" + t.TempDir(),
	}
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	require.Equal(t, 2, exit.ExitCode(), "%s", output)
	require.Contains(t, string(output), "scope")
	entries, err := os.ReadDir(cmd.Dir)
	require.NoError(t, err)
	require.Empty(t, entries)
}
