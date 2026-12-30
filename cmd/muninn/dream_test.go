package main

import (
	"crypto/sha256"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble"
	muninn "github.com/scrypster/muninndb"
	"github.com/scrypster/muninndb/internal/v2/prefix"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func dreamCLI(t *testing.T, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	oldArgs, oldExit := os.Args, osExit
	defer func() { os.Args, osExit = oldArgs, oldExit }()
	os.Args = append([]string{"muninn", "dream"}, args...)
	osExit = func(c int) { code = c }
	stderr = captureStderr(func() {
		stdout = captureStdout(main)
	})
	return
}

func TestDreamHelp(t *testing.T) {
	t.Chdir(t.TempDir())
	stdout, stderr, code := dreamCLI(t, "--data-dir", "missing", "--help")
	require.Zero(t, code, stderr)
	require.Contains(t, stdout, "muninn dream")
	require.NoDirExists(t, "missing")
}

func TestDreamRejectsAmbiguousArgumentsBeforeOpen(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, args := range [][]string{
		{"--force", "true", "--scope", "chosen", "--dry-run"},
		{"--scope="},
		{"--scope", " "},
		{"--scope", "--dry-run"},
		{"--scope", "--help"},
		{"-scope", "-force"},
		{"--data-dir", "--dry-run"},
		{"-data-dir", "-scope=chosen"},
		{"--data-dir", " "},
	} {
		dir := filepath.Join(t.TempDir(), "missing")
		_, stderr, code := dreamCLI(t, append([]string{"--data-dir", dir}, args...)...)
		if code != 2 || stderr == "" {
			t.Errorf("expected a usage error for %q, got exit %d, stderr %q", args, code, stderr)
		}
		assert.NoDirExists(t, dir, "arguments %q", args)
	}
	entries, err := os.ReadDir(".")
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestDreamPreviewRequiresExistingV2(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing")
	_, _, code := dreamCLI(t, "--data-dir", dir, "--dry-run")
	assert.NoDirExists(t, dir)
	require.NotZero(t, code)
}

func TestDreamPreviewDoesNotMigrateLegacy(t *testing.T) {
	dir := t.TempDir()
	legacy, err := pebble.Open(filepath.Join(dir, "pebble"), nil)
	require.NoError(t, err)
	require.NoError(t, legacy.Close())
	before := dreamFiles(t, dir)
	_, _, code := dreamCLI(t, "--data-dir", dir, "--dry-run")
	require.Equal(t, before, dreamFiles(t, dir))
	require.NotZero(t, code)
}

func TestDreamScopedPreviewLeavesDatabaseUnchanged(t *testing.T) {
	t.Chdir(t.TempDir())
	dir := "-db"
	db, err := muninn.Open(dir)
	require.NoError(t, err)
	for _, vault := range []string{"chosen", "other", "-notes", "help"} {
		_, err := db.Remember(t.Context(), vault, "orchard", "The orchard opens in May.")
		require.NoError(t, err)
	}
	require.NoError(t, db.Close())

	before := dreamFiles(t, dir)
	for _, tc := range []struct {
		args  []string
		vault string
		want  string
	}{
		{[]string{"--data-dir", "./-db", "--scope", "chosen"}, "chosen", "scanned 1 engrams"},
		{[]string{"--data-dir", "./-db", "--scope=-notes"}, "-notes", "scanned 1 engrams"},
		{[]string{"--data-dir", "./-db", "--scope", "help"}, "help", "scanned 1 engrams"},
		{[]string{"--data-dir", "./-db", "--scope", "legal:archive"}, "legal:archive", "0 engrams (protected, skipped)"},
		{[]string{"--data-dir", "./-db", "--scope", "legal/docs"}, "legal/docs", "0 engrams (protected, skipped)"},
		{[]string{"--data-dir=-db", "--scope=chosen"}, "chosen", "scanned 1 engrams"},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			stdout, stderr, code := dreamCLI(t, append(tc.args, "--dry-run")...)
			require.Zero(t, code, stderr)
			require.Contains(t, stdout, "[DRY RUN]")
			require.Contains(t, stdout, tc.vault)
			require.Contains(t, stdout, tc.want)
			require.NotContains(t, stdout, "other")
			require.Equal(t, before, dreamFiles(t, dir))
		})
	}
}

func TestDreamPreviewBackupAndReadOnlyLocks(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	db, err := muninn.Open(dir)
	require.NoError(t, err)
	_, err = db.Remember(t.Context(), "chosen", "orchard", "The orchard opens in May.")
	require.NoError(t, err)
	require.NoError(t, db.Close())

	preview := func(t *testing.T, path string) {
		t.Helper()
		before := dreamFiles(t, path)
		stdout, stderr, code := dreamCLI(t, "--data-dir", path, "--scope", "chosen", "--dry-run")
		require.Equal(t, before, dreamFiles(t, path))
		require.Zero(t, code, stderr)
		require.Contains(t, stdout, "scanned 1 engrams")
	}
	t.Run("backup", func(t *testing.T) {
		snapshot := filepath.Join(t.TempDir(), "snapshot")
		oldExit := osExit
		defer func() { osExit = oldExit }()
		osExit = func(code int) { t.Fatalf("backup exited with %d", code) }
		runBackup([]string{"--data-dir", dir, "--output", snapshot})
		preview(t, snapshot)
	})
	t.Run("read-only locks", func(t *testing.T) {
		require.NoError(t, os.Chmod(filepath.Join(dir, ".muninn-data.lock"), 0400))
		require.NoError(t, os.Chmod(filepath.Join(dir, "pebble-v2", "LOCK"), 0400))
		preview(t, dir)
	})
}

func TestDreamReportsVaultFailureAndReleasesLock(t *testing.T) {
	dir := t.TempDir()
	db, err := muninn.Open(dir)
	require.NoError(t, err)
	_, err = db.Remember(t.Context(), "chosen", "orchard", "The orchard opens in May.")
	require.NoError(t, err)
	require.NoError(t, db.Close())

	raw, err := pebble.Open(filepath.Join(dir, "pebble-v2"), nil)
	require.NoError(t, err)
	it, err := raw.NewIter(nil)
	require.NoError(t, err)
	for valid := it.First(); valid; valid = it.Next() {
		if _, _, err := prefix.ParseHeaderV2Key(it.Key()); err == nil {
			require.NoError(t, raw.Set(it.Key(), []byte("invalid"), pebble.Sync))
			break
		}
	}
	require.NoError(t, it.Close())
	require.NoError(t, raw.Close())

	for _, args := range [][]string{{"--dry-run"}, {}} {
		stdout, stderr, code := dreamCLI(t, append([]string{"--data-dir", dir}, args...)...)
		require.NotZero(t, code)
		require.Contains(t, stderr, "chosen")
		require.Contains(t, stderr, "phase0_orient")
		require.NotContains(t, stdout, "Dream completed")
	}
}

func dreamFiles(t *testing.T, dir string) map[string][sha256.Size]byte {
	t.Helper()
	files := make(map[string][sha256.Size]byte)
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files[path] = sha256.Sum256(data)
		return nil
	})
	require.NoError(t, err)
	return files
}
