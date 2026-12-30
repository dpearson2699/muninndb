package main

import (
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble"
	muninn "github.com/scrypster/muninndb"
	"github.com/scrypster/muninndb/internal/v2/prefix"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func dreamCLI(dir string, args ...string) (stdout, stderr string, code int) {
	oldExit := osExit
	defer func() { osExit = oldExit }()
	osExit = func(c int) { code = c }
	stderr = captureStderr(func() {
		stdout = captureStdout(func() {
			runDream(append([]string{"--data-dir", dir}, args...))
		})
	})
	return
}

func TestDreamRejectsAmbiguousArgumentsBeforeOpen(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, args := range [][]string{
		{"--force", "true", "--scope", "chosen", "--dry-run"},
		{"--scope="},
		{"--scope", " "},
		{"--scope", "--dry-run"},
		{"--data-dir", "--dry-run"},
		{"--data-dir", " "},
	} {
		dir := filepath.Join(t.TempDir(), "missing")
		_, stderr, code := dreamCLI(dir, args...)
		if code == 0 || stderr == "" {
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
	_, _, code := dreamCLI(dir, "--dry-run")
	assert.NoDirExists(t, dir)
	require.NotZero(t, code)
}

func TestDreamPreviewDoesNotMigrateLegacy(t *testing.T) {
	dir := t.TempDir()
	legacy, err := pebble.Open(filepath.Join(dir, "pebble"), nil)
	require.NoError(t, err)
	require.NoError(t, legacy.Close())
	before := dreamFiles(t, dir)
	_, _, code := dreamCLI(dir, "--dry-run")
	require.Equal(t, before, dreamFiles(t, dir))
	require.NotZero(t, code)
}

func TestDreamScopedPreviewLeavesDatabaseUnchanged(t *testing.T) {
	dir := t.TempDir()
	db, err := muninn.Open(dir)
	require.NoError(t, err)
	for _, vault := range []string{"chosen", "other"} {
		_, err := db.Remember(t.Context(), vault, "orchard", "The orchard opens in May.")
		require.NoError(t, err)
	}
	require.NoError(t, db.Close())

	before := dreamFiles(t, dir)
	stdout, stderr, code := dreamCLI(dir, "--scope", "chosen", "--dry-run")
	require.Zero(t, code, stderr)
	require.Contains(t, stdout, "[DRY RUN]")
	require.Contains(t, stdout, "chosen")
	require.Contains(t, stdout, "scanned 1 engrams")
	require.NotContains(t, stdout, "other")
	require.Equal(t, before, dreamFiles(t, dir))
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
		stdout, stderr, code := dreamCLI(dir, args...)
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
