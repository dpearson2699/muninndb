package backup

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/cockroachdb/pebble"
)

func CreateOutputDir(path string) error {
	if err := os.MkdirAll(filepath.Dir(filepath.Clean(path)), 0700); err != nil {
		return err
	}
	return os.Mkdir(path, 0700)
}

func VerifyCheckpoint(checkpointDir string) error {
	verifyDB, err := pebble.Open(checkpointDir, &pebble.Options{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("open checkpoint: %w", err)
	}
	defer verifyDB.Close()

	iter, err := verifyDB.NewIter(nil)
	if err != nil {
		return fmt.Errorf("create iterator: %w", err)
	}
	defer iter.Close()

	const maxScan = 10
	n := 0
	for iter.First(); iter.Valid() && n < maxScan; iter.Next() {
		n++
	}
	if err := iter.Error(); err != nil {
		return fmt.Errorf("scan keys: %w", err)
	}
	return nil
}
