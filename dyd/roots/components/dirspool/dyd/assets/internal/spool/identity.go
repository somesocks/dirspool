package spool

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

const workerIDFile = "worker-id"

// loadWorkerID does not initialize worker state. In particular, status can
// inspect a fresh spool without registering a worker or writing anything.
func (l layout) loadWorkerID() (string, error) {
	path := filepath.Join(l.meta, workerIDFile)
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%s is not a regular file", path)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	id := strings.TrimSuffix(string(data), "\n")
	if len(id) < 26 || len(id) > 255 || strings.ContainsFunc(id, func(r rune) bool {
		return !(r >= 'A' && r <= 'Z' || r >= '2' && r <= '7')
	}) {
		return "", fmt.Errorf("invalid worker ID in %s", path)
	}
	return id, nil
}

// initializeWorker is called with the processing lock held. The ID must be
// durable before making any claim in a shared inbox.
func (l layout) initializeWorker() (layout, error) {
	id, err := l.loadWorkerID()
	if err != nil {
		return layout{}, err
	}
	if id == "" {
		id = rand.Text()
		if err := commitFile(filepath.Join(l.meta, workerIDFile), renameNoReplace, func(out io.Writer) error {
			_, err := io.WriteString(out, id+"\n")
			return err
		}); err != nil {
			return layout{}, err
		}
	} else if err := syncDir(l.meta); err != nil {
		// The previous worker may have stopped just after publishing the ID.
		return layout{}, err
	}
	if err := ensureDir(l.outtake); err != nil {
		return layout{}, err
	}
	return l.withWorkerID(id), nil
}
