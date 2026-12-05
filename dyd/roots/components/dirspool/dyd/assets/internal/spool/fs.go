package spool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
)

// ensureDir creates one directory and makes its entry durable before returning.
func ensureDir(path string) error {
	if err := os.Mkdir(path, 0755); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("%s is not a directory", path)
		}
	}
	return syncDir(filepath.Dir(path))
}

func syncDir(path string) error { return syncPath(path) }

func syncPath(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// A rename preserves the existing inodes but does not flush their data.
// Keep the same durability and tree restrictions as a staged copy.
func syncProject(ctx context.Context, root string) error {
	mount, err := mountIdentity(filepath.Dir(root))
	if err != nil {
		return err
	}
	return filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		switch mode := entry.Type(); {
		case mode&os.ModeSymlink != 0:
			return nil
		case mode.IsDir(), mode.IsRegular():
			if err := checkMount(path, mount); err != nil {
				return err
			}
			return syncPath(path)
		default:
			return fmt.Errorf("unsupported file type at %s", path)
		}
	})
}

const jsonTempPrefix = ".write-"

func writeJSON(path string, value any) error {
	return commitJSON(path, value, os.Rename)
}

func commitJSON(path string, value any, rename func(string, string) error) error {
	return commitFile(path, rename, func(out io.Writer) error {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(value)
	})
}

func commitFile(path string, rename func(string, string) error, write func(io.Writer) error) error {
	parent := filepath.Dir(path)
	tmp, err := os.CreateTemp(parent, jsonTempPrefix+"*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	err = write(tmp)
	if err == nil {
		err = tmp.Sync()
	}
	if err := errors.Join(err, tmp.Close()); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := rename(tmp.Name(), path); err != nil {
		return err
	}
	return syncDir(parent)
}

func readJSON(path string, out any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	return nil
}

// existingDir distinguishes a missing directory from an unexpected entry
// without following a symlink at the directory itself.
func existingDir(path string) (bool, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.IsDir() {
		return false, fmt.Errorf("%s is not a directory", path)
	}
	return true, nil
}

func entryExists(path string) (bool, error) {
	_, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}
