package spool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// Retry submits a fresh copy of the completed job and returns its inbox name.
// The original project and its outbox entry are only read.
func Retry(ctx context.Context, root, id string) (string, error) {
	if !validJobID(id) {
		return "", fmt.Errorf("invalid job ID %q", id)
	}
	l := layoutAt(root)
	complete, err := l.completionPublished(id)
	if err != nil {
		return "", err
	}
	if !complete {
		return "", fmt.Errorf("job %q has no completed entry in outbox/", id)
	}
	source := filepath.Join(l.processing, id)
	var sourceInfo os.FileInfo
	for _, dir := range []string{l.inbox, l.processing, source} {
		info, err := os.Lstat(dir)
		if err != nil {
			return "", err
		}
		if !info.IsDir() {
			return "", fmt.Errorf("%s is not a directory", dir)
		}
		sourceInfo = info
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	stage, err := os.MkdirTemp(root, ".retry-")
	if err != nil {
		return "", err
	}
	defer cleanRetryStage(stage)
	copyPath := filepath.Join(stage, "project")
	if err := copyProjectDir(ctx, source, copyPath, sourceInfo.Mode(), true); err != nil {
		return "", fmt.Errorf("copy job %q: %w", id, err)
	}
	if err := syncDir(stage); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	name := strings.TrimPrefix(filepath.Base(stage), ".")
	if err := renameNoReplace(copyPath, filepath.Join(l.inbox, name)); err != nil {
		return "", fmt.Errorf("publish retry to inbox/%s: %w", name, err)
	}
	if err := errors.Join(syncDir(l.inbox), syncDir(stage)); err != nil {
		return "", fmt.Errorf("retry is visible at inbox/%s but durability could not be confirmed: %w", name, err)
	}
	return name, nil
}

func copyProjectDir(ctx context.Context, source, dest string, mode fs.FileMode, top bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Mkdir(dest, 0700); err != nil {
		return err
	}
	entries, err := os.ReadDir(source)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if top && entry.Name() == metadataDir {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		from, to := filepath.Join(source, entry.Name()), filepath.Join(dest, entry.Name())
		switch mode := info.Mode(); {
		case mode.IsDir():
			err = copyProjectDir(ctx, from, to, mode, false)
		case mode.IsRegular():
			err = copyProjectFile(ctx, from, to, mode)
		case mode&os.ModeSymlink != 0:
			var target string
			target, err = os.Readlink(from)
			if err == nil {
				err = os.Symlink(target, to)
			}
		default:
			err = fmt.Errorf("unsupported file type at %s", from)
		}
		if err != nil {
			return err
		}
	}
	dir, err := os.Open(dest)
	if err != nil {
		return err
	}
	return finishCopy(dir, mode)
}

func copyProjectFile(ctx context.Context, source, dest string, mode fs.FileMode) error {
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, retryReader{ctx: ctx, in: in}); err != nil {
		return errors.Join(err, out.Close())
	}
	return finishCopy(out, mode)
}

func finishCopy(f *os.File, mode fs.FileMode) error {
	if err := f.Chmod(mode.Perm()); err != nil {
		return errors.Join(err, f.Close())
	}
	return errors.Join(f.Sync(), f.Close())
}

type retryReader struct {
	ctx context.Context
	in  io.Reader
}

func (r retryReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.in.Read(p)
}

func cleanRetryStage(stage string) {
	// Nested copies may already have the source's read-only permissions.
	// WalkDir does not follow symlinks, so only staged directories are chmodded.
	_ = filepath.WalkDir(stage, func(path string, entry fs.DirEntry, err error) error {
		if err == nil && entry.IsDir() {
			return os.Chmod(path, 0700)
		}
		return err
	})
	_ = os.RemoveAll(stage)
}
