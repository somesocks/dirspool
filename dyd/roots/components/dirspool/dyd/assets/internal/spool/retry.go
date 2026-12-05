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
	source, complete, err := l.completedProject(id)
	if err != nil {
		return "", err
	}
	if !complete {
		return "", fmt.Errorf("job %q has no completed entry in outbox/", id)
	}
	if exists, err := existingDir(l.inbox); err != nil || !exists {
		return "", errors.Join(errors.New("inbox is unavailable"), err)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	inboxMeta := filepath.Join(l.inbox, metadataDir)
	if err := ensureDir(inboxMeta); err != nil {
		return "", err
	}
	stage, err := os.MkdirTemp(inboxMeta, ".retry-")
	if err != nil {
		return "", err
	}
	defer cleanRetryStage(stage)
	copyPath := filepath.Join(stage, "project")
	if err := copyProject(ctx, source, copyPath, true); err != nil {
		return "", fmt.Errorf("copy job %q: %w", id, err)
	}
	if err := syncDir(stage); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	name := strings.TrimPrefix(filepath.Base(stage), ".")
	dest := filepath.Join(l.inbox, name)
	if present, err := entryExists(dest); err != nil || present {
		if err == nil {
			err = os.ErrExist
		}
		return "", fmt.Errorf("publish retry to inbox/%s: %w", name, err)
	}
	// The generated destination is new. Ordinary rename works on shared
	// mounts and cannot clobber another nonempty project directory.
	if err := os.Rename(copyPath, dest); err != nil {
		return "", fmt.Errorf("publish retry to inbox/%s: %w", name, err)
	}
	if err := errors.Join(syncDir(l.inbox), syncDir(stage)); err != nil {
		return "", fmt.Errorf("retry is visible at inbox/%s but durability could not be confirmed: %w", name, err)
	}
	return name, nil
}

func copyProject(ctx context.Context, source, dest string, omitMetadata bool) error {
	info, err := os.Lstat(source)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a project directory", source)
	}
	mount, err := transferMount(filepath.Dir(source))
	if err != nil {
		return err
	}
	return copyProjectDir(ctx, source, dest, info, omitMetadata, mount)
}

func transferMount(path string) (uint64, error) {
	mount, err := mountIdentity(path)
	if err != nil {
		return 0, &os.PathError{Op: "identify mount", Path: path, Err: err}
	}
	return mount, nil
}

func checkMount(path string, want uint64) error {
	got, err := transferMount(path)
	if err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("cannot transfer across a mount inside a project: %s", path)
	}
	return nil
}

func copyProjectDir(ctx context.Context, source, dest string, info fs.FileInfo, omitMetadata bool, mount uint64) error {
	if err := checkMount(source, mount); err != nil {
		return err
	}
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
		if omitMetadata && entry.Name() == metadataDir {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		from, to := filepath.Join(source, entry.Name()), filepath.Join(dest, entry.Name())
		switch mode := info.Mode(); {
		case mode.IsDir():
			err = copyProjectDir(ctx, from, to, info, false, mount)
		case mode.IsRegular():
			if err = checkMount(from, mount); err == nil {
				err = copyProjectFile(ctx, from, to, info)
			}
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
	return finishCopy(dir, info)
}

func copyProjectFile(ctx context.Context, source, dest string, info fs.FileInfo) error {
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, transferReader{ctx: ctx, in: in}); err != nil {
		return errors.Join(err, out.Close())
	}
	return finishCopy(out, info)
}

func finishCopy(f *os.File, info fs.FileInfo) error {
	if err := f.Chmod(info.Mode().Perm()); err != nil {
		return errors.Join(err, f.Close())
	}
	if err := os.Chtimes(f.Name(), info.ModTime(), info.ModTime()); err != nil {
		return errors.Join(err, f.Close())
	}
	return errors.Join(f.Sync(), f.Close())
}

type transferReader struct {
	ctx context.Context
	in  io.Reader
}

func (r transferReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.in.Read(p)
}

func cleanRetryStage(stage string) { _ = removeCopiedTree(stage) }

func removeCopiedTree(path string) error {
	if exists, err := entryExists(path); err != nil || !exists {
		return err
	}
	mount, err := transferMount(filepath.Dir(path))
	if err != nil {
		return err
	}
	// Make read-only directories removable, without following symbolic links
	// or descending into a mount within the original project.
	if err := filepath.WalkDir(path, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := checkMount(path, mount); err != nil {
			return err
		}
		if entry.IsDir() {
			return os.Chmod(path, 0700)
		}
		return nil
	}); err != nil {
		return err
	}
	return os.RemoveAll(path)
}
