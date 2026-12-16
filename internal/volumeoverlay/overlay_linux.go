//go:build linux

// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package volumeoverlay

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const (
	upperFSSubdir = "upper-fs"
	upperSubdir   = "upper"
	workSubdir    = "work"
	loopDevFile   = "loopdev"
)

// LinuxManager implements Manager using Linux loop devices, ext4, and overlayfs.
type LinuxManager struct {
	// MkfsBin optionally overrides the mke2fs/mkfs.ext4 binary path.
	MkfsBin string
}

// NewManager returns the platform Manager.
func NewManager() Manager {
	return &LinuxManager{}
}

// Mount ensures upper.ext4 exists on cfg.UpperBackingDir, loop-mounts it as
// ext4 under cfg.StateDir/upper-fs, and mounts kernel overlayfs at cfg.MergedDir
// with cfg.LowerDir as read-only lowerdir and upper-fs/{upper,work} as the
// writable layer. Idempotent across retries.
func (m *LinuxManager) Mount(ctx context.Context, cfg MountConfig) (MountStats, error) {
	var stats MountStats
	tTotal := time.Now()

	if cfg.LowerDir == "" || cfg.UpperBackingDir == "" || cfg.StateDir == "" || cfg.MergedDir == "" {
		return stats, errors.New("volumeoverlay: LowerDir, UpperBackingDir, StateDir, and MergedDir are all required")
	}
	imageSize, err := EffectiveImageSize(cfg.ImageSizeBytes)
	if err != nil {
		return stats, err
	}

	if mounted, err := isMountPoint(cfg.MergedDir); err != nil {
		return stats, fmt.Errorf("checking merged mountpoint %q: %w", cfg.MergedDir, err)
	} else if mounted {
		stats.TotalDuration = time.Since(tTotal)
		return stats, nil
	}

	if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
		return stats, fmt.Errorf("creating overlay state dir %q: %w", cfg.StateDir, err)
	}
	upperFSDir := filepath.Join(cfg.StateDir, upperFSSubdir)
	if err := os.MkdirAll(upperFSDir, 0o700); err != nil {
		return stats, fmt.Errorf("creating ext4 mountpoint %q: %w", upperFSDir, err)
	}
	if err := os.MkdirAll(cfg.MergedDir, 0o755); err != nil {
		return stats, fmt.Errorf("creating overlay merged mountpoint %q: %w", cfg.MergedDir, err)
	}

	upperMounted, err := isMountPoint(upperFSDir)
	if err != nil {
		return stats, fmt.Errorf("checking ext4 mountpoint %q: %w", upperFSDir, err)
	}

	mountedExt4Here := false
	var attachedLoop loopBinding

	if !upperMounted {
		imgPath := filepath.Join(cfg.UpperBackingDir, UpperImageFileName)
		tFmt := time.Now()
		created, err := m.ensureUpperImage(ctx, imgPath, imageSize)
		if err != nil {
			return stats, err
		}
		stats.CreatedImage = created
		if created {
			stats.FormatDuration = time.Since(tFmt)
		}

		tLoop := time.Now()
		binding, loopFile, err := attachLoop(imgPath)
		if err != nil {
			return stats, fmt.Errorf("attaching loop device for %q: %w", imgPath, err)
		}
		stats.LoopDuration = time.Since(tLoop)
		stats.LoopDevice = binding.devPath
		attachedLoop = binding

		tExt4 := time.Now()
		if err := unix.Mount(binding.devPath, upperFSDir, "ext4", unix.MS_NOATIME, ""); err != nil {
			_ = loopFile.Close()
			_ = detachLoop(binding)
			return stats, fmt.Errorf("mounting ext4 %q at %q: %w", binding.devPath, upperFSDir, err)
		}
		stats.Ext4Duration = time.Since(tExt4)
		mountedExt4Here = true

		// Close our fd now that the ext4 superblock owns the loop device; with
		// LO_FLAGS_AUTOCLEAR the kernel detaches the loop device when upperFSDir
		// is unmounted.
		_ = loopFile.Close()

		// Record the loop binding so Unmount can verify detach without racing
		// recycled loop devices before CSI unmounts the backing FiFA NFS share.
		_ = os.WriteFile(filepath.Join(cfg.StateDir, loopDevFile), []byte(formatLoopBinding(binding)), 0o600)
	}

	rollbackExt4 := func() {
		if !mountedExt4Here {
			return
		}
		_ = unmountWithRetry(upperFSDir)
		_ = detachLoop(attachedLoop)
		_ = os.Remove(filepath.Join(cfg.StateDir, loopDevFile))
	}

	upperDir := filepath.Join(upperFSDir, upperSubdir)
	workDir := filepath.Join(upperFSDir, workSubdir)

	upperExisted := false
	if _, err := os.Stat(upperDir); err == nil {
		upperExisted = true
	}
	if err := os.MkdirAll(upperDir, 0o777); err != nil {
		rollbackExt4()
		return stats, fmt.Errorf("creating overlay upperdir %q: %w", upperDir, err)
	}
	if !upperExisted {
		// Match Substrate's non-root writable external volume convention on first
		// initialization; preserve any chmod the actor performs on later resumes.
		if err := os.Chmod(upperDir, 0o777); err != nil {
			rollbackExt4()
			return stats, fmt.Errorf("chmod overlay upperdir %q: %w", upperDir, err)
		}
	}
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		rollbackExt4()
		return stats, fmt.Errorf("creating overlay workdir %q: %w", workDir, err)
	}

	tOvl := time.Now()
	if err := mountOverlayFS(cfg.MergedDir, cfg.LowerDir, upperDir, workDir); err != nil {
		rollbackExt4()
		return stats, err
	}
	stats.OverlayDuration = time.Since(tOvl)
	stats.TotalDuration = time.Since(tTotal)

	slog.InfoContext(ctx, "Mounted host overlayfs over loop-ext4",
		slog.String("lower", cfg.LowerDir),
		slog.String("upper_backing", cfg.UpperBackingDir),
		slog.String("merged", cfg.MergedDir),
		slog.String("loop_device", stats.LoopDevice),
		slog.Bool("created_image", stats.CreatedImage),
		slog.Duration("format_dur", stats.FormatDuration),
		slog.Duration("loop_dur", stats.LoopDuration),
		slog.Duration("ext4_dur", stats.Ext4Duration),
		slog.Duration("overlay_dur", stats.OverlayDuration),
		slog.Duration("total_dur", stats.TotalDuration),
	)
	return stats, nil
}

// Unmount tears down the overlayfs mount, flushes ext4 via syncfs, unmounts
// ext4, and ensures the loop device has released its backing NFS file handle.
func (m *LinuxManager) Unmount(ctx context.Context, cfg UnmountConfig) error {
	var errs []error
	tStart := time.Now()

	if cfg.MergedDir != "" {
		if mounted, err := isMountPoint(cfg.MergedDir); err != nil {
			errs = append(errs, fmt.Errorf("checking merged mountpoint %q: %w", cfg.MergedDir, err))
		} else if mounted {
			if err := unmountWithRetry(cfg.MergedDir); err != nil {
				errs = append(errs, fmt.Errorf("unmounting overlayfs %q: %w", cfg.MergedDir, err))
			}
		}
	}

	if cfg.StateDir != "" {
		upperFSDir := filepath.Join(cfg.StateDir, upperFSSubdir)
		if mounted, err := isMountPoint(upperFSDir); err != nil {
			errs = append(errs, fmt.Errorf("checking ext4 mountpoint %q: %w", upperFSDir, err))
		} else if mounted {
			if err := syncFS(upperFSDir); err != nil {
				slog.WarnContext(ctx, "syncfs before ext4 unmount returned error", slog.String("path", upperFSDir), slog.Any("err", err))
			}
			if err := unmountWithRetry(upperFSDir); err != nil {
				errs = append(errs, fmt.Errorf("unmounting ext4 %q: %w", upperFSDir, err))
			}
		}

		loopFilePath := filepath.Join(cfg.StateDir, loopDevFile)
		if b, err := os.ReadFile(loopFilePath); err == nil {
			binding := parseLoopBinding(string(b))
			if err := detachLoop(binding); err != nil {
				errs = append(errs, fmt.Errorf("detaching loop device %q: %w", binding.devPath, err))
			} else {
				_ = os.Remove(loopFilePath)
			}
		}

		// Clean empty directories only if unmount succeeded (os.Remove refuses
		// non-empty dirs, protecting against deleting through a still-live mount).
		if len(errs) == 0 {
			_ = os.Remove(upperFSDir)
			_ = os.Remove(cfg.StateDir)
		}
	}

	err := errors.Join(errs...)
	slog.InfoContext(ctx, "Unmounted host overlayfs over loop-ext4",
		slog.String("merged", cfg.MergedDir),
		slog.Duration("duration", time.Since(tStart)),
		slog.Any("err", err),
	)
	return err
}

func (m *LinuxManager) ensureUpperImage(ctx context.Context, imgPath string, sizeBytes int64) (bool, error) {
	if fi, err := os.Stat(imgPath); err == nil {
		if fi.Size() >= MinImageSizeBytes {
			return false, nil
		}
		return false, fmt.Errorf("existing upper image %q is unexpectedly small (%d bytes)", imgPath, fi.Size())
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("stat upper image %q: %w", imgPath, err)
	}

	mkfsBin, err := m.findMkfsBin()
	if err != nil {
		return false, err
	}

	dir := filepath.Dir(imgPath)
	tmpPath := fmt.Sprintf("%s.tmp.%d", imgPath, os.Getpid())
	_ = os.Remove(tmpPath)

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return false, fmt.Errorf("creating sparse image %q: %w", tmpPath, err)
	}
	if err := f.Truncate(sizeBytes); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("truncating sparse image %q to %d bytes: %w", tmpPath, sizeBytes, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("closing sparse image %q: %w", tmpPath, err)
	}

	// Format a lean sparse ext4 filesystem. nodiscard avoids zeroing blocks on
	// NFS; lazy_itable_init + lazy_journal_init keep first-resume formatting to
	// tens of milliseconds and only a few MiB of allocated blocks.
	cmd := exec.CommandContext(ctx, mkfsBin,
		"-t", "ext4",
		"-F",
		"-q",
		"-m", "0",
		"-b", "4096",
		"-E", "nodiscard,lazy_itable_init=1,lazy_journal_init=1",
		tmpPath,
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("formatting sparse ext4 image %q with %s: %w (output: %s)", tmpPath, mkfsBin, err, strings.TrimSpace(string(out)))
	}

	if err := syncPath(tmpPath); err != nil {
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("syncing formatted image %q: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, imgPath); err != nil {
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("renaming %q -> %q: %w", tmpPath, imgPath, err)
	}
	_ = syncPath(dir)
	return true, nil
}

func (m *LinuxManager) findMkfsBin() (string, error) {
	if m.MkfsBin != "" {
		return m.MkfsBin, nil
	}
	for _, candidate := range []string{"mke2fs", "/sbin/mke2fs", "/usr/sbin/mke2fs", "mkfs.ext4", "/sbin/mkfs.ext4", "/usr/sbin/mkfs.ext4"} {
		if path, err := exec.LookPath(candidate); err == nil {
			return path, nil
		}
	}
	return "", errors.New("mke2fs/mkfs.ext4 not found in PATH (install e2fsprogs in the atelet image)")
}

func mountOverlayFS(mergedDir, lowerDir, upperDir, workDir string) error {
	fsfd, err := unix.Fsopen("overlay", unix.FSOPEN_CLOEXEC)
	if err != nil {
		return fmt.Errorf("fsopen(overlay): %w", err)
	}
	defer unix.Close(fsfd)

	set := func(key, val string) error {
		if err := unix.FsconfigSetString(fsfd, key, val); err != nil {
			return fmt.Errorf("overlay fsconfig %s=%q: %w%s", key, val, err, fsContextLog(fsfd))
		}
		return nil
	}
	if err := set("lowerdir", lowerDir); err != nil {
		return err
	}
	if err := set("upperdir", upperDir); err != nil {
		return err
	}
	if err := set("workdir", workDir); err != nil {
		return err
	}
	// Disable index and metacopy so an NFS read-only lowerdir mounts cleanly
	// without requiring NFS export file-handle decoding or origin xattrs.
	if err := set("index", "off"); err != nil {
		return err
	}
	if err := set("metacopy", "off"); err != nil {
		return err
	}
	// Do NOT set "volatile": upper.ext4 is durable across suspend/resume, so
	// unmount must flush dirty pages cleanly to the loopback ext4 filesystem.
	if err := unix.FsconfigCreate(fsfd); err != nil {
		return fmt.Errorf("overlay fsconfig create: %w%s", err, fsContextLog(fsfd))
	}
	mfd, err := unix.Fsmount(fsfd, unix.FSMOUNT_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("overlay fsmount: %w%s", err, fsContextLog(fsfd))
	}
	defer unix.Close(mfd)

	if err := unix.MoveMount(mfd, "", unix.AT_FDCWD, mergedDir, unix.MOVE_MOUNT_F_EMPTY_PATH); err != nil {
		return fmt.Errorf("overlay move_mount to %q: %w", mergedDir, err)
	}
	return nil
}

func fsContextLog(fsfd int) string {
	var buf [4096]byte
	var msgs []string
	for {
		n, err := unix.Read(fsfd, buf[:])
		if n <= 0 || err != nil {
			break
		}
		msgs = append(msgs, strings.TrimSpace(string(buf[:n])))
	}
	if len(msgs) == 0 {
		return ""
	}
	return " (kernel: " + strings.Join(msgs, "; ") + ")"
}

func unmountWithRetry(target string) error {
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := unix.Unmount(target, 0)
		if err == nil || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOENT) {
			return nil
		}
		if !errors.Is(err, unix.EBUSY) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func syncFS(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return unix.Syncfs(int(f.Fd()))
}

func syncPath(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// isMountPoint checks /proc/self/mountinfo for an exact mountpoint match.
func isMountPoint(target string) (bool, error) {
	cleanTarget := filepath.Clean(target)
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false, err
	}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 5 {
			continue
		}
		mp := unescapeMountInfoPath(fields[4])
		if filepath.Clean(mp) == cleanTarget {
			return true, nil
		}
	}
	return false, scanner.Err()
}

func formatLoopBinding(b loopBinding) string {
	return fmt.Sprintf("%s %d %d\n", b.devPath, b.dev, b.ino)
}

func parseLoopBinding(s string) loopBinding {
	fields := strings.Fields(s)
	if len(fields) == 0 {
		return loopBinding{}
	}
	b := loopBinding{devPath: fields[0]}
	if len(fields) >= 3 {
		b.dev, _ = strconv.ParseUint(fields[1], 10, 64)
		b.ino, _ = strconv.ParseUint(fields[2], 10, 64)
	}
	return b
}

func unescapeMountInfoPath(s string) string {
	if !strings.ContainsRune(s, '\\') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			v := 0
			ok := true
			for j := 1; j <= 3; j++ {
				c := s[i+j]
				if c < '0' || c > '7' {
					ok = false
					break
				}
				v = v*8 + int(c-'0')
			}
			if ok {
				b.WriteByte(byte(v))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
