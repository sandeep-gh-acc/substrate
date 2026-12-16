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
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestEffectiveImageSize(t *testing.T) {
	if got, err := EffectiveImageSize(0); err != nil || got != DefaultImageSizeBytes {
		t.Fatalf("EffectiveImageSize(0) = (%d, %v), want (%d, nil)", got, err, DefaultImageSizeBytes)
	}
	if got, err := EffectiveImageSize(MinImageSizeBytes); err != nil || got != MinImageSizeBytes {
		t.Fatalf("EffectiveImageSize(Min) = (%d, %v), want (%d, nil)", got, err, MinImageSizeBytes)
	}
	if _, err := EffectiveImageSize(MinImageSizeBytes - 1); err == nil {
		t.Fatal("EffectiveImageSize(Min-1) = nil, want error")
	}
	if _, err := EffectiveImageSize(-100); err == nil {
		t.Fatal("EffectiveImageSize(-100) = nil, want error")
	}
}

func TestLoopBindingRoundTrip(t *testing.T) {
	in := loopBinding{devPath: "/dev/loop7", dev: 42, ino: 123456}
	got := parseLoopBinding(formatLoopBinding(in))
	if got != in {
		t.Fatalf("parseLoopBinding(formatLoopBinding(%+v)) = %+v", in, got)
	}
	legacy := parseLoopBinding("/dev/loop3\n")
	if legacy.devPath != "/dev/loop3" || legacy.dev != 0 || legacy.ino != 0 {
		t.Fatalf("legacy parseLoopBinding = %+v", legacy)
	}
}

func TestUnescapeMountInfoPath(t *testing.T) {
	in := `/var/lib/ate/my\040dir/sub\011tab`
	want := "/var/lib/ate/my dir/sub\ttab"
	if got := unescapeMountInfoPath(in); got != want {
		t.Fatalf("unescapeMountInfoPath(%q) = %q, want %q", in, got, want)
	}
}

func TestEnsureUpperImageSparse(t *testing.T) {
	mgr := &LinuxManager{}
	if _, err := mgr.findMkfsBin(); err != nil {
		t.Skipf("mke2fs/mkfs.ext4 not available: %v", err)
	}

	dir := t.TempDir()
	imgPath := filepath.Join(dir, UpperImageFileName)

	created, err := mgr.ensureUpperImage(context.Background(), imgPath, DefaultImageSizeBytes)
	if err != nil {
		t.Fatalf("ensureUpperImage(first): %v", err)
	}
	if !created {
		t.Fatal("expected created=true on first call")
	}

	fi, err := os.Stat(imgPath)
	if err != nil {
		t.Fatalf("stat %q: %v", imgPath, err)
	}
	if fi.Size() != DefaultImageSizeBytes {
		t.Fatalf("logical size = %d, want %d", fi.Size(), DefaultImageSizeBytes)
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		allocatedBytes := st.Blocks * 512
		t.Logf("sparse upper.ext4: logical=%d MiB, allocated=%d KiB", fi.Size()>>20, allocatedBytes>>10)
		if allocatedBytes > 32<<20 {
			t.Errorf("allocated bytes = %d, expected sparse image << 32 MiB", allocatedBytes)
		}
	}

	// Second call must reuse the existing image without reformatting.
	createdAgain, err := mgr.ensureUpperImage(context.Background(), imgPath, DefaultImageSizeBytes)
	if err != nil {
		t.Fatalf("ensureUpperImage(second): %v", err)
	}
	if createdAgain {
		t.Fatal("expected created=false when image already exists")
	}
}

// TestLinuxManagerKernelOverlayCOWAndPersistence exercises the real Linux
// kernel loop-ext4 + overlayfs stack end-to-end (two isolated COW clones over
// a shared base directory, copy-up, whiteouts, opaque dir replacement, and
// unmount/remount persistence). Requires root / CAP_SYS_ADMIN.
func TestLinuxManagerKernelOverlayCOWAndPersistence(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("requires root/CAP_SYS_ADMIN (run in a privileged container to exercise real loop+ext4+overlayfs)")
	}

	ctx := context.Background()
	mgr := &LinuxManager{}
	root := t.TempDir()

	// Seed a shared read-only base tree (simulating shared RWX FiFA lower volume).
	lowerDir := filepath.Join(root, "shared-fifa-base")
	if err := os.MkdirAll(filepath.Join(lowerDir, "repo", "subdir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lowerDir, "repo", "hello.txt"), []byte("base-v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lowerDir, "repo", "delete-me.txt"), []byte("gone-in-a\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lowerDir, "repo", "subdir", "nested.txt"), []byte("nested-base\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	upperBackingA := filepath.Join(root, "actor-a-fifa")
	upperBackingB := filepath.Join(root, "actor-b-fifa")
	for _, d := range []string{upperBackingA, upperBackingB} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	cfgA := MountConfig{
		LowerDir:        lowerDir,
		UpperBackingDir: upperBackingA,
		StateDir:        filepath.Join(root, "node1-state-a"),
		MergedDir:       filepath.Join(root, "node1-merged-a"),
		ImageSizeBytes:  MinImageSizeBytes,
	}
	cfgB := MountConfig{
		LowerDir:        lowerDir,
		UpperBackingDir: upperBackingB,
		StateDir:        filepath.Join(root, "node1-state-b"),
		MergedDir:       filepath.Join(root, "node1-merged-b"),
		ImageSizeBytes:  MinImageSizeBytes,
	}

	statsA, err := mgr.Mount(ctx, cfgA)
	if err != nil {
		t.Fatalf("Mount(actor-a): %v", err)
	}
	defer func() { _ = mgr.Unmount(ctx, UnmountConfig{StateDir: cfgA.StateDir, MergedDir: cfgA.MergedDir}) }()
	if !statsA.CreatedImage {
		t.Error("actor-a: want CreatedImage=true on first mount")
	}
	t.Logf("actor-a first mount: format=%v loop=%v ext4=%v overlay=%v total=%v dev=%s",
		statsA.FormatDuration, statsA.LoopDuration, statsA.Ext4Duration, statsA.OverlayDuration, statsA.TotalDuration, statsA.LoopDevice)

	// Idempotent second mount should succeed immediately.
	if _, err := mgr.Mount(ctx, cfgA); err != nil {
		t.Fatalf("Mount(actor-a idempotent retry): %v", err)
	}

	statsB, err := mgr.Mount(ctx, cfgB)
	if err != nil {
		t.Fatalf("Mount(actor-b): %v", err)
	}
	defer func() { _ = mgr.Unmount(ctx, UnmountConfig{StateDir: cfgB.StateDir, MergedDir: cfgB.MergedDir}) }()
	t.Logf("actor-b first mount: total=%v dev=%s", statsB.TotalDuration, statsB.LoopDevice)

	// Verify both actors immediately see the shared base tree.
	for _, merged := range []string{cfgA.MergedDir, cfgB.MergedDir} {
		got, err := os.ReadFile(filepath.Join(merged, "repo", "hello.txt"))
		if err != nil || string(got) != "base-v1\n" {
			t.Fatalf("initial read %q = (%q, %v), want base-v1", merged, got, err)
		}
	}

	// Actor A performs copy-up edit, new file creation, whiteout deletion, and
	// opaque directory replacement.
	if err := os.WriteFile(filepath.Join(cfgA.MergedDir, "repo", "hello.txt"), []byte("actor-a-edited\n"), 0o644); err != nil {
		t.Fatalf("copy-up write: %v", err)
	}
	if err := os.WriteFile(filepath.Join(cfgA.MergedDir, "repo", "new-by-a.txt"), []byte("fresh\n"), 0o644); err != nil {
		t.Fatalf("new file write: %v", err)
	}
	if err := os.Remove(filepath.Join(cfgA.MergedDir, "repo", "delete-me.txt")); err != nil {
		t.Fatalf("whiteout delete: %v", err)
	}
	if err := os.RemoveAll(filepath.Join(cfgA.MergedDir, "repo", "subdir")); err != nil {
		t.Fatalf("remove subdir: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(cfgA.MergedDir, "repo", "subdir"), 0o755); err != nil {
		t.Fatalf("recreate opaque subdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(cfgA.MergedDir, "repo", "subdir", "replaced.txt"), []byte("opaque\n"), 0o644); err != nil {
		t.Fatalf("write in opaque subdir: %v", err)
	}

	// Actor B AND the shared lower directory must remain completely untouched.
	for _, dir := range []string{lowerDir, cfgB.MergedDir} {
		if got, err := os.ReadFile(filepath.Join(dir, "repo", "hello.txt")); err != nil || string(got) != "base-v1\n" {
			t.Errorf("%s hello.txt = (%q, %v), want base-v1", dir, got, err)
		}
		if _, err := os.Stat(filepath.Join(dir, "repo", "delete-me.txt")); err != nil {
			t.Errorf("%s delete-me.txt disappeared: %v", dir, err)
		}
		if _, err := os.Stat(filepath.Join(dir, "repo", "new-by-a.txt")); !os.IsNotExist(err) {
			t.Errorf("%s unexpectedly sees new-by-a.txt (err=%v)", dir, err)
		}
		if got, err := os.ReadFile(filepath.Join(dir, "repo", "subdir", "nested.txt")); err != nil || string(got) != "nested-base\n" {
			t.Errorf("%s subdir/nested.txt = (%q, %v), want nested-base", dir, got, err)
		}
	}

	// Simulate suspend of Actor A on node1 and cross-node resume on node2 using
	// the exact same lowerDir + upperBackingA (upper.ext4) at fresh StateDir/MergedDir.
	if err := mgr.Unmount(ctx, UnmountConfig{StateDir: cfgA.StateDir, MergedDir: cfgA.MergedDir}); err != nil {
		t.Fatalf("Unmount(actor-a): %v", err)
	}
	if mounted, _ := isMountPoint(cfgA.MergedDir); mounted {
		t.Fatalf("merged dir %q still mounted after Unmount", cfgA.MergedDir)
	}

	cfgANode2 := MountConfig{
		LowerDir:        lowerDir,
		UpperBackingDir: upperBackingA,
		StateDir:        filepath.Join(root, "node2-state-a"),
		MergedDir:       filepath.Join(root, "node2-merged-a"),
		ImageSizeBytes:  MinImageSizeBytes,
	}
	statsA2, err := mgr.Mount(ctx, cfgANode2)
	if err != nil {
		t.Fatalf("Mount(actor-a on node2): %v", err)
	}
	defer func() { _ = mgr.Unmount(ctx, UnmountConfig{StateDir: cfgANode2.StateDir, MergedDir: cfgANode2.MergedDir}) }()
	if statsA2.CreatedImage {
		t.Error("actor-a node2 resume: want CreatedImage=false (reusing persisted upper.ext4)")
	}
	t.Logf("actor-a resume mount: loop=%v ext4=%v overlay=%v total=%v dev=%s",
		statsA2.LoopDuration, statsA2.Ext4Duration, statsA2.OverlayDuration, statsA2.TotalDuration, statsA2.LoopDevice)

	// Verify all writes, copy-ups, whiteouts, and opaque dirs persisted across remount!
	if got, err := os.ReadFile(filepath.Join(cfgANode2.MergedDir, "repo", "hello.txt")); err != nil || string(got) != "actor-a-edited\n" {
		t.Errorf("resumed hello.txt = (%q, %v), want actor-a-edited", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(cfgANode2.MergedDir, "repo", "new-by-a.txt")); err != nil || string(got) != "fresh\n" {
		t.Errorf("resumed new-by-a.txt = (%q, %v), want fresh", got, err)
	}
	if _, err := os.Stat(filepath.Join(cfgANode2.MergedDir, "repo", "delete-me.txt")); !os.IsNotExist(err) {
		t.Errorf("resumed delete-me.txt should stay deleted (whiteout persisted), err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(cfgANode2.MergedDir, "repo", "subdir", "nested.txt")); !os.IsNotExist(err) {
		t.Errorf("resumed subdir/nested.txt should stay hidden (opaque dir persisted), err=%v", err)
	}
	if got, err := os.ReadFile(filepath.Join(cfgANode2.MergedDir, "repo", "subdir", "replaced.txt")); err != nil || string(got) != "opaque\n" {
		t.Errorf("resumed subdir/replaced.txt = (%q, %v), want opaque", got, err)
	}
}
