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

// Package volumeoverlay composes a host-level Linux overlayfs mount from a
// read-only lower directory (for example, a shared RWX Filestore NFS volume)
// and a tiny per-actor upper backing directory storing a sparse loopback ext4
// image (upper.ext4).
//
// Linux kernel overlayfs supports NFS as a read-only lowerdir, but rejects
// remote filesystems such as NFS directly as upperdir. Storing a sparse ext4
// image inside the per-actor NFS volume and loopback-mounting it on the host
// provides full local-kernel POSIX upperdir semantics (RENAME_WHITEOUT,
// char 0:0 whiteouts, trusted.overlay.opaque xattrs) with zero tarball sync
// on suspend/resume and fast cross-node portability.
package volumeoverlay

import (
	"context"
	"fmt"
	"time"
)

const (
	// UpperImageFileName is the sparse ext4 image created inside the per-actor
	// upper backing volume to hold overlayfs upperdir and workdir.
	UpperImageFileName = "upper.ext4"

	// DefaultImageSizeBytes is the default logical size of the sparse ext4
	// image when OverlayVolumeSource.image_size_bytes is unset (0).
	DefaultImageSizeBytes int64 = 512 << 20 // 512 MiB

	// MinImageSizeBytes is the smallest permitted ext4 image size so mke2fs
	// has enough room for superblock, inode table, and journal/metadata.
	MinImageSizeBytes int64 = 64 << 20 // 64 MiB
)

// MountConfig describes the host paths for assembling one overlay volume.
type MountConfig struct {
	// LowerDir is the read-only base directory (e.g., mounted shared FiFA volume).
	LowerDir string
	// UpperBackingDir is the per-actor persistent directory holding upper.ext4.
	UpperBackingDir string
	// StateDir is a host-local directory used for the ext4 mountpoint (upper-fs)
	// and loop device metadata. It must not be inside LowerDir or UpperBackingDir.
	StateDir string
	// MergedDir is the final overlayfs mountpoint bind-mounted into the sandbox.
	MergedDir string
	// ImageSizeBytes is the logical size of upper.ext4 when newly created.
	// When 0, DefaultImageSizeBytes is used.
	ImageSizeBytes int64
}

// UnmountConfig describes the host paths for tearing down one overlay volume.
type UnmountConfig struct {
	// StateDir matches MountConfig.StateDir.
	StateDir string
	// MergedDir matches MountConfig.MergedDir.
	MergedDir string
}

// MountStats reports per-phase timings for observability and benchmarking.
type MountStats struct {
	CreatedImage   bool
	LoopDevice     string
	FormatDuration time.Duration
	LoopDuration   time.Duration
	Ext4Duration   time.Duration
	OverlayDuration time.Duration
	TotalDuration  time.Duration
}

// Manager mounts and unmounts host overlayfs volumes.
type Manager interface {
	Mount(ctx context.Context, cfg MountConfig) (MountStats, error)
	Unmount(ctx context.Context, cfg UnmountConfig) error
}

// EffectiveImageSize returns the validated image size to allocate for upper.ext4.
func EffectiveImageSize(requested int64) (int64, error) {
	if requested == 0 {
		return DefaultImageSizeBytes, nil
	}
	if requested < MinImageSizeBytes {
		return 0, fmt.Errorf("overlay image_size_bytes %d is smaller than minimum %d", requested, MinImageSizeBytes)
	}
	return requested, nil
}
