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

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"

	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/volume"
	"go.ate.dev/substrate/internal/volume/csi"
	"go.ate.dev/substrate/internal/volumeoverlay"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Atelet) overlayManager() volumeoverlay.Manager {
	if s.volumeOverlay != nil {
		return s.volumeOverlay
	}
	return volumeoverlay.NewManager()
}

func (s *Atelet) mountExternalVolumes(ctx context.Context, actorUID string, volumes []*ateletpb.Volume) error {
	// Pass 1: mount all EmptyDir and External CSI volumes first so that any
	// overlay volume's lower_volume and upper_volume are mounted on disk before
	// Pass 2 layers loop-ext4 + overlayfs on top.
	for _, vol := range volumes {
		// Given that external volumes has been in the codebase for a while and
		// its preview-ness is solely around the API, and that the impact of
		// disabling the gate while in use would be an orphaned volume
		// attachment, we are NOT checking the ExternalVolumes gate in the
		// mount/unmount logic.
		hostPath := ateletpath.ExternalVolumeHostPath(actorUID, vol.GetName())
		if vol.GetEmptyDir() != nil {
			if err := resetEmptyDir(hostPath); err != nil {
				return err
			}
			continue
		}
		ext := vol.GetExternal()
		if ext == nil {
			continue
		}
		if err := os.MkdirAll(hostPath, 0o750); err != nil {
			return fmt.Errorf("failed to create mount point %q: %w", hostPath, err)
		}
		slog.InfoContext(ctx, "Mounting volume", slog.String("volume_id", ext.GetStorageVolumeId()), slog.String("host_path", hostPath), slog.String("volume_type", ext.GetVolumeType()))
		plugin, err := s.getPlugin(ctx, ext.GetVolumeType())
		if err != nil {
			return fmt.Errorf("failed to get volume plugin for %q: %w", ext.GetVolumeType(), err)
		}
		if err := plugin.MountVolume(ctx, volume.MountVolumeRequest{
			VolumeID:       ext.GetStorageVolumeId(),
			TargetPath:     hostPath,
			VolumeContext:  ext.GetVolumeContext(),
			PublishContext: ext.GetPublishContext(),
			Holder:         actorUID,
		}); err != nil {
			return fmt.Errorf("failed to mount volume %q to %q: %w", ext.GetStorageVolumeId(), hostPath, err)
		}
	}

	// Pass 2: mount host overlayfs volumes backed by the CSI mounts from Pass 1.
	var mountedOverlays []volumeoverlay.UnmountConfig
	for _, vol := range volumes {
		ovl := vol.GetOverlay()
		if ovl == nil {
			continue
		}
		cfg := volumeoverlay.MountConfig{
			LowerDir:        ateletpath.ExternalVolumeHostPath(actorUID, ovl.GetLowerVolume()),
			UpperBackingDir: ateletpath.ExternalVolumeHostPath(actorUID, ovl.GetUpperVolume()),
			StateDir:        ateletpath.OverlayVolumeStateDir(actorUID, vol.GetName()),
			MergedDir:       ateletpath.ExternalVolumeHostPath(actorUID, vol.GetName()),
			ImageSizeBytes:  ovl.GetImageSizeBytes(),
		}
		if _, err := s.overlayManager().Mount(ctx, cfg); err != nil {
			for i := len(mountedOverlays) - 1; i >= 0; i-- {
				if rbErr := s.overlayManager().Unmount(ctx, mountedOverlays[i]); rbErr != nil {
					slog.WarnContext(ctx, "Failed to roll back overlay mount", slog.String("merged", mountedOverlays[i].MergedDir), slog.Any("error", rbErr))
				}
			}
			return fmt.Errorf("failed to mount overlay volume %q: %w", vol.GetName(), err)
		}
		mountedOverlays = append(mountedOverlays, volumeoverlay.UnmountConfig{
			StateDir:  cfg.StateDir,
			MergedDir: cfg.MergedDir,
		})
	}
	return nil
}

func resetEmptyDir(hostPath string) error {
	if err := os.RemoveAll(hostPath); err != nil {
		return fmt.Errorf("failed to clear empty dir %q: %w", hostPath, err)
	}
	if err := os.MkdirAll(hostPath, 0o750); err != nil {
		return fmt.Errorf("failed to create empty dir %q: %w", hostPath, err)
	}
	return nil
}

func (s *Atelet) unmountExternalVolumes(ctx context.Context, actorUID string, volumes []*ateletpb.Volume) error {
	var errs []error
	// Pass 1: unmount host overlayfs volumes FIRST so ext4 syncfs + umount +
	// loop detach finish releasing upper.ext4 before CSI unmounts the backing
	// NFS/external volumes.
	blockedBacking := make(map[string]bool)
	for _, vol := range volumes {
		ovl := vol.GetOverlay()
		if ovl == nil {
			continue
		}
		cfg := volumeoverlay.UnmountConfig{
			StateDir:  ateletpath.OverlayVolumeStateDir(actorUID, vol.GetName()),
			MergedDir: ateletpath.ExternalVolumeHostPath(actorUID, vol.GetName()),
		}
		if err := s.overlayManager().Unmount(ctx, cfg); err != nil {
			errs = append(errs, fmt.Errorf("failed to unmount overlay volume %q: %w", vol.GetName(), err))
			blockedBacking[ovl.GetLowerVolume()] = true
			blockedBacking[ovl.GetUpperVolume()] = true
		}
	}

	// Pass 2: unmount External CSI volumes.
	for _, vol := range volumes {
		// Given that external volumes has been in the codebase for a while and
		// its preview-ness is solely around the API, and that the impact of
		// disabling the gate while in use would be an orphaned volume
		// attachment, we are NOT checking the ExternalVolumes gate in the
		// mount/unmount logic.
		ext := vol.GetExternal()
		if ext == nil {
			continue
		}
		if blockedBacking[vol.GetName()] {
			slog.WarnContext(ctx, "Skipping CSI unmount because an overlay referencing this volume failed to unmount",
				slog.String("volume_name", vol.GetName()),
				slog.String("volume_id", ext.GetStorageVolumeId()))
			continue
		}
		hostPath := ateletpath.ExternalVolumeHostPath(actorUID, vol.GetName())
		slog.InfoContext(ctx, "Unmounting volume", slog.String("volume_id", ext.GetStorageVolumeId()), slog.String("host_path", hostPath), slog.String("volume_type", ext.GetVolumeType()))
		// TODO: Standardize volume plugin lookup and error handling across control plane
		// and worker plane (e.g. via a shared helper).
		plugin, err := s.getPlugin(ctx, ext.GetVolumeType())
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to get volume plugin for %q (volume %q): %w", ext.GetVolumeType(), ext.GetStorageVolumeId(), err))
			continue
		}
		if err := plugin.UnmountVolume(ctx, volume.UnmountVolumeRequest{VolumeID: ext.GetStorageVolumeId(), TargetPath: hostPath, Holder: actorUID}); err != nil {
			if status.Code(err) == codes.NotFound || errors.Is(err, os.ErrNotExist) {
				slog.WarnContext(ctx, "Volume not found during unmount, assuming already unmounted", slog.String("volume_id", ext.GetStorageVolumeId()), slog.Any("error", err))
			} else {
				errs = append(errs, fmt.Errorf("failed to unmount volume %q from %q: %w", ext.GetStorageVolumeId(), hostPath, err))
			}
		}
	}
	return errors.Join(errs...)
}

func (s *Atelet) getPlugin(ctx context.Context, driverName string) (volume.VolumePluginWorkerPlane, error) {
	s.mu.RLock()
	plugin, ok := s.volumePlugins[driverName]
	s.mu.RUnlock()
	if ok {
		return plugin, nil
	}

	csiPlugin, err := csi.NewCSIPlugin(ctx, s.csiDriverConfigGetter, driverName, false /*isController*/)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	s.volumePlugins[driverName] = csiPlugin
	s.mu.Unlock()
	return csiPlugin, nil
}
