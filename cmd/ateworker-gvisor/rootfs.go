//go:build linux

// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"fmt"
	"os"
	"path/filepath"

	"go.ate.dev/substrate/internal/ateworker/actornet"
	"go.ate.dev/substrate/internal/imagecache"
	"go.ate.dev/substrate/internal/ocispec"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

const erofsEtcBindDir = "etc-bind"

// setupAppRootfs composes an application container's bundle rootfs, the base
// layer under the sandbox's restored rootfs writes, and writes its /etc files.
// For EROFS-backed bundles (LAYER_FORM_EROFS), host overlay mounting is
// skipped and /etc files are written into <bundle>/etc-bind/etc/ for read-only
// OCI bind-mounting inside gVisor's native EROFS rootfs.
func setupAppRootfs(actorDirs *ateworkerpb.ActorDirs, containerName string) error {
	bundle := ociBundlePath(actorDirs, containerName)
	spec, err := imagecache.ReadSpec(bundle)
	if err != nil {
		return err
	}
	if err := imagecache.SetupBundleRootfs(bundle); err != nil {
		return err
	}
	if spec != nil && len(spec.ErofsLayers) > 0 {
		if len(spec.ErofsLayers) != 1 {
			return fmt.Errorf("container %q has %d EROFS layers; gVisor supports single-layer EROFS images only", containerName, len(spec.ErofsLayers))
		}
		etcBindRoot := filepath.Join(bundle, erofsEtcBindDir)
		if err := os.MkdirAll(etcBindRoot, 0o755); err != nil {
			return fmt.Errorf("while creating %q: %w", etcBindRoot, err)
		}
		return actornet.WriteRootfsEtcFiles(etcBindRoot, ocispec.Hostname)
	}
	return actornet.WriteRootfsEtcFiles(filepath.Join(bundle, "rootfs"), ocispec.Hostname)
}
