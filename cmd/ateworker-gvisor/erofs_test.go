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
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/opencontainers/runtime-spec/specs-go"
	"go.ate.dev/substrate/internal/imagecache"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

func TestSetupAppRootfsAndWriteSpecErofs(t *testing.T) {
	base := t.TempDir()
	bundlesDir := filepath.Join(base, "bundles")
	bundle := filepath.Join(bundlesDir, "app")
	if err := os.MkdirAll(bundle, 0o755); err != nil {
		t.Fatal(err)
	}
	imgPath := filepath.Join(t.TempDir(), "container_image.img")
	if err := os.WriteFile(imgPath, make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := imagecache.WriteSpec(bundle, &imagecache.OverlaySpec{
		ImageRef:    "example.com/cooked:erofs",
		ImageDigest: "sha256:aaa",
		LeaseID:     "actor-1/app",
		ErofsLayers: []imagecache.ErofsLayer{{Path: imgPath, Digest: "sha256:bbb"}},
	}); err != nil {
		t.Fatalf("WriteSpec: %v", err)
	}

	actorDirs := &ateworkerpb.ActorDirs{
		OciBundleDir: bundlesDir,
	}
	if err := setupAppRootfs(actorDirs, "app"); err != nil {
		t.Fatalf("setupAppRootfs: %v", err)
	}
	for _, f := range []string{"resolv.conf", "hosts"} {
		p := filepath.Join(bundle, erofsEtcBindDir, "etc", f)
		if _, err := os.Stat(p); err != nil {
			t.Errorf("expected generated etc file %s: %v", p, err)
		}
	}

	r := &runsc{
		actorUID:  "actor-1",
		actorDirs: actorDirs,
		containers: []*ateworkerpb.Container{{
			Name: "app",
			ContainerSpec: &ateworkerpb.ContainerSpec{
				Args: []string{"/bin/sh"},
			},
		}},
	}
	if err := r.writeSpec("app"); err != nil {
		t.Fatalf("writeSpec: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(bundle, "config.json"))
	if err != nil {
		t.Fatalf("reading config.json: %v", err)
	}
	var spec specs.Spec
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("parsing config.json: %v", err)
	}
	if got := spec.Annotations["dev.gvisor.spec.rootfs.type"]; got != "erofs" {
		t.Errorf("rootfs type = %q, want erofs", got)
	}
	if got := spec.Annotations["dev.gvisor.spec.rootfs.source"]; got != imgPath {
		t.Errorf("rootfs source = %q, want %q", got, imgPath)
	}
	if got := spec.Annotations["dev.gvisor.spec.rootfs.overlay"]; got != "self" {
		t.Errorf("rootfs overlay = %q, want self", got)
	}
}

func TestSetupAppRootfsRejectsMultiLayerErofs(t *testing.T) {
	base := t.TempDir()
	bundlesDir := filepath.Join(base, "bundles")
	bundle := filepath.Join(bundlesDir, "app")
	if err := os.MkdirAll(bundle, 0o755); err != nil {
		t.Fatal(err)
	}
	img1 := filepath.Join(t.TempDir(), "a.img")
	img2 := filepath.Join(t.TempDir(), "b.img")
	if err := os.WriteFile(img1, make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(img2, make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := imagecache.WriteSpec(bundle, &imagecache.OverlaySpec{
		ErofsLayers: []imagecache.ErofsLayer{
			{Path: img1, Digest: "sha256:aaa"},
			{Path: img2, Digest: "sha256:bbb"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	actorDirs := &ateworkerpb.ActorDirs{OciBundleDir: bundlesDir}
	if err := setupAppRootfs(actorDirs, "app"); err == nil {
		t.Fatal("expected error for multi-layer EROFS bundle")
	}
}
