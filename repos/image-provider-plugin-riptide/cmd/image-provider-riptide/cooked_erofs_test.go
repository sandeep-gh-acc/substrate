// Copyright 2026 Google LLC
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
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	imageprovider "github.com/ai-on-gke/image-provider-plugin/api/imageprovider/v1alpha1"
	"github.com/ai-on-gke/image-provider-plugin/client"
	"github.com/ai-on-gke/image-provider-plugin/plugin"
	v1 "github.com/google/go-containerregistry/pkg/v1"
)

const testCookedErofsSHA = "sha256:fed9206fcd769a5613ee68a86900666007280b8719ecc44bce3e48f785d7e5a6"

func validSuperblock(blocks uint32, incompat uint32) []byte {
	sb := make([]byte, erofsSuperblockReadLen)
	binary.LittleEndian.PutUint32(sb[0:4], erofsSuperMagicV1)
	sb[12] = erofsExpectedBlkSzBits
	binary.LittleEndian.PutUint32(sb[36:40], blocks)
	binary.LittleEndian.PutUint32(sb[80:84], incompat)
	return sb
}

func makeCookedViewDir(t *testing.T, imgSize uint64, sb []byte, metaOverride func(*aceImageMeta), cfgJSON string) string {
	t.Helper()
	dir := t.TempDir()

	imgPath := filepath.Join(dir, aceImageFilename)
	f, err := os.Create(imgPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(int64(imgSize)); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if len(sb) > 0 {
		if _, err := f.WriteAt(sb, erofsSuperblockOffset); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	meta := aceImageMeta{
		SchemaVersion:    1,
		SourceImage:      "us-central1-docker.pkg.dev/proj/repo/base:v1",
		SourceDigest:     testImageDigest,
		FSType:           "erofs",
		ImageFile:        aceImageFilename,
		LogicalSizeBytes: imgSize,
		MetadataBytes:    4096,
		BlockSizeBytes:   erofsBlockSizeBytes,
		ImageSHA256:      testCookedErofsSHA,
	}
	if metaOverride != nil {
		metaOverride(&meta)
	}
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, aceMetaFilename), metaBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	if cfgJSON == "" {
		cfgJSON = `{"architecture":"amd64","os":"linux","config":{"Entrypoint":["/bin/python3"],"Cmd":["-m","http.server"],"WorkingDir":"/testbed","Env":["PATH=/usr/bin"],"User":"1000"}}`
	}
	if err := os.WriteFile(filepath.Join(dir, aceConfigFilename), []byte(cfgJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestValidateErofsSuperblock(t *testing.T) {
	const twoMiB = uint64(pmemImageAlignmentBytes)
	tests := []struct {
		name    string
		mutate  func([]byte)
		wantErr bool
	}{
		{name: "valid uncompressed"},
		{name: "valid chunked_file", mutate: func(sb []byte) { binary.LittleEndian.PutUint32(sb[80:84], erofsAllowedDAXIncomp) }},
		{name: "bad magic", mutate: func(sb []byte) { binary.LittleEndian.PutUint32(sb[0:4], 0xDEADBEEF) }, wantErr: true},
		{name: "bad blkszbits", mutate: func(sb []byte) { sb[12] = 13 }, wantErr: true},
		{name: "zero blocks", mutate: func(sb []byte) { binary.LittleEndian.PutUint32(sb[36:40], 0) }, wantErr: true},
		{name: "blocks overflow logical size", mutate: func(sb []byte) { binary.LittleEndian.PutUint32(sb[36:40], 513) }, wantErr: true},
		{name: "nonzero dirblkbits", mutate: func(sb []byte) { sb[erofsDirBlkBitsOffset] = 1 }, wantErr: true},
		{name: "unsupported incompat flag", mutate: func(sb []byte) { binary.LittleEndian.PutUint32(sb[80:84], 0x00000010) }, wantErr: true},
		{name: "nonzero extra_devices", mutate: func(sb []byte) { binary.LittleEndian.PutUint16(sb[86:88], 1) }, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sb := validSuperblock(100, 0)
			if tc.mutate != nil {
				tc.mutate(sb)
			}
			err := validateErofsSuperblock(sb, twoMiB)
			if (err != nil) != tc.wantErr {
				t.Errorf("validateErofsSuperblock error = %v, wantErr=%v", err, tc.wantErr)
			}
		})
	}
}

func TestValidateCookedErofsView(t *testing.T) {
	const twoMiB = uint64(pmemImageAlignmentBytes)

	t.Run("valid", func(t *testing.T) {
		dir := makeCookedViewDir(t, twoMiB, validSuperblock(64, erofsAllowedDAXIncomp), nil, "")
		got, err := validateCookedErofsView(dir, "sha256:fallback")
		if err != nil {
			t.Fatalf("validateCookedErofsView: %v", err)
		}
		if got.ImagePath != filepath.Join(dir, aceImageFilename) {
			t.Errorf("ImagePath = %q, want container_image.img inside dir", got.ImagePath)
		}
		if got.ImageDigest != testCookedErofsSHA {
			t.Errorf("ImageDigest = %q, want %q", got.ImageDigest, testCookedErofsSHA)
		}
		if got.Config == nil || got.Config.WorkingDir != "/testbed" || len(got.Config.Entrypoint) != 1 || got.Config.Entrypoint[0] != "/bin/python3" {
			t.Errorf("Config = %+v, want inner container_config.json values", got.Config)
		}
	})

	t.Run("valid via symlinked snapshotter view dir", func(t *testing.T) {
		realDir := makeCookedViewDir(t, twoMiB, validSuperblock(64, 0), nil, "")
		linkDir := filepath.Join(t.TempDir(), "fs")
		if err := os.Symlink(realDir, linkDir); err != nil {
			t.Fatal(err)
		}
		got, err := validateCookedErofsView(linkDir, "sha256:fallback")
		if err != nil {
			t.Fatalf("validateCookedErofsView(symlink view): %v", err)
		}
		wantDir, _ := filepath.EvalSymlinks(realDir)
		if got.ImagePath != filepath.Join(wantDir, aceImageFilename) {
			t.Errorf("ImagePath = %q, want %q", got.ImagePath, filepath.Join(wantDir, aceImageFilename))
		}
	})

	t.Run("fallback digest when image_sha256 omitted", func(t *testing.T) {
		dir := makeCookedViewDir(t, twoMiB, validSuperblock(64, 0), func(m *aceImageMeta) { m.ImageSHA256 = "" }, "")
		got, err := validateCookedErofsView(dir, "sha256:fallback")
		if err != nil {
			t.Fatalf("validateCookedErofsView: %v", err)
		}
		if got.ImageDigest != "sha256:fallback" {
			t.Errorf("ImageDigest = %q, want sha256:fallback", got.ImageDigest)
		}
	})

	t.Run("rejects symlink image file", func(t *testing.T) {
		dir := makeCookedViewDir(t, twoMiB, validSuperblock(64, 0), nil, "")
		img := filepath.Join(dir, aceImageFilename)
		target := filepath.Join(t.TempDir(), "real.img")
		if err := os.Rename(img, target); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, img); err != nil {
			t.Fatal(err)
		}
		if _, err := validateCookedErofsView(dir, "sha256:fallback"); err == nil {
			t.Fatal("accepted symlink container_image.img, want error")
		}
	})

	t.Run("rejects size mismatch", func(t *testing.T) {
		dir := makeCookedViewDir(t, twoMiB, validSuperblock(64, 0), func(m *aceImageMeta) {
			m.LogicalSizeBytes = 2 * twoMiB
		}, "")
		if _, err := validateCookedErofsView(dir, "sha256:fallback"); err == nil {
			t.Fatal("accepted mismatched size, want error")
		}
	})

	t.Run("rejects unaligned logical_size_bytes", func(t *testing.T) {
		dir := makeCookedViewDir(t, 4096*3, validSuperblock(3, 0), nil, "")
		if _, err := validateCookedErofsView(dir, "sha256:fallback"); err == nil {
			t.Fatal("accepted unaligned logical_size_bytes, want error")
		}
	})

	t.Run("rejects decoded NUL in container_config.json", func(t *testing.T) {
		cfg := `{"config":{"Env":["BAD=a\u0000b"]}}`
		dir := makeCookedViewDir(t, twoMiB, validSuperblock(64, 0), nil, cfg)
		if _, err := validateCookedErofsView(dir, "sha256:fallback"); err == nil {
			t.Fatal("accepted NUL byte in config, want error")
		}
	})

	t.Run("rejects bad image_sha256", func(t *testing.T) {
		dir := makeCookedViewDir(t, twoMiB, validSuperblock(64, 0), func(m *aceImageMeta) {
			m.ImageSHA256 = "sha256:not-64-hex"
		}, "")
		if _, err := validateCookedErofsView(dir, "sha256:fallback"); err == nil {
			t.Fatal("accepted bad image_sha256, want error")
		}
	})
}

func TestRiptideDriverErofsRouting(t *testing.T) {
	const cookedDiffID = "sha256:57b10b00647a712cf18f88cb2930cf1b3fbf6db514788a21498ae1a897e0ed9d"
	cookedViewDir := makeCookedViewDir(t, pmemImageAlignmentBytes, validSuperblock(64, erofsAllowedDAXIncomp), nil, "")

	snap := newFakeGCFSSnapshots(t)
	snap.mountDirs[cookedDiffID] = cookedViewDir

	const cookedRef = "us-central1-docker.pkg.dev/proj/repo/app:erofs"
	const normalRef = "us-central1-docker.pkg.dev/proj/repo/app:oci"
	kc := &fakeKeychain{}
	d, err := newRiptideDriver(config{
		KeychainClient:      kc,
		WarmupErofsMetadata: true,
		DriverOpts: []plugin.Option{
			plugin.WithWorkDir(filepath.Join(t.TempDir(), "work")),
			plugin.WithSnapshotsClient(snap),
			plugin.WithKeychain(staticKeychain{}),
			plugin.WithImageResolver(func(_ context.Context, ref string, _ *client.AuthConfig) (string, *v1.Config, []string, []string, error) {
				if ref == cookedRef {
					cfg := &v1.Config{
						Labels: map[string]string{
							aceCookedLabelKey: "true",
							aceFstypeLabelKey: "erofs",
						},
					}
					return testImageDigest, cfg, []string{cookedDiffID}, []string{cookedDiffID}, nil
				}
				return testImageDigest, &v1.Config{Entrypoint: []string{"/bin/sh"}}, testDiffIDs, []string{"sha256:aa", "sha256:bb"}, nil
			}),
		},
	})
	if err != nil {
		t.Fatalf("newRiptideDriver: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })

	ctx := t.Context()

	// Normal image is declined on LAYER_FORM_EROFS, accepted on LAYER_FORM_DIRS.
	if _, err := d.PrepareImage(ctx, &client.PrepareRequest{
		ImageRef: normalRef,
		LeaseID:  "norm-1",
		Form:     imageprovider.LayerForm_LAYER_FORM_EROFS,
	}); !errors.Is(err, client.ErrNotSupported) {
		t.Fatalf("normal image PrepareImage(EROFS) = %v, want ErrNotSupported", err)
	}
	normRes, err := d.PrepareImage(ctx, &client.PrepareRequest{
		ImageRef: normalRef,
		LeaseID:  "norm-1",
		Form:     imageprovider.LayerForm_LAYER_FORM_DIRS,
	})
	if err != nil {
		t.Fatalf("normal image PrepareImage(DIRS): %v", err)
	}
	if len(normRes.LayerDirs) != len(testDiffIDs) {
		t.Errorf("LayerDirs = %v, want %d dirs", normRes.LayerDirs, len(testDiffIDs))
	}

	// Cooked EROFS image is declined on LAYER_FORM_DIRS, accepted on LAYER_FORM_EROFS.
	if _, err := d.PrepareImage(ctx, &client.PrepareRequest{
		ImageRef: cookedRef,
		LeaseID:  "cooked-1",
		Form:     imageprovider.LayerForm_LAYER_FORM_DIRS,
	}); !errors.Is(err, client.ErrNotSupported) {
		t.Fatalf("cooked image PrepareImage(DIRS) = %v, want ErrNotSupported", err)
	}
	erofsRes, err := d.PrepareImage(ctx, &client.PrepareRequest{
		ImageRef: cookedRef,
		LeaseID:  "cooked-1",
		Form:     imageprovider.LayerForm_LAYER_FORM_EROFS,
	})
	if err != nil {
		t.Fatalf("cooked image PrepareImage(EROFS): %v", err)
	}
	if erofsRes.Form != imageprovider.LayerForm_LAYER_FORM_EROFS {
		t.Errorf("Form = %v, want LAYER_FORM_EROFS", erofsRes.Form)
	}
	if len(erofsRes.ErofsLayers) != 1 || erofsRes.ErofsLayers[0].Path != filepath.Join(cookedViewDir, aceImageFilename) || erofsRes.ErofsLayers[0].Digest != testCookedErofsSHA {
		t.Errorf("ErofsLayers = %+v, want container_image.img with %s", erofsRes.ErofsLayers, testCookedErofsSHA)
	}
	if erofsRes.Config == nil || erofsRes.Config.WorkingDir != "/testbed" || erofsRes.Config.User != "1000" {
		t.Errorf("Config = %+v, want inner container_config.json", erofsRes.Config)
	}
}
