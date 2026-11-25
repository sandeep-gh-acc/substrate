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

package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	imageprovider "github.com/ai-on-gke/image-provider-plugin/api/imageprovider/v1alpha1"
	"github.com/ai-on-gke/image-provider-plugin/client"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const testErofsDigest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func newErofsTestFile(t *testing.T, dir string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, "container_image.img")
	if err := os.WriteFile(p, make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestDriverErofsLifecycleAndReconcile(t *testing.T) {
	imgDir := filepath.Join(t.TempDir(), "view")
	imgPath := newErofsTestFile(t, imgDir)

	mounter := func(_ context.Context, env *MountEnv) (*MountedLayers, error) {
		if env.Form != imageprovider.LayerForm_LAYER_FORM_EROFS {
			return nil, fmt.Errorf("unexpected form %v: %w", env.Form, client.ErrNotSupported)
		}
		return &MountedLayers{
			MountDirs: []string{imgDir},
			ErofsLayers: []client.ErofsLayer{{
				Path:   imgPath,
				Digest: testErofsDigest,
			}},
			ConfigOverride: &v1.Config{
				Entrypoint: []string{"/bin/cooked"},
				WorkingDir: "/testbed",
			},
			SnapshotKeys: []string{"erofs-view-key"},
		}, nil
	}

	d, snap := newTestDriver(t,
		WithLeaseIdleTTL(0),
		WithDrainTimeout(10*time.Millisecond),
		WithSupportedForms(imageprovider.LayerForm_LAYER_FORM_DIRS, imageprovider.LayerForm_LAYER_FORM_EROFS),
		WithLayerMounter(mounter),
	)
	c, _, _, _ := startServer(t, d)
	ctx := t.Context()
	const ref = "example.com/cooked:erofs"

	ok, err := c.CanProvide(ctx, &client.PrepareRequest{
		ImageRef: ref,
		Form:     imageprovider.LayerForm_LAYER_FORM_EROFS,
	})
	if err != nil || !ok {
		t.Fatalf("CanProvide(EROFS) = (%v, %v), want (true, nil)", ok, err)
	}

	res, err := c.PrepareImage(ctx, &client.PrepareRequest{
		ImageRef: ref,
		LeaseID:  "lease-1",
		Form:     imageprovider.LayerForm_LAYER_FORM_EROFS,
	})
	if err != nil {
		t.Fatalf("PrepareImage(EROFS): %v", err)
	}
	if res.Form != imageprovider.LayerForm_LAYER_FORM_EROFS {
		t.Errorf("Form = %v, want LAYER_FORM_EROFS", res.Form)
	}
	if len(res.ErofsLayers) != 1 || res.ErofsLayers[0].Path != imgPath || res.ErofsLayers[0].Digest != testErofsDigest {
		t.Errorf("ErofsLayers = %+v, want [%s %s]", res.ErofsLayers, imgPath, testErofsDigest)
	}
	if res.Config == nil || len(res.Config.Entrypoint) != 1 || res.Config.Entrypoint[0] != "/bin/cooked" || res.Config.WorkingDir != "/testbed" {
		t.Errorf("Config = %+v, want ConfigOverride", res.Config)
	}

	// Warm hit requiring wrong EROFS digest returns ErrNotSupported without
	// declining subsequent prepares.
	if _, err := c.PrepareImage(ctx, &client.PrepareRequest{
		ImageRef:             ref,
		LeaseID:              "lease-bad-digest",
		Form:                 imageprovider.LayerForm_LAYER_FORM_EROFS,
		RequiredErofsDigests: []string{"sha256:bbbb"},
	}); !errors.Is(err, client.ErrNotSupported) {
		t.Fatalf("PrepareImage(mismatched digest) = %v, want ErrNotSupported", err)
	}
	if _, err := c.PrepareImage(ctx, &client.PrepareRequest{
		ImageRef:             ref,
		LeaseID:              "lease-2",
		Form:                 imageprovider.LayerForm_LAYER_FORM_EROFS,
		RequiredErofsDigests: []string{testErofsDigest},
	}); err != nil {
		t.Fatalf("PrepareImage(matching digest) after mismatch: %v", err)
	}

	// Cross-form reuse of held lease ID fails with AlreadyExists, and release
	// with wrong form fails with InvalidArgument.
	s := NewServer(d)
	if _, err := s.PrepareImage(ctx, &imageprovider.PrepareImageRequest{
		ImageRef: ref,
		LeaseId:  "lease-1",
		Form:     imageprovider.LayerForm_LAYER_FORM_DIRS,
	}); status.Code(err) != codes.AlreadyExists {
		t.Errorf("cross-form PrepareImage code = %v, want AlreadyExists", status.Code(err))
	}
	if _, err := s.ReleaseImage(ctx, &imageprovider.ReleaseImageRequest{
		LeaseId:     "lease-1",
		ImageDigest: testDigest,
		Form:        imageprovider.LayerForm_LAYER_FORM_DIRS,
	}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("cross-form ReleaseImage code = %v, want InvalidArgument", status.Code(err))
	}

	// Restart driver and reconcile keeping lease-1 (matching digest), dropping
	// lease-bad (mismatched digest).
	workDir := d.imageWorkDir(ref, imageprovider.LayerForm_LAYER_FORM_EROFS)
	if !exists(filepath.Join(workDir, leaseMetadataFile)) {
		t.Fatalf("missing lease.json in %s", workDir)
	}
	_ = d.Close()

	nd := restartDriver(t, d, snap,
		WithLeaseIdleTTL(0),
		WithSupportedForms(imageprovider.LayerForm_LAYER_FORM_DIRS, imageprovider.LayerForm_LAYER_FORM_EROFS),
		WithLayerMounter(mounter),
	)
	if err := nd.ReconcileImages(ctx, []*client.ActiveLease{
		{
			LeaseID:      "lease-1",
			ImageRef:     ref,
			ImageDigest:  testDigest,
			Form:         imageprovider.LayerForm_LAYER_FORM_EROFS,
			ErofsDigests: []string{testErofsDigest},
		},
		{
			LeaseID:      "lease-bad",
			ImageRef:     ref,
			ImageDigest:  testDigest,
			Form:         imageprovider.LayerForm_LAYER_FORM_EROFS,
			ErofsDigests: []string{"sha256:mismatch"},
		},
	}); err != nil {
		t.Fatalf("ReconcileImages: %v", err)
	}
	if got := leaseCountForm(nd, ref, imageprovider.LayerForm_LAYER_FORM_EROFS); got != 1 {
		t.Fatalf("reconciled EROFS lease count = %d, want 1", got)
	}

	if err := nd.ReleaseImage(ctx, &client.ReleaseRequest{
		LeaseID:     "lease-1",
		ImageDigest: testDigest,
		Form:        imageprovider.LayerForm_LAYER_FORM_EROFS,
	}); err != nil {
		t.Fatalf("ReleaseImage(lease-1): %v", err)
	}
	if exists(workDir) {
		t.Errorf("work dir %s still exists after last release", workDir)
	}
}

func TestDriverDeclineIndependentPerFormAndCachesResolve(t *testing.T) {
	var resolves atomic.Int32
	resolver := func(ctx context.Context, ref string, auth *client.AuthConfig) (string, *v1.Config, []string, []string, error) {
		resolves.Add(1)
		return staticResolver(testDiffIDs)(ctx, ref, auth)
	}
	d, _ := newTestDriver(t,
		WithDeclineTTL(time.Minute),
		WithImageResolver(resolver),
		WithSupportedForms(imageprovider.LayerForm_LAYER_FORM_DIRS, imageprovider.LayerForm_LAYER_FORM_EROFS),
		WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
			if env.Form == imageprovider.LayerForm_LAYER_FORM_EROFS {
				return nil, fmt.Errorf("not an erofs image: %w", client.ErrNotSupported)
			}
			return StandardMountLayers(ctx, env)
		}),
	)
	const ref = "example.com/normal:v1"

	// Probing EROFS first declines it for EROFS only.
	if _, err := d.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef: ref,
		LeaseID:  "a",
		Form:     imageprovider.LayerForm_LAYER_FORM_EROFS,
	}); !errors.Is(err, client.ErrNotSupported) {
		t.Fatalf("PrepareImage(EROFS) = %v, want ErrNotSupported", err)
	}

	okErofs, err := d.CanProvide(t.Context(), &client.PrepareRequest{
		ImageRef: ref,
		Form:     imageprovider.LayerForm_LAYER_FORM_EROFS,
	})
	if err != nil || okErofs {
		t.Fatalf("CanProvide(EROFS) after decline = (%v, %v), want (false, nil)", okErofs, err)
	}
	okDirs, err := d.CanProvide(t.Context(), &client.PrepareRequest{
		ImageRef: ref,
		Form:     imageprovider.LayerForm_LAYER_FORM_DIRS,
	})
	if err != nil || !okDirs {
		t.Fatalf("CanProvide(DIRS) after EROFS decline = (%v, %v), want (true, nil)", okDirs, err)
	}

	// Fallback PrepareImage(DIRS) succeeds without calling resolver a second time.
	res, err := d.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef: ref,
		LeaseID:  "a",
		Form:     imageprovider.LayerForm_LAYER_FORM_DIRS,
	})
	if err != nil {
		t.Fatalf("PrepareImage(DIRS) fallback: %v", err)
	}
	if len(res.LayerDirs) != 2 {
		t.Errorf("LayerDirs = %v, want 2 layers", res.LayerDirs)
	}
	if got := resolves.Load(); got != 1 {
		t.Errorf("imageResolver calls = %d, want 1 (cached across EROFS->DIRS fallback)", got)
	}
}

func TestDriverErofsColdDigestMismatchDoesNotDecline(t *testing.T) {
	imgDir := filepath.Join(t.TempDir(), "view")
	imgPath := newErofsTestFile(t, imgDir)

	d, _ := newTestDriver(t,
		WithDeclineTTL(time.Minute),
		WithSupportedForms(imageprovider.LayerForm_LAYER_FORM_EROFS),
		WithLayerMounter(func(_ context.Context, _ *MountEnv) (*MountedLayers, error) {
			return &MountedLayers{
				MountDirs:   []string{imgDir},
				ErofsLayers: []client.ErofsLayer{{Path: imgPath, Digest: testErofsDigest}},
			}, nil
		}),
	)
	const ref = "example.com/cooked:erofs"

	_, err := d.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef:             ref,
		LeaseID:              "a",
		Form:                 imageprovider.LayerForm_LAYER_FORM_EROFS,
		RequiredErofsDigests: []string{"sha256:wrong"},
	})
	if !errors.Is(err, client.ErrNotSupported) {
		t.Fatalf("PrepareImage(wrong digest) = %v, want ErrNotSupported", err)
	}

	// Must not be stuck in declined cache for subsequent valid call.
	res, err := d.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef:             ref,
		LeaseID:              "b",
		Form:                 imageprovider.LayerForm_LAYER_FORM_EROFS,
		RequiredErofsDigests: []string{testErofsDigest},
	})
	if err != nil {
		t.Fatalf("PrepareImage(right digest) after mismatch: %v", err)
	}
	if len(res.ErofsLayers) != 1 || res.ErofsLayers[0].Digest != testErofsDigest {
		t.Errorf("ErofsLayers = %+v, want %s", res.ErofsLayers, testErofsDigest)
	}
}
