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
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	imageprovider "github.com/ai-on-gke/image-provider-plugin/api/imageprovider/v1alpha1"
	providerclient "github.com/ai-on-gke/image-provider-plugin/client"
	providermock "github.com/ai-on-gke/image-provider-plugin/client/mock"
	"github.com/google/go-containerregistry/pkg/authn"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/imagecache"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateletpb"
)

const testStreamedDigest = "sha256:1111111111111111111111111111111111111111111111111111111111111111"

// streamedLayerDir makes a lowerdir as a plugin returns it.
func streamedLayerDir(t *testing.T) string {
	t.Helper()
	return t.TempDir()
}

func streamedResult(layerDir string) *providerclient.PrepareResult {
	return &providerclient.PrepareResult{
		ImageDigest:  testStreamedDigest,
		Config:       &v1.Config{Entrypoint: []string{"/bin/streamed"}},
		LayerDirs:    []string{layerDir},
		ProviderName: "nydus",
	}
}

// providerOutcome returns the outcome ate.imageprovider.requests recorded, or
// "" if it recorded nothing.
func providerOutcome(t *testing.T, reader *sdkmetric.ManualReader) string {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != imageProviderRequestsMetric {
				continue
			}
			sum := m.Data.(metricdata.Sum[int64])
			if len(sum.DataPoints) != 1 {
				t.Fatalf("%s has %d datapoints, want 1", m.Name, len(sum.DataPoints))
			}
			v, _ := sum.DataPoints[0].Attributes.Value(ateattr.ImageProviderOutcomeKey)
			return v.AsString()
		}
	}
	return ""
}

func TestImageSourceEnsure(t *testing.T) {
	host := imageVolumeTestRegistry(t)
	ref := pushTestImage(t, host+"/app:v1", singleFileLayer(t, "app-bin", "hello"))
	keychain := authn.NewMultiKeychain()

	for _, tc := range []struct {
		name string
		// noProvider leaves imageSource.provider nil.
		noProvider bool
		// gateOff leaves the ImageProviderPlugin preview gate off.
		gateOff bool
		// cached pulls ref into the cache first.
		cached     bool
		canProvide func(context.Context, *providerclient.PrepareRequest) (bool, error)
		prepare    func(context.Context, *providerclient.PrepareRequest) (*providerclient.PrepareResult, error)
		// result is what prepare returns when it is nil.
		result       func(layerDir string) *providerclient.PrepareResult
		wantStreamed bool
		wantOutcome  string
		wantPrepares int
		wantReleases int
	}{{
		name:       "no provider",
		noProvider: true,
	}, {
		name:    "gate off",
		gateOff: true,
		result:  streamedResult,
	}, {
		name:         "provider serves the image",
		result:       streamedResult,
		wantStreamed: true,
		wantOutcome:  ateattr.ImageProviderOutcomeSuccess,
		wantPrepares: 1,
	}, {
		name:   "digest ref already cached",
		cached: true,
		result: streamedResult,
	}, {
		name:        "provider declines",
		canProvide:  func(context.Context, *providerclient.PrepareRequest) (bool, error) { return false, nil },
		wantOutcome: ateattr.ImageProviderOutcomeFallback,
	}, {
		name: "CanProvide fails",
		canProvide: func(context.Context, *providerclient.PrepareRequest) (bool, error) {
			return false, errors.New("unavailable")
		},
		wantOutcome: ateattr.ImageProviderOutcomeFallback,
	}, {
		name: "PrepareImage not supported",
		prepare: func(context.Context, *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
			return nil, providerclient.ErrNotSupported
		},
		wantOutcome:  ateattr.ImageProviderOutcomeFallback,
		wantPrepares: 1,
		wantReleases: 1,
	}, {
		name: "PrepareImage fails",
		prepare: func(context.Context, *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
			return nil, errors.New("boom")
		},
		wantOutcome:  ateattr.ImageProviderOutcomeFallback,
		wantPrepares: 1,
		wantReleases: 1,
	}, {
		name: "result without config is released",
		result: func(layerDir string) *providerclient.PrepareResult {
			res := streamedResult(layerDir)
			res.Config = nil
			return res
		},
		wantOutcome:  ateattr.ImageProviderOutcomeFallback,
		wantPrepares: 1,
		wantReleases: 1,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.gateOff {
				preview.InitForTest(t)
			} else {
				preview.InitForTest(t, string(preview.GateImageProviderPlugin))
			}
			ctx := t.Context()
			inst, reader := newTestInstruments(t)
			images := imageSource{cache: newImageVolumeStore(t), keychain: keychain, authModes: &providerAuthModes{}, instruments: inst}
			if tc.cached {
				if _, err := images.cache.EnsureImage(ctx, ref); err != nil {
					t.Fatal(err)
				}
			}
			provider := providermock.New("nydus")
			provider.CanProvideFunc = tc.canProvide
			layerDir := streamedLayerDir(t)
			provider.PrepareImageFunc = tc.prepare
			if tc.prepare == nil && tc.result != nil {
				provider.PrepareImageFunc = func(ctx context.Context, _ *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
					if providerclient.KeychainFromContext(ctx) == nil {
						t.Error("PrepareImage got no keychain in its context")
					}
					return tc.result(layerDir), nil
				}
			}
			if !tc.noProvider {
				images.provider = provider
			}

			const leaseID = "actor-1/app"
			img, err := images.ensure(ctx, ref, leaseID)
			if err != nil {
				t.Fatalf("ensure: %v", err)
			}
			wantLease := ""
			if tc.wantStreamed {
				wantLease = leaseID
			}
			if img.LeaseID != wantLease {
				t.Errorf("LeaseID = %q, want %q", img.LeaseID, wantLease)
			}
			for _, r := range provider.PrepareCalls {
				if r.LeaseID != leaseID {
					t.Errorf("PrepareImage lease = %q, want %q", r.LeaseID, leaseID)
				}
			}
			// A failed PrepareImage returns no digest to release with.
			wantDigest := testStreamedDigest
			if tc.prepare != nil {
				wantDigest = ""
			}
			for _, r := range provider.ReleaseCalls {
				if r.LeaseID != leaseID || r.ImageDigest != wantDigest {
					t.Errorf("released %+v, want lease %q on %q", r, leaseID, wantDigest)
				}
			}
			if tc.wantStreamed {
				if !slices.Equal(img.ProviderDirs, []string{layerDir}) || len(img.LayerDirs) != 0 || img.Digest.String() != testStreamedDigest {
					t.Errorf("image = %+v, want the provider's layers and digest", img)
				}
			} else if _, err := os.Stat(filepath.Join(img.LayerDirs[0], "fs", "app-bin")); err != nil {
				t.Errorf("image is not from the cache: %v", err)
			}
			if got := len(provider.PrepareCalls); got != tc.wantPrepares {
				t.Errorf("PrepareImage calls = %d, want %d", got, tc.wantPrepares)
			}
			if got := len(provider.ReleaseCalls); got != tc.wantReleases {
				t.Errorf("ReleaseImage calls = %d, want %d", got, tc.wantReleases)
			}
			if got := providerOutcome(t, reader); got != tc.wantOutcome {
				t.Errorf("recorded outcome = %q, want %q", got, tc.wantOutcome)
			}
		})
	}
}

// prepareOCIDirectory records the provider's leases in the overlay spec, and
// returns them when it fails.
func TestPrepareOCIDirectoryProviderLeases(t *testing.T) {
	preview.InitForTest(t, string(preview.GateImageProviderPlugin))
	useTempNodeDirs(t)
	host := imageVolumeTestRegistry(t)
	ref := pushTestImage(t, host+"/app:v1", singleFileLayer(t, "app-bin", "hello"))
	volRef := pushTestImage(t, host+"/models:v1", singleFileLayer(t, "weights", "w"))
	volumes := []*ateletpb.Volume{{Name: "models", Image: &ateletpb.ImageVolumeSource{Reference: volRef}}}
	mounts := []*ateletpb.VolumeMount{{Name: "models", MountPath: "/models"}}

	layerDir := streamedLayerDir(t)
	provider := providermock.New("nydus")
	provider.PrepareImageFunc = func(context.Context, *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
		return streamedResult(layerDir), nil
	}
	images := imageSource{cache: newImageVolumeStore(t), provider: provider, authModes: &providerAuthModes{}}

	// Two containers of one actor take a lease each on the same images.
	for _, ctr := range []string{"app", "sidecar"} {
		if _, _, err := prepareOCIDirectory(t.Context(), images, "actor-1", ctr, ref, volumes, mounts); err != nil {
			t.Fatalf("prepareOCIDirectory(%s): %v", ctr, err)
		}
		spec, err := imagecache.ReadSpec(ateletpath.OCIBundlePath("actor-1", ctr))
		if err != nil {
			t.Fatal(err)
		}
		if want := "actor-1/" + ctr; spec.ImageRef != ref || spec.LeaseID != want {
			t.Errorf("spec image = %q lease %q, want %q lease %q", spec.ImageRef, spec.LeaseID, ref, want)
		}
		if want := "actor-1/" + ctr + "/models"; len(spec.ImageVolumes) != 1 || spec.ImageVolumes[0].ImageRef != volRef || spec.ImageVolumes[0].LeaseID != want {
			t.Errorf("spec image volumes = %+v, want %q lease %q", spec.ImageVolumes, volRef, want)
		}
	}
	if len(provider.ReleaseCalls) != 0 {
		t.Errorf("ReleaseImage calls = %d after success, want 0", len(provider.ReleaseCalls))
	}

	// A WORKDIR that is not absolute fails the container after both images
	// were prepared, so both leases go back.
	badRef := pushTestImageWithConfig(t, host+"/bad:v1", v1.Config{WorkingDir: "relative"}, singleFileLayer(t, "x", "x"))
	provider.PrepareImageFunc = func(_ context.Context, req *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
		res := streamedResult(layerDir)
		if req.ImageRef == badRef {
			res.Config = &v1.Config{WorkingDir: "relative"}
		}
		return res, nil
	}
	if _, _, err := prepareOCIDirectory(t.Context(), images, "actor-2", "app", badRef, volumes, mounts); err == nil {
		t.Fatal("prepareOCIDirectory with a relative WORKDIR succeeded, want an error")
	}
	var released []string
	for _, r := range provider.ReleaseCalls {
		released = append(released, r.LeaseID+"@"+r.ImageDigest)
	}
	slices.Sort(released)
	if want := []string{"actor-2/app/models@" + testStreamedDigest, "actor-2/app@" + testStreamedDigest}; !slices.Equal(released, want) {
		t.Errorf("released %v, want %v", released, want)
	}
}

// releaseProviderLeases returns the leases the actor's overlay specs record,
// once. It does so with the ImageProviderPlugin preview gate off, so turning
// the gate off does not strand the plugin's leases.
func TestReleaseProviderLeases(t *testing.T) {
	preview.InitForTest(t)
	useTempNodeDirs(t)
	const actorUID = "actor-1"
	for name, spec := range map[string]*imagecache.OverlaySpec{
		"app": {
			ImageRef:    "registry.example/app:1",
			ImageDigest: "sha256:aaa",
			LeaseID:     "actor-1/app",
			LowerDirs:   []string{"/plugin/layer-0"},
			ImageVolumes: []imagecache.ImageVolumeOverlay{
				{Name: "models", ImageRef: "registry.example/models:1", ImageDigest: "sha256:bbb", LeaseID: "actor-1/app/models", LowerDirs: []string{"/plugin/layer-1"}},
				{Name: "tools", ImageRef: "registry.example/tools:1", StoreLayers: []string{"/cache/layer-2"}},
			},
		},
		"sidecar": {ImageRef: "registry.example/sidecar:1", StoreLayers: []string{"/cache/layer-3"}},
	} {
		bundle := ateletpath.OCIBundlePath(actorUID, name)
		if err := os.MkdirAll(bundle, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := imagecache.WriteSpec(bundle, spec); err != nil {
			t.Fatal(err)
		}
	}
	provider := providermock.New("nydus")
	s := &Atelet{imageProvider: provider}

	s.releaseProviderLeases(t.Context(), actorUID)
	var released []string
	for _, r := range provider.ReleaseCalls {
		released = append(released, r.LeaseID+"@"+r.ImageDigest)
	}
	slices.Sort(released)
	if want := []string{"actor-1/app/models@sha256:bbb", "actor-1/app@sha256:aaa"}; !slices.Equal(released, want) {
		t.Errorf("released %v, want %v", released, want)
	}

	s.releaseProviderLeases(t.Context(), actorUID)
	if got := len(provider.ReleaseCalls); got != 2 {
		t.Errorf("ReleaseImage calls = %d after a second release, want 2", got)
	}
}

func TestImageSourceEnsureErofsAndFallback(t *testing.T) {
	preview.InitForTest(t, string(preview.GateImageProviderPlugin))
	useTempNodeDirs(t)
	const erofsDigest = "sha256:fed9206fcd769a5613ee68a86900666007280b8719ecc44bce3e48f785d7e5a6"
	imgPath := filepath.Join(t.TempDir(), "container_image.img")
	if err := os.WriteFile(imgPath, make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	layerDir := streamedLayerDir(t)

	provider := providermock.New("riptide")
	provider.SupportedForms = []imageprovider.LayerForm{
		imageprovider.LayerForm_LAYER_FORM_DIRS,
		imageprovider.LayerForm_LAYER_FORM_EROFS,
	}
	provider.PrepareImageFunc = func(_ context.Context, req *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
		if req.ImageRef == "example.com/cooked:erofs" && req.Form == imageprovider.LayerForm_LAYER_FORM_EROFS {
			return &providerclient.PrepareResult{
				ImageDigest:  testStreamedDigest,
				Config:       &v1.Config{Entrypoint: []string{"/bin/cooked"}, WorkingDir: "/testbed"},
				Form:         imageprovider.LayerForm_LAYER_FORM_EROFS,
				ErofsLayers:  []providerclient.ErofsLayer{{Path: imgPath, Digest: erofsDigest}},
				ProviderName: "riptide",
			}, nil
		}
		if req.Form == imageprovider.LayerForm_LAYER_FORM_EROFS {
			return nil, providerclient.ErrNotSupported
		}
		return streamedResult(layerDir), nil
	}

	images := imageSource{cache: newImageVolumeStore(t), provider: provider, authModes: &providerAuthModes{}}

	// Cooked EROFS image is served directly via LAYER_FORM_EROFS.
	img, cwd, err := prepareOCIDirectory(t.Context(), images, "actor-erofs", "app", "example.com/cooked:erofs", nil, nil)
	if err != nil {
		t.Fatalf("prepareOCIDirectory(erofs): %v", err)
	}
	if cwd != "/testbed" {
		t.Errorf("cwd = %q, want /testbed", cwd)
	}
	if len(img.ErofsLayers) != 1 || img.ErofsLayers[0].Path != imgPath || img.ErofsLayers[0].Digest != erofsDigest {
		t.Fatalf("img.ErofsLayers = %+v, want [%s %s]", img.ErofsLayers, imgPath, erofsDigest)
	}
	spec, err := imagecache.ReadSpec(ateletpath.OCIBundlePath("actor-erofs", "app"))
	if err != nil {
		t.Fatalf("ReadSpec: %v", err)
	}
	if spec.Version != 3 || len(spec.ErofsLayers) != 1 || spec.ErofsLayers[0].Path != imgPath || spec.ErofsLayers[0].Digest != erofsDigest {
		t.Errorf("spec = %+v, want v3 with erofs layer", spec)
	}

	// releaseProviderLeases sends Form == LAYER_FORM_EROFS.
	provider.ReleaseCalls = nil
	s := &Atelet{imageProvider: provider}
	s.releaseProviderLeases(t.Context(), "actor-erofs")
	if len(provider.ReleaseCalls) != 1 || provider.ReleaseCalls[0].Form != imageprovider.LayerForm_LAYER_FORM_EROFS {
		t.Errorf("ReleaseCalls = %+v, want single LAYER_FORM_EROFS release", provider.ReleaseCalls)
	}

	// Non-cooked image declines EROFS and transparently falls back to LAYER_FORM_DIRS.
	provider.PrepareCalls = nil
	normalImg, err := images.ensure(t.Context(), "example.com/normal:v1", "actor-norm/app")
	if err != nil {
		t.Fatalf("ensure(normal): %v", err)
	}
	if len(normalImg.ProviderDirs) != 1 || normalImg.ProviderDirs[0] != layerDir || len(normalImg.ErofsLayers) != 0 {
		t.Errorf("normalImg = %+v, want LAYER_FORM_DIRS fallback", normalImg)
	}
	if len(provider.PrepareCalls) != 2 ||
		provider.PrepareCalls[0].Form != imageprovider.LayerForm_LAYER_FORM_EROFS ||
		provider.PrepareCalls[1].Form != imageprovider.LayerForm_LAYER_FORM_DIRS {
		t.Errorf("PrepareCalls = %+v, want [EROFS, DIRS]", provider.PrepareCalls)
	}
}
