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

package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"path/filepath"
	"sync"
	"testing"

	imageprovider "github.com/ai-on-gke/image-provider-plugin/api/imageprovider/v1alpha1"
	"github.com/ai-on-gke/image-provider-plugin/client"
	"github.com/google/go-containerregistry/pkg/authn"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type fakeServer struct {
	imageprovider.UnimplementedImageProviderPluginServer

	canProvideResp *imageprovider.CanProvideResponse
	prepareResp    *imageprovider.PrepareImageResponse
	prepareErr     error
	refreshResp    *imageprovider.RefreshAuthResponse
	refreshErr     error

	mu             sync.Mutex
	lastAuth       *imageprovider.RegistryAuth
	lastForm       imageprovider.LayerForm
	lastLeaseID    string
	lastReqDigests []string
	lastRelease    *imageprovider.ReleaseImageRequest
	lastReconcile  *imageprovider.ReconcileImagesRequest
	lastRefresh    *imageprovider.RefreshAuthRequest
}

func (s *fakeServer) CanProvide(_ context.Context, req *imageprovider.CanProvideRequest) (*imageprovider.CanProvideResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastAuth = req.GetAuth()
	s.lastForm = req.GetForm()
	return s.canProvideResp, nil
}

func (s *fakeServer) PrepareImage(_ context.Context, req *imageprovider.PrepareImageRequest) (*imageprovider.PrepareImageResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastAuth = req.GetAuth()
	s.lastForm = req.GetForm()
	s.lastLeaseID = req.GetLeaseId()
	s.lastReqDigests = req.GetRequiredErofsDigests()
	if s.prepareErr != nil {
		return nil, s.prepareErr
	}
	return s.prepareResp, nil
}

func (s *fakeServer) RefreshAuth(_ context.Context, req *imageprovider.RefreshAuthRequest) (*imageprovider.RefreshAuthResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastRefresh = req
	if s.refreshErr != nil {
		return nil, s.refreshErr
	}
	return s.refreshResp, nil
}

func (s *fakeServer) ReleaseImage(_ context.Context, req *imageprovider.ReleaseImageRequest) (*imageprovider.ReleaseImageResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastRelease = req
	return &imageprovider.ReleaseImageResponse{}, nil
}

func (s *fakeServer) ReconcileImages(_ context.Context, req *imageprovider.ReconcileImagesRequest) (*imageprovider.ReconcileImagesResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastReconcile = req
	return &imageprovider.ReconcileImagesResponse{}, nil
}

type staticKeychain struct {
	username string
	password string
}

func (k staticKeychain) Resolve(_ authn.Resource) (authn.Authenticator, error) {
	return authn.FromConfig(authn.AuthConfig{
		Username: k.username,
		Password: k.password,
	}), nil
}

// startFakeServer serves srv on a temporary socket and returns a client for it.
func startFakeServer(t *testing.T, srv *fakeServer) *client.GRPCClient {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "image-provider.sock")
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen unix %s: %v", sock, err)
	}
	grpcSrv := grpc.NewServer()
	imageprovider.RegisterImageProviderPluginServer(grpcSrv, srv)
	go func() {
		_ = grpcSrv.Serve(lis)
	}()
	t.Cleanup(grpcSrv.Stop)

	c, err := client.NewGRPCClient(sock)
	if err != nil {
		t.Fatalf("NewGRPCClient: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestGRPCClientCanProvide(t *testing.T) {
	tests := []struct {
		name           string
		canProvide     bool
		state          imageprovider.PluginState
		wantCanProvide bool
	}{
		{name: "serving", canProvide: true, state: imageprovider.PluginState_PLUGIN_STATE_SERVING, wantCanProvide: true},
		{name: "serving but declines image", canProvide: false, state: imageprovider.PluginState_PLUGIN_STATE_SERVING, wantCanProvide: false},
		{name: "draining", canProvide: true, state: imageprovider.PluginState_PLUGIN_STATE_DRAINING, wantCanProvide: false},
		{name: "unspecified", canProvide: true, state: imageprovider.PluginState_PLUGIN_STATE_UNSPECIFIED, wantCanProvide: false},
		{name: "unknown value", canProvide: true, state: imageprovider.PluginState(99), wantCanProvide: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeServer{
				canProvideResp: &imageprovider.CanProvideResponse{
					CanProvide:   tc.canProvide,
					ProviderName: "nydus",
					State:        tc.state,
				},
			}
			c := startFakeServer(t, fake)

			ok, err := c.CanProvide(t.Context(), &client.PrepareRequest{ImageRef: "example.com/app:v1"})
			if err != nil {
				t.Fatalf("CanProvide: %v", err)
			}
			if ok != tc.wantCanProvide {
				t.Errorf("CanProvide = %v, want %v", ok, tc.wantCanProvide)
			}
			if fake.lastForm != imageprovider.LayerForm_LAYER_FORM_DIRS {
				t.Errorf("CanProvide sent form %v, want LAYER_FORM_DIRS", fake.lastForm)
			}
			state, err := c.State(t.Context())
			if err != nil {
				t.Fatalf("State: %v", err)
			}
			if state != tc.state {
				t.Errorf("State = %v, want %v", state, tc.state)
			}
			if c.Name() != "nydus" {
				t.Errorf("Name = %q, want %q", c.Name(), "nydus")
			}
		})
	}
}

func TestGRPCClientCanProvideNoSocket(t *testing.T) {
	c, err := client.NewGRPCClient(filepath.Join(t.TempDir(), "missing.sock"))
	if err != nil {
		t.Fatalf("NewGRPCClient: %v", err)
	}
	defer c.Close()

	ok, err := c.CanProvide(t.Context(), &client.PrepareRequest{ImageRef: "example.com/app:v1"})
	if err != nil || ok {
		t.Errorf("CanProvide = (%v, %v), want (false, nil)", ok, err)
	}
	state, err := c.State(t.Context())
	if err != nil || state != imageprovider.PluginState_PLUGIN_STATE_UNSPECIFIED {
		t.Errorf("State = (%v, %v), want (UNSPECIFIED, nil)", state, err)
	}
}

func TestGRPCClientPrepareImage(t *testing.T) {
	cfgJSON, err := json.Marshal(v1.Config{
		Entrypoint: []string{"/bin/sh"},
		Env:        []string{"FOO=bar"},
	})
	if err != nil {
		t.Fatal(err)
	}
	fake := &fakeServer{
		prepareResp: &imageprovider.PrepareImageResponse{
			ImageDigest:  "sha256:abc123",
			ConfigJson:   cfgJSON,
			ProviderName: "riptide",
			Layers: &imageprovider.PrepareImageResponse_LayerDirs{
				LayerDirs: &imageprovider.LayerDirs{Dirs: []string{"/layers/1", "/layers/2"}},
			},
		},
	}
	c := startFakeServer(t, fake)

	ctx := client.WithKeychainContext(t.Context(), staticKeychain{
		username: "_token",
		password: "secretpassword",
	})
	res, err := c.PrepareImage(ctx, &client.PrepareRequest{ImageRef: "gcr.io/proj/image:v1", LeaseID: "actor-1/app"})
	if err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	if fake.lastLeaseID != "actor-1/app" {
		t.Errorf("PrepareImage sent lease ID %q, want actor-1/app", fake.lastLeaseID)
	}
	if res.ImageDigest != "sha256:abc123" {
		t.Errorf("ImageDigest = %q, want sha256:abc123", res.ImageDigest)
	}
	if len(res.LayerDirs) != 2 || res.LayerDirs[0] != "/layers/1" {
		t.Errorf("LayerDirs = %v, want [/layers/1 /layers/2]", res.LayerDirs)
	}
	if res.Config == nil || len(res.Config.Entrypoint) != 1 || res.Config.Entrypoint[0] != "/bin/sh" {
		t.Errorf("Config = %+v, want entrypoint /bin/sh", res.Config)
	}
	if res.ProviderName != "riptide" {
		t.Errorf("ProviderName = %q, want riptide", res.ProviderName)
	}
	if fake.lastForm != imageprovider.LayerForm_LAYER_FORM_DIRS {
		t.Errorf("PrepareImage sent form %v, want LAYER_FORM_DIRS", fake.lastForm)
	}
	if fake.lastAuth.GetUsername() != "_token" || fake.lastAuth.GetPassword() != "secretpassword" || fake.lastAuth.GetServerAddress() != "gcr.io" {
		t.Errorf("auth sent = %v, want keychain credentials for gcr.io", fake.lastAuth)
	}
}

func TestGRPCClientPrepareImageErrors(t *testing.T) {
	tests := []struct {
		name             string
		resp             *imageprovider.PrepareImageResponse
		err              error
		wantNotSupported bool
	}{
		{name: "failed precondition", err: status.Error(codes.FailedPrecondition, "no streaming index"), wantNotSupported: true},
		{name: "unimplemented", err: status.Error(codes.Unimplemented, "not served"), wantNotSupported: true},
		{name: "internal", err: status.Error(codes.Internal, "boom")},
		{name: "bad config", resp: &imageprovider.PrepareImageResponse{ConfigJson: []byte("{")}},
		{name: "no layers", resp: &imageprovider.PrepareImageResponse{ImageDigest: "sha256:abc123"}},
		{name: "wrong form", resp: &imageprovider.PrepareImageResponse{
			ImageDigest: "sha256:abc123",
			Layers:      &imageprovider.PrepareImageResponse_Rootfs{Rootfs: &imageprovider.Rootfs{Dir: "/rootfs"}},
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := startFakeServer(t, &fakeServer{prepareResp: tc.resp, prepareErr: tc.err})
			_, err := c.PrepareImage(t.Context(), &client.PrepareRequest{ImageRef: "docker.io/library/alpine:latest"})
			if err == nil {
				t.Fatal("PrepareImage succeeded, want error")
			}
			if got := errors.Is(err, client.ErrNotSupported); got != tc.wantNotSupported {
				t.Errorf("errors.Is(%v, ErrNotSupported) = %v, want %v", err, got, tc.wantNotSupported)
			}
		})
	}
}

func TestGRPCClientReleaseImage(t *testing.T) {
	fake := &fakeServer{}
	c := startFakeServer(t, fake)

	if err := c.ReleaseImage(t.Context(), &client.ReleaseRequest{LeaseID: "actor-1/app", ImageDigest: "sha256:111"}); err != nil {
		t.Fatalf("ReleaseImage: %v", err)
	}
	want := &imageprovider.ReleaseImageRequest{
		LeaseId:     "actor-1/app",
		ImageDigest: "sha256:111",
		Form:        imageprovider.LayerForm_LAYER_FORM_DIRS,
	}
	if !proto.Equal(fake.lastRelease, want) {
		t.Errorf("released %v, want %v", fake.lastRelease, want)
	}
}

func TestGRPCClientReconcileImages(t *testing.T) {
	fake := &fakeServer{}
	c := startFakeServer(t, fake)

	err := c.ReconcileImages(t.Context(), []*client.ActiveLease{{
		LeaseID:     "actor-1/app",
		ImageRef:    "example.com/app:v1",
		ImageDigest: "sha256:111",
	}})
	if err != nil {
		t.Fatalf("ReconcileImages: %v", err)
	}
	want := &imageprovider.ReconcileImagesRequest{ActiveLeases: []*imageprovider.ActiveLease{{
		LeaseId:     "actor-1/app",
		ImageRef:    "example.com/app:v1",
		ImageDigest: "sha256:111",
		Form:        imageprovider.LayerForm_LAYER_FORM_DIRS,
	}}}
	if !proto.Equal(fake.lastReconcile, want) {
		t.Errorf("reconciled %v, want %v", fake.lastReconcile, want)
	}
}

var errKeychain = errors.New("credential provider failed")

type failingKeychain struct{}

func (failingKeychain) Resolve(authn.Resource) (authn.Authenticator, error) {
	return nil, errKeychain
}

func TestGRPCClientRefreshAuth(t *testing.T) {
	creds := staticKeychain{username: "_token", password: "fresh"}
	sent := &imageprovider.RefreshAuthRequest{
		LeaseId: "actor-1/app",
		Auth:    &imageprovider.RegistryAuth{Username: "_token", Password: "fresh", ServerAddress: "gcr.io"},
	}
	for _, tc := range []struct {
		name     string
		keychain authn.Keychain
		resp     *imageprovider.RefreshAuthResponse
		err      error
		want     imageprovider.AuthRefresh
		wantErr  error
		wantSent *imageprovider.RefreshAuthRequest
	}{
		{
			name:     "keychain credentials",
			keychain: creds,
			resp:     &imageprovider.RefreshAuthResponse{AuthRefresh: imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED},
			want:     imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED,
			wantSent: sent,
		},
		{
			name:     "lease not held",
			keychain: creds,
			err:      status.Error(codes.NotFound, "lease is not held"),
			wantErr:  client.ErrLeaseNotHeld,
			wantSent: sent,
		},
		{
			name:     "plugin without RefreshAuth",
			keychain: creds,
			err:      status.Error(codes.Unimplemented, "unknown method"),
			wantErr:  client.ErrNotSupported,
			wantSent: sent,
		},
		{
			// A failed lookup must not send the plugin empty credentials.
			name:     "keychain fails",
			keychain: failingKeychain{},
			wantErr:  errKeychain,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeServer{refreshResp: tc.resp, refreshErr: tc.err}
			c := startFakeServer(t, fake)
			ctx := client.WithKeychainContext(t.Context(), tc.keychain)
			got, err := c.RefreshAuth(ctx, &client.RefreshRequest{ImageRef: "gcr.io/proj/image:v1", LeaseID: "actor-1/app"})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("RefreshAuth error = %v, want %v", err, tc.wantErr)
			}
			if got != tc.want {
				t.Errorf("RefreshAuth = %v, want %v", got, tc.want)
			}
			if !proto.Equal(fake.lastRefresh, tc.wantSent) {
				t.Errorf("RefreshAuth sent %v, want %v", fake.lastRefresh, tc.wantSent)
			}
		})
	}
}

func TestGRPCClientErofsRoundTrip(t *testing.T) {
	cfgJSON, err := json.Marshal(v1.Config{Entrypoint: []string{"/bin/agent"}})
	if err != nil {
		t.Fatal(err)
	}
	const erofsDigest = "sha256:fed9206fcd769a5613ee68a86900666007280b8719ecc44bce3e48f785d7e5a6"
	fake := &fakeServer{
		canProvideResp: &imageprovider.CanProvideResponse{
			CanProvide:   true,
			ProviderName: "riptide",
			State:        imageprovider.PluginState_PLUGIN_STATE_SERVING,
		},
		prepareResp: &imageprovider.PrepareImageResponse{
			ImageDigest:  "sha256:abc123",
			ConfigJson:   cfgJSON,
			ProviderName: "riptide",
			Layers: &imageprovider.PrepareImageResponse_ErofsLayers{
				ErofsLayers: &imageprovider.ErofsLayers{
					Layers: []*imageprovider.ErofsLayer{
						{Path: "/var/lib/ate/riptide/container_image.img", Digest: erofsDigest},
					},
				},
			},
		},
	}
	c := startFakeServer(t, fake)

	ok, err := c.CanProvide(t.Context(), &client.PrepareRequest{
		ImageRef: "example.com/app:erofs",
		Form:     imageprovider.LayerForm_LAYER_FORM_EROFS,
	})
	if err != nil || !ok {
		t.Fatalf("CanProvide(EROFS) = (%v, %v), want (true, nil)", ok, err)
	}
	if fake.lastForm != imageprovider.LayerForm_LAYER_FORM_EROFS {
		t.Errorf("CanProvide sent form %v, want LAYER_FORM_EROFS", fake.lastForm)
	}

	res, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef:             "example.com/app:erofs",
		LeaseID:              "actor-1/app",
		Form:                 imageprovider.LayerForm_LAYER_FORM_EROFS,
		RequiredErofsDigests: []string{erofsDigest},
	})
	if err != nil {
		t.Fatalf("PrepareImage(EROFS): %v", err)
	}
	if fake.lastForm != imageprovider.LayerForm_LAYER_FORM_EROFS {
		t.Errorf("PrepareImage sent form %v, want LAYER_FORM_EROFS", fake.lastForm)
	}
	if len(fake.lastReqDigests) != 1 || fake.lastReqDigests[0] != erofsDigest {
		t.Errorf("RequiredErofsDigests sent = %v, want [%s]", fake.lastReqDigests, erofsDigest)
	}
	if res.Form != imageprovider.LayerForm_LAYER_FORM_EROFS {
		t.Errorf("result Form = %v, want LAYER_FORM_EROFS", res.Form)
	}
	if len(res.ErofsLayers) != 1 || res.ErofsLayers[0].Path != "/var/lib/ate/riptide/container_image.img" || res.ErofsLayers[0].Digest != erofsDigest {
		t.Errorf("ErofsLayers = %+v, want single layer with digest %s", res.ErofsLayers, erofsDigest)
	}

	if err := c.ReleaseImage(t.Context(), &client.ReleaseRequest{
		LeaseID:     "actor-1/app",
		ImageDigest: "sha256:abc123",
		Form:        imageprovider.LayerForm_LAYER_FORM_EROFS,
	}); err != nil {
		t.Fatalf("ReleaseImage(EROFS): %v", err)
	}
	if fake.lastRelease.GetForm() != imageprovider.LayerForm_LAYER_FORM_EROFS {
		t.Errorf("ReleaseImage sent form %v, want LAYER_FORM_EROFS", fake.lastRelease.GetForm())
	}

	if err := c.ReconcileImages(t.Context(), []*client.ActiveLease{{
		LeaseID:      "actor-1/app",
		ImageRef:     "example.com/app:erofs",
		ImageDigest:  "sha256:abc123",
		Form:         imageprovider.LayerForm_LAYER_FORM_EROFS,
		ErofsDigests: []string{erofsDigest},
	}}); err != nil {
		t.Fatalf("ReconcileImages(EROFS): %v", err)
	}
	gotLease := fake.lastReconcile.GetActiveLeases()[0]
	if gotLease.GetForm() != imageprovider.LayerForm_LAYER_FORM_EROFS || len(gotLease.GetErofsDigests()) != 1 || gotLease.GetErofsDigests()[0] != erofsDigest {
		t.Errorf("ReconcileImages sent %v, want EROFS lease with digest %s", gotLease, erofsDigest)
	}
}
