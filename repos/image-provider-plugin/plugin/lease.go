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
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	imageprovider "github.com/ai-on-gke/image-provider-plugin/api/imageprovider/v1alpha1"
	"github.com/ai-on-gke/image-provider-plugin/client"
)

// listableMaxInterval caps the backoff between listability checks.
const listableMaxInterval = 50 * time.Millisecond

var (
	// errLeaseConflict reports a lease ID that is held for another image.
	errLeaseConflict = errors.New("lease ID is held for another image")

	// errLeaseMismatch reports a release whose image digest is not the
	// lease's.
	errLeaseMismatch = errors.New("release does not match the lease")

	// errLeaseNotHeld reports a lease ID the driver does not hold.
	errLeaseNotHeld = errors.New("lease is not held")

	// errErofsDigestMismatch wraps ErrNotSupported for caller-specific digest
	// pinning failures so they do not poison the driver's decline cache.
	errErofsDigestMismatch = fmt.Errorf("erofs digests mismatch: %w", client.ErrNotSupported)
)

// stoppingLocked reports whether the driver takes no new leases.
func (d *Driver) stoppingLocked() bool {
	return d.closed || d.draining
}

// PrepareImage mounts the image's layers and takes the lease req.LeaseID on
// them. If the driver already holds the lease, it returns the image again
// without taking another. Concurrent calls for one image share a single
// preparation. A mounted image is reused. It returns errLeaseConflict when
// the lease is held for another image, and an error wrapping
// client.ErrNotSupported when the snapshotter declines the image, declined it
// within the decline TTL, or the driver is shutting down.
func (d *Driver) PrepareImage(ctx context.Context, req *client.PrepareRequest) (*client.PrepareResult, error) {
	if req == nil || req.ImageRef == "" {
		return nil, errors.New("image reference is required")
	}
	if req.LeaseID == "" {
		return nil, errors.New("lease ID is required")
	}
	if d.selfRenewal > 0 && req.AuthConfig != nil {
		// The driver reads the registry with its own keychain only.
		r := *req
		r.AuthConfig = nil
		req = &r
	}
	ref := req.ImageRef
	form := normalizeForm(req.Form)
	if !d.SupportsForm(form) {
		return nil, fmt.Errorf("layer form %v is not supported by provider %s: %w", form, d.name, client.ErrNotSupported)
	}
	key := leaseKey{ref: ref, form: form}

	d.mu.Lock()
	for {
		if d.stoppingLocked() {
			d.mu.Unlock()
			return nil, fmt.Errorf("plugin is shutting down: %w", client.ErrNotSupported)
		}
		if held, ok := d.leaseRefs[req.LeaseID]; ok && held != key {
			d.mu.Unlock()
			return nil, fmt.Errorf("lease %q is held for image %s: %w", req.LeaseID, held, errLeaseConflict)
		}
		if flight, ok := d.inflight[key]; ok {
			d.mu.Unlock()
			select {
			case <-flight.done:
				if flight.err != nil {
					return nil, flight.err
				}
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			d.mu.Lock()
			continue
		}
		if swept, ok := d.sweeping[d.imageWorkDir(ref, form)]; ok {
			d.mu.Unlock()
			select {
			case <-swept:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			d.mu.Lock()
			continue
		}
		if lease, ok := d.leases[key]; ok && !lease.evicted && lease.config != nil {
			if leaseLayersExist(lease) {
				if form == imageprovider.LayerForm_LAYER_FORM_EROFS && len(req.RequiredErofsDigests) > 0 && !matchesErofsDigests(lease.erofsLayers, req.RequiredErofsDigests) {
					d.mu.Unlock()
					return nil, fmt.Errorf("for %s: %w", ref, errErofsDigestMismatch)
				}
				res := d.acquireLeaseLocked(lease, req.LeaseID)
				hook := d.warmHitHook
				d.mu.Unlock()
				if hook != nil {
					hook(ctx, CanonicalImageRef(ref, res.ImageDigest), req)
				}
				return res, nil
			}
			stopIdleTimer(lease)
			slog.WarnContext(ctx, "Layers of a leased image are missing; preparing it again",
				slog.String("provider", d.name),
				slog.String("image", ref),
				slog.String("form", form.String()))
		}
		if d.isDeclinedLocked(key, time.Now()) {
			d.mu.Unlock()
			return nil, fmt.Errorf("recently declined by the snapshotter: %w", client.ErrNotSupported)
		}
		break
	}
	// Hold the lease while the image is prepared, so a reconcile keeps it.
	_, held := d.leaseRefs[req.LeaseID]
	d.leaseRefs[req.LeaseID] = key
	flight := &inflightPrep{done: make(chan struct{})}
	d.inflight[key] = flight
	d.mu.Unlock()

	res, err := d.prepareImageCold(ctx, req)

	d.mu.Lock()
	if err != nil {
		if !held && d.leaseRefs[req.LeaseID] == key {
			delete(d.leaseRefs, req.LeaseID)
		}
		d.dropImagelessLeasesLocked(key)
	}
	if errors.Is(err, client.ErrNotSupported) && !errors.Is(err, errErofsDigestMismatch) && d.declineTTL > 0 {
		d.declined[key] = time.Now().Add(d.declineTTL)
	}
	flight.err = err
	delete(d.inflight, key)
	close(flight.done)
	d.notifyDrainedLocked()
	d.mu.Unlock()
	return res, err
}

// acquireLeaseLocked takes the lease leaseID on a mounted image.
func (d *Driver) acquireLeaseLocked(lease *imageLease, leaseID string) *client.PrepareResult {
	stopIdleTimer(lease)
	d.leaseRefs[leaseID] = lease.key()
	cfg := *lease.config
	return &client.PrepareResult{
		ImageDigest:  lease.digest,
		Config:       &cfg,
		Form:         normalizeForm(lease.form),
		LayerDirs:    slices.Clone(lease.layers),
		ErofsLayers:  slices.Clone(lease.erofsLayers),
		ProviderName: d.name,
	}
}

// leaseCountLocked returns the number of leases held on key.
func (d *Driver) leaseCountLocked(key leaseKey) int {
	n := 0
	for _, k := range d.leaseRefs {
		if k == key {
			n++
		}
	}
	return n
}

func stopIdleTimer(lease *imageLease) {
	if lease.idleTimer != nil {
		lease.idleTimer.Stop()
		lease.idleTimer = nil
	}
}

// layersExist reports whether every layer's mount directory still exists.
func layersExist(layers []string) bool {
	if len(layers) == 0 {
		return false
	}
	for _, l := range layers {
		if _, err := os.Stat(l); err != nil {
			return false
		}
	}
	return true
}

func erofsLayersExist(layers []client.ErofsLayer) bool {
	if len(layers) == 0 {
		return false
	}
	for _, l := range layers {
		fi, err := os.Stat(l.Path)
		if err != nil || !fi.Mode().IsRegular() {
			return false
		}
	}
	return true
}

func leaseLayersExist(lease *imageLease) bool {
	if normalizeForm(lease.form) == imageprovider.LayerForm_LAYER_FORM_EROFS {
		return erofsLayersExist(lease.erofsLayers)
	}
	return layersExist(lease.layers)
}

func matchesErofsDigests(layers []client.ErofsLayer, want []string) bool {
	if len(layers) != len(want) {
		return false
	}
	for i := range layers {
		if layers[i].Digest != want[i] {
			return false
		}
	}
	return true
}

// imageWorkDir returns ref's directory under the work dir for form.
// LAYER_FORM_DIRS keeps the legacy directory key for backwards compatibility.
func (d *Driver) imageWorkDir(ref string, form imageprovider.LayerForm) string {
	dirKey := SanitizePathKey(ref)
	if normalizeForm(form) == imageprovider.LayerForm_LAYER_FORM_EROFS {
		dirKey += "-erofs"
	}
	return filepath.Join(d.workDir, dirKey)
}

func (d *Driver) prepareImageCold(ctx context.Context, req *client.PrepareRequest) (*client.PrepareResult, error) {
	start := time.Now()
	ref := req.ImageRef
	form := normalizeForm(req.Form)
	key := leaseKey{ref: ref, form: form}
	snapClient, err := d.getClient()
	if err != nil {
		return nil, err
	}

	d.mu.Lock()
	meta := d.resolvedMeta[ref]
	d.mu.Unlock()
	if meta == nil {
		digest, cfg, diffIDs, layerDigests, err := d.imageResolver(ctx, ref, req.AuthConfig)
		if err != nil && d.selfRenewal > 0 {
			// The plugin's own credentials cannot read the image, so
			// it could not keep reading it either.
			return nil, fmt.Errorf("resolving image %s with the plugin's credentials: %v: %w", ref, err, client.ErrNotSupported)
		}
		if err != nil {
			return nil, fmt.Errorf("resolving image %s: %w", ref, err)
		}
		if cfg == nil {
			return nil, fmt.Errorf("resolving image %s: no image config", ref)
		}
		meta = &resolvedImageMeta{digest: digest, config: cfg, diffIDs: diffIDs, layerDigests: layerDigests}
		// Cache image metadata immediately so if a LAYER_FORM_EROFS check declines a
		// standard image, the follow-up LAYER_FORM_DIRS call skips the registry fetch.
		canonicalRef := CanonicalImageRef(ref, meta.digest)
		d.mu.Lock()
		d.resolvedMeta[ref] = meta
		d.resolvedMeta[canonicalRef] = meta
		d.mu.Unlock()
	}
	if len(meta.diffIDs) == 0 {
		return nil, fmt.Errorf("image %s has no layers", ref)
	}

	canonicalRef := CanonicalImageRef(ref, meta.digest)
	imageWorkDir := d.imageWorkDir(ref, form)
	cfgCopy := *meta.config
	env := &MountEnv{
		Driver:               d,
		Client:               snapClient,
		Snapshotter:          d.snapshotterName,
		ImageRef:             ref,
		CanonicalRef:         canonicalRef,
		ImageDigest:          meta.digest,
		ImageWorkDir:         imageWorkDir,
		Form:                 form,
		Config:               &cfgCopy,
		AuthConfig:           req.AuthConfig,
		ChainInfos:           ComputeChainIDs(meta.diffIDs),
		LayerDigests:         meta.layerDigests,
		RequiredErofsDigests: slices.Clone(req.RequiredErofsDigests),
	}

	mounted, err := d.layerMounter(ctx, env)
	rollback := func() {
		d.teardownWorkDir(context.WithoutCancel(ctx), imageWorkDir, mounted)
	}
	if err != nil {
		rollback()
		return nil, err
	}
	if mounted == nil {
		rollback()
		return nil, fmt.Errorf("provider %s mounted no layers for %s", d.name, ref)
	}

	var layerDirs []string
	var erofsLayers []client.ErofsLayer
	if form == imageprovider.LayerForm_LAYER_FORM_EROFS {
		if len(mounted.ErofsLayers) == 0 {
			rollback()
			return nil, fmt.Errorf("provider %s returned no EROFS layers for %s", d.name, ref)
		}
		if len(req.RequiredErofsDigests) > 0 && !matchesErofsDigests(mounted.ErofsLayers, req.RequiredErofsDigests) {
			rollback()
			return nil, fmt.Errorf("for %s: %w", ref, errErofsDigestMismatch)
		}
		if len(mounted.MountDirs) > 0 {
			if layerDirs, err = d.waitListable(ctx, mounted.MountDirs); err != nil {
				rollback()
				return nil, err
			}
		}
		erofsLayers = slices.Clone(mounted.ErofsLayers)
	} else {
		if len(mounted.MountDirs) == 0 {
			rollback()
			return nil, fmt.Errorf("provider %s mounted no layers for %s", d.name, ref)
		}
		if layerDirs, err = d.waitListable(ctx, mounted.MountDirs); err != nil {
			rollback()
			return nil, err
		}
	}

	resultCfg := meta.config
	if mounted.ConfigOverride != nil {
		resultCfg = mounted.ConfigOverride
	}

	if err := os.MkdirAll(imageWorkDir, 0o755); err != nil {
		rollback()
		return nil, fmt.Errorf("creating image work directory: %w", err)
	}
	if err := writeLeaseMetadata(imageWorkDir, &persistedLease{
		ImageRef:     ref,
		Form:         form,
		Digest:       meta.digest,
		Config:       resultCfg,
		DiffIDs:      meta.diffIDs,
		LayerDigests: meta.layerDigests,
		SnapshotKeys: mounted.SnapshotKeys,
		LayerDirs:    layerDirs,
		ErofsLayers:  erofsLayers,
	}); err != nil {
		rollback()
		return nil, fmt.Errorf("writing lease metadata: %w", err)
	}

	d.mu.Lock()
	var staleKeys []string
	if prev, ok := d.leases[key]; ok {
		// The previous lease lost its layers. Its holders now hold this one.
		stopIdleTimer(prev)
		prev.evicted = true
		staleKeys = prev.snapshotKeys
	}
	d.leases[key] = &imageLease{
		imageRef:     ref,
		form:         form,
		digest:       meta.digest,
		config:       resultCfg,
		snapshotKeys: mounted.SnapshotKeys,
		layers:       layerDirs,
		erofsLayers:  erofsLayers,
		workDir:      imageWorkDir,
	}
	d.mu.Unlock()

	nsCtx := d.WithNamespaceContext(context.WithoutCancel(ctx))
	for _, key := range staleKeys {
		RemoveSnapshot(nsCtx, snapClient, d.snapshotterName, key)
	}

	slog.InfoContext(ctx, "Prepared image",
		slog.String("provider", d.name),
		slog.String("image", ref),
		slog.String("form", form.String()),
		slog.String("digest", meta.digest),
		slog.Int("layers", len(layerDirs)),
		slog.Int("erofsLayers", len(erofsLayers)),
		slog.Duration("duration", time.Since(start)))

	cfg := *resultCfg
	return &client.PrepareResult{
		ImageDigest:  meta.digest,
		Config:       &cfg,
		Form:         form,
		LayerDirs:    slices.Clone(layerDirs),
		ErofsLayers:  slices.Clone(erofsLayers),
		ProviderName: d.name,
	}, nil
}

// waitListable waits for each mount dir to become listable and returns them
// as the image's lowerdirs, bottom-most first.
func (d *Driver) waitListable(ctx context.Context, mountDirs []string) ([]string, error) {
	errs := make([]error, len(mountDirs))
	if i := slices.Index(mountDirs, ""); i >= 0 {
		return nil, fmt.Errorf("empty mount directory for layer %d", i)
	}
	var wg sync.WaitGroup
	for i, mountDir := range mountDirs {
		wg.Go(func() {
			if err := d.probeListable(ctx, mountDir); err != nil {
				errs[i] = fmt.Errorf("layer %d: %w", i, err)
			}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return slices.Clone(mountDirs), nil
}

// probeListable waits until mountDir can be listed. A new FUSE or kernel
// mount can take a moment to show up in this mount namespace, so it polls
// with a short backoff.
func (d *Driver) probeListable(ctx context.Context, mountDir string) error {
	if d.listableTimeout <= 0 {
		return nil
	}
	deadline := time.Now().Add(d.listableTimeout)
	interval := 2 * time.Millisecond
	for {
		_, err := os.ReadDir(mountDir)
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("mount %q not listable within %s: %w", mountDir, d.listableTimeout, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
		interval = min(2*interval, listableMaxInterval)
	}
}

// ReleaseImage releases the lease req.LeaseID. It returns errLeaseMismatch
// if req.ImageDigest is not the leased image's digest. When the image's last
// lease goes, the image stays mounted for the idle TTL, or is unmounted
// right away when the TTL is zero or the driver is shutting down. Releasing
// a lease the driver does not hold does nothing. ReconcileImages cleans up
// after a restart.
func (d *Driver) ReleaseImage(ctx context.Context, req *client.ReleaseRequest) error {
	if req == nil || req.LeaseID == "" {
		return errors.New("lease ID is required")
	}

	d.mu.Lock()
	var lease *imageLease
	for {
		key, ok := d.leaseRefs[req.LeaseID]
		if !ok {
			d.mu.Unlock()
			return nil
		}
		if flight, ok := d.inflight[key]; ok {
			d.mu.Unlock()
			select {
			case <-flight.done:
			case <-ctx.Done():
				return ctx.Err()
			}
			d.mu.Lock()
			continue
		}
		if req.Form != imageprovider.LayerForm_LAYER_FORM_UNSPECIFIED && normalizeForm(req.Form) != key.form {
			d.mu.Unlock()
			return fmt.Errorf("lease %q is in form %s, not %s: %w", req.LeaseID, key.form, req.Form, errLeaseMismatch)
		}
		lease = d.leases[key]
		if req.ImageDigest != "" && lease.digest != req.ImageDigest {
			d.mu.Unlock()
			return fmt.Errorf("lease %q is on image digest %s, not %s: %w", req.LeaseID, lease.digest, req.ImageDigest, errLeaseMismatch)
		}
		delete(d.leaseRefs, req.LeaseID)
		if d.leaseCountLocked(key) > 0 {
			d.mu.Unlock()
			return nil
		}
		if d.leaseIdleTTL > 0 && !d.stoppingLocked() {
			stopIdleTimer(lease)
			idle := lease
			lease.idleTimer = time.AfterFunc(d.leaseIdleTTL, func() {
				d.evictIdleLease(idle)
			})
			d.mu.Unlock()
			return nil
		}
		break
	}
	flight := d.beginLeaseTeardownLocked(lease)
	d.mu.Unlock()
	d.finishLeaseTeardown(ctx, lease, flight)
	return nil
}

// RefreshAuth gives the credentials in req to the auth refresh hook, with
// req.ImageRef set to the image of the lease req.LeaseID. A self-renewing
// driver ignores them. It waits for a preparation of the image in flight. It
// returns an error wrapping errLeaseNotHeld when the driver does not hold the
// lease, and never takes one.
func (d *Driver) RefreshAuth(ctx context.Context, req *client.RefreshRequest) (imageprovider.AuthRefresh, error) {
	if req == nil || req.LeaseID == "" {
		return d.authRefresh, errors.New("lease ID is required")
	}

	d.mu.Lock()
	var key leaseKey
	var digest string
	for {
		var ok bool
		key, ok = d.leaseRefs[req.LeaseID]
		if !ok {
			d.mu.Unlock()
			return d.authRefresh, fmt.Errorf("lease %q: %w", req.LeaseID, errLeaseNotHeld)
		}
		if flight, ok := d.inflight[key]; ok {
			d.mu.Unlock()
			select {
			case <-flight.done:
			case <-ctx.Done():
				return d.authRefresh, ctx.Err()
			}
			d.mu.Lock()
			continue
		}
		digest = d.leases[key].digest
		break
	}
	hook := d.authRefreshHook
	d.mu.Unlock()

	if hook == nil || d.selfRenewal > 0 {
		// A self-renewing driver reads the registry with its own keychain.
		return d.authRefresh, nil
	}
	hookReq := *req
	hookReq.ImageRef = key.ref
	if err := hook(ctx, CanonicalImageRef(key.ref, digest), &hookReq); err != nil {
		return d.authRefresh, fmt.Errorf("refreshing credentials of lease %q: %w", req.LeaseID, err)
	}
	return d.authRefresh, nil
}

// beginLeaseTeardownLocked removes lease from the driver and marks its image
// in flight, so PrepareImage and ReleaseImage wait for the teardown.
func (d *Driver) beginLeaseTeardownLocked(lease *imageLease) *inflightPrep {
	lease.evicted = true
	stopIdleTimer(lease)
	for k, l := range d.leases {
		if l == lease {
			delete(d.leases, k)
		}
	}
	flight := &inflightPrep{done: make(chan struct{})}
	d.inflight[lease.key()] = flight
	return flight
}

// finishLeaseTeardown removes the lease's views and work dir.
func (d *Driver) finishLeaseTeardown(ctx context.Context, lease *imageLease, flight *inflightPrep) {
	d.teardownWorkDir(context.WithoutCancel(ctx), lease.workDir, &MountedLayers{SnapshotKeys: lease.snapshotKeys})

	key := lease.key()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.inflight[key] == flight {
		delete(d.inflight, key)
	}
	d.dropImagelessLeasesLocked(key)
	close(flight.done)
	d.notifyDrainedLocked()
}

// teardownWorkDir runs the teardown hook, removes the snapshots in mounted,
// and removes workDir.
func (d *Driver) teardownWorkDir(ctx context.Context, workDir string, mounted *MountedLayers) {
	if d.workDirTeardownHook != nil {
		d.workDirTeardownHook(workDir)
	}
	if mounted != nil && (len(mounted.SnapshotKeys) > 0 || len(mounted.CommittedKeys) > 0) {
		if snapClient, err := d.getClient(); err != nil {
			slog.WarnContext(ctx, "Failed to connect to snapshotter to remove snapshots",
				slog.String("provider", d.name),
				slog.Any("err", err))
		} else {
			nsCtx := d.WithNamespaceContext(ctx)
			for _, key := range mounted.SnapshotKeys {
				RemoveSnapshot(nsCtx, snapClient, d.snapshotterName, key)
			}
			// Remove committed snapshots child first.
			for _, key := range slices.Backward(mounted.CommittedKeys) {
				RemoveSnapshot(nsCtx, snapClient, d.snapshotterName, key)
			}
		}
	}
	if err := os.RemoveAll(workDir); err != nil {
		slog.WarnContext(ctx, "Failed to remove image work dir",
			slog.String("provider", d.name),
			slog.String("workDir", workDir),
			slog.Any("err", err))
	}
}

// evictIdleLease unmounts lease when its idle TTL expires, unless it was
// leased again or replaced.
func (d *Driver) evictIdleLease(lease *imageLease) {
	key := lease.key()
	d.mu.Lock()
	for {
		if d.closed || lease.evicted || d.leases[key] != lease || d.leaseCountLocked(key) > 0 {
			d.mu.Unlock()
			return
		}
		flight, ok := d.inflight[key]
		if !ok {
			break
		}
		d.mu.Unlock()
		<-flight.done
		d.mu.Lock()
	}
	flight := d.beginLeaseTeardownLocked(lease)
	d.mu.Unlock()
	d.finishLeaseTeardown(context.Background(), lease, flight)
}

// Close stops the idle timers and the self renewal loop, and closes the
// snapshotter connection. It leaves images mounted, so a restarted plugin
// can reconcile them.
func (d *Driver) Close() error {
	if d.stopRenewal != nil {
		d.stopRenewal()
		<-d.renewalDone
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = true
	for _, l := range d.leases {
		stopIdleTimer(l)
	}
	if d.conn != nil {
		err := d.conn.Close()
		d.conn = nil
		return err
	}
	return nil
}
