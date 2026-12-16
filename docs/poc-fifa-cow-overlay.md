# PoC: Copy-on-Write Actor Workspaces with Shared FiFA Volumes + Host `overlayfs`

> **Prototype branch:** Branched off shared external volumes (`PR #3332` / `shared-volumes/milestone-2`).

## Overview

This prototype enables instant, zero-copy Copy-on-Write (COW) workspaces for Substrate Actors using external storage (**Filestore VolumePools / FiFA** or any RWX + per-actor NFS CSI driver):

- **Shared read-only base (`lower_volume`)**: A pre-populated `READ_WRITE_MANY` `ExternalVolume` (`external.ref`) mounted concurrently across many actors and nodes.
- **Tiny per-actor delta (`upper_volume`)**: A dynamically provisioned per-actor `ExternalVolume` (`external.template`) storing a sparse `ext4` image file (`upper.ext4`, default 512 MiB logical, ~656 KiB physical allocation on first use).
- **Host Linux `overlayfs` (`overlay`)**: Mounted by `atelet` at `/var/lib/ate/actors/<uid>/volumes/<name>` with `index=off,metacopy=off` (and without `volatile` so deltas flush cleanly on suspend).
- **Zero changes to `ateworker`**: Because `atelet` mounts with `mountPropagation: Bidirectional` on `/var/lib/ate` and unprivileged `ateworker-gvisor` mounts with `HostToContainer`, the sandbox bind-mounts only the merged `overlay` volume (hiding raw `base` and `delta` mounts from the untrusted container).

## ActorTemplate Example

```yaml
volumes:
- name: base
  external:
    ref:
      name: shared-base
- name: delta
  external:
    template:
      storageClassName: substrate-volumepool-sc
      capacityBytes: 1073741824 # 1 GiB (matches VolumePool defaultVolumeQuotaMib)
- name: workspace
  overlay:
    lowerVolume: base
    upperVolume: delta
    imageSizeBytes: 536870912 # 512 MiB sparse ext4 upper image
containers:
- name: sandbox
  image: <pinned-image@sha256:...>
  volumeMounts:
  - name: workspace
    mountPath: /workspace
```

## Building & Deploying the PoC

1. Build and push the `atelet` base image with `e2fsprogs` (`mke2fs`) + `ca-certificates`:
   ```bash
   docker build --platform linux/amd64 -t <REPO>/atelet-base-e2fsprogs:v1 hack/atelet-base-e2fsprogs
   docker push <REPO>/atelet-base-e2fsprogs:v1
   ```
   Update `baseImageOverrides["go.ate.dev/substrate/cmd/atelet"]` in `.ko.yaml` to the pushed digest.
2. Deploy Substrate with `--preview=ExternalVolumes`:
   ```bash
   go run ./cmd/ate-setup deploy ate-system --preview=ExternalVolumes ...
   ```
3. Deploy the GCP Filestore CSI driver Substrate overlay bound to a Filestore VolumePool (`substrate-volumepool-sc`), register a seeded `RWX` `ExternalVolume` (`shared-base`), and create actors from a template declaring an `overlay` volume.

## Verification & Measured Latencies (GKE COS 6.12 + FiFA VolumePool + gVisor `20261116.0`)

- **Sparse delta overhead**: 512 MiB logical `upper.ext4` allocates **656 KiB** on FiFA NFS even when overlaying a 50+ MiB shared base tree.
- **1st resume (format + loop + ext4 + overlayfs)**: **193.8–251.5 ms** (`2.2–2.4 s` end-to-end incl. FiFA `CreateVolume` + gVisor cold boot).
- **Warm resume (same node)**: **96.1–146.8 ms** (`1.6–1.9 s` end-to-end incl. gVisor memory restore).
- **Cross-node migration resume**: **155.0 ms** (`2.18 s` end-to-end incl. GCS snapshot fetch + FiFA mount + gVisor restore).
- **Suspend teardown (`umount overlayfs` + `syncfs` + `umount ext4` + verified loop detach)**: **26.1–32.2 ms**.

## Production Hardening Follow-ups

1. Move loop-`ext4` + `overlayfs` mount/unmount out of `atelet` into a narrow privileged helper sidecar or CSI wrapper so `atelet` remains unprivileged.
2. Run `e2fsck -p` before mounting `upper.ext4` to recover cleanly from unclean node crashes, and reconcile stale loop devices on startup.
3. Pre-format a cached sparse template `upper.ext4` on local node storage to reduce first-resume formatting latency (~140 ms → ~15 ms).
4. Enforce `Readonly: true` (`MS_RDONLY`) on `lower_volume` mounts so host-side bugs cannot mutate shared base volumes.
