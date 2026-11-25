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

package ocispec

import (
	"reflect"
	"strings"
	"testing"

	specs "github.com/opencontainers/runtime-spec/specs-go"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/sizing"
)

func TestShapeGVisorGivesEachActorItsOwnCgroupLeaf(t *testing.T) {
	shape := func(actorUID, containerName string) string {
		spec := &specs.Spec{}
		ShapeGVisor(spec, GVisorOptions{ActorUID: actorUID, ContainerName: containerName})
		return spec.Linux.CgroupsPath
	}

	first := shape("uid-a", SandboxID)
	second := shape("uid-b", SandboxID)
	if first == second {
		t.Errorf("two actors share the cgroup leaf %q", first)
	}
	if !strings.Contains(first, "uid-a") {
		t.Errorf("cgroupsPath %q does not name the actor", first)
	}
	// runsc interprets colons as systemd cgroup syntax.
	if strings.Contains(first, ":") {
		t.Errorf("cgroupsPath %q contains a colon", first)
	}

	if a, b := shape("uid-a", SandboxID), shape("uid-a", "app"); a == b {
		t.Errorf("two containers of one actor share the leaf %q", a)
	}
}

func TestGVisorCgroupLeafMatchesTheShapedPath(t *testing.T) {
	spec := &specs.Spec{}
	ShapeGVisor(spec, GVisorOptions{ActorUID: "uid-a", ContainerName: SandboxID})
	if want := "/" + GVisorCgroupLeaf("uid-a", SandboxID); spec.Linux.CgroupsPath != want {
		t.Errorf("shaped cgroupsPath = %q, want %q", spec.Linux.CgroupsPath, want)
	}
}

// runsc replaces /dev and /dev/pts with its own mounts and ignores mqueue
// mounts and the strictatime option, so ShapeGVisor drops them. nodev stays.
// /tmp is capped at half the memory limit when tmpfs.
func TestShapeGVisor_SystemMounts(t *testing.T) {
	const durableDir = "/node/actors/a/durable-dir"
	for _, tc := range []struct {
		name     string
		memory   int64
		mounts   []*ateworkerpb.VolumeMount
		wantAll  []specs.Mount
		wantEach []specs.Mount
	}{
		{
			name:   "memory limit",
			memory: 512 << 20,
			wantAll: []specs.Mount{
				{Destination: "/proc", Type: "proc", Source: "proc", Options: []string{"nosuid", "noexec", "nodev"}},
				{Destination: "/dev/shm", Type: "tmpfs", Source: "shm", Options: []string{"nosuid", "noexec", "nodev", "mode=1777", "size=65536k"}},
				{Destination: "/sys", Type: "sysfs", Source: "sysfs", Options: []string{"nosuid", "noexec", "nodev", "ro"}},
				{Destination: "/tmp", Type: "tmpfs", Source: "tmpfs", Options: []string{"nosuid", "nodev", "mode=1777", "size=268435456"}},
			},
		},
		{
			name:   "minimum positive memory limit",
			memory: 1,
			wantEach: []specs.Mount{
				{Destination: "/tmp", Type: "tmpfs", Source: "tmpfs", Options: []string{"nosuid", "nodev", "mode=1777", "size=1"}},
			},
		},
		{
			name:   "no memory limit",
			memory: 0,
			wantEach: []specs.Mount{
				{Destination: "/tmp", Type: "tmpfs", Source: "tmpfs", Options: []string{"nosuid", "nodev", "mode=1777"}},
			},
		},
		{
			name:   "volumes at /dev/mqueue and /tmp",
			memory: 512 << 20,
			mounts: []*ateworkerpb.VolumeMount{
				{Name: "mq", MountPath: "/dev/mqueue"},
				{Name: "tmp", MountPath: "/tmp"},
			},
			wantEach: []specs.Mount{
				{Destination: "/dev/mqueue", Type: "bind", Source: durableDir + "/mq", Options: []string{"bind", "rw", "nodev"}},
				{Destination: "/tmp", Type: "bind", Source: durableDir + "/tmp", Options: []string{"bind", "rw", "nodev"}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actorDirs := &ateworkerpb.ActorDirs{DurableDirVolumeMountsDir: durableDir}
			spec := Build(Options{
				ActorDirs: actorDirs,
				Container: &ateworkerpb.Container{
					ContainerSpec:          &ateworkerpb.ContainerSpec{Args: []string{"/app"}},
					DurableDirVolumeMounts: tc.mounts,
				},
			})
			ShapeGVisor(spec, GVisorOptions{ActorUID: "uid-a", ActorDirs: actorDirs, ContainerName: "app", Size: sizing.SandboxSize{MemoryBytes: tc.memory}})
			if tc.wantAll != nil && !reflect.DeepEqual(spec.Mounts, tc.wantAll) {
				t.Errorf("Mounts =\n%+v\nwant\n%+v", spec.Mounts, tc.wantAll)
			}
			for _, want := range tc.wantEach {
				if got := mountFor(t, spec, want.Destination); !reflect.DeepEqual(got, want) {
					t.Errorf("%s =\n%+v\nwant\n%+v", want.Destination, got, want)
				}
			}
		})
	}
}

func TestShapeGVisor_ErofsRootfs(t *testing.T) {
	spec := Build(Options{
		ActorUID: "uid-a",
		Container: &ateworkerpb.Container{
			ContainerSpec: &ateworkerpb.ContainerSpec{Args: []string{"/bin/sh"}},
		},
	})
	opts := GVisorOptions{
		ActorUID:       "uid-a",
		ContainerName:  "app",
		ErofsImagePath: "/var/lib/ate/image-plugin-cache/riptide/container_image.img",
		EtcFilesDir:    "/var/lib/ate/actors/uid-a/bundles/app/etc-bind/etc",
	}
	ShapeGVisor(spec, opts)
	// Shaping again must remain idempotent without duplicating /etc bind mounts.
	ShapeGVisor(spec, opts)

	wantAnn := map[string]string{
		"dev.gvisor.spec.rootfs.type":    "erofs",
		"dev.gvisor.spec.rootfs.source":  opts.ErofsImagePath,
		"dev.gvisor.spec.rootfs.overlay": "self",
	}
	for k, want := range wantAnn {
		if got := spec.Annotations[k]; got != want {
			t.Errorf("annotation[%q] = %q, want %q", k, got, want)
		}
	}

	var resolvCount, hostsCount int
	for _, m := range spec.Mounts {
		switch m.Destination {
		case "/etc/resolv.conf":
			resolvCount++
			want := specs.Mount{
				Destination: "/etc/resolv.conf",
				Type:        "bind",
				Source:      opts.EtcFilesDir + "/resolv.conf",
				Options:     []string{"bind", "ro", "nodev"},
			}
			if !reflect.DeepEqual(m, want) {
				t.Errorf("/etc/resolv.conf mount = %+v, want %+v", m, want)
			}
		case "/etc/hosts":
			hostsCount++
			want := specs.Mount{
				Destination: "/etc/hosts",
				Type:        "bind",
				Source:      opts.EtcFilesDir + "/hosts",
				Options:     []string{"bind", "ro", "nodev"},
			}
			if !reflect.DeepEqual(m, want) {
				t.Errorf("/etc/hosts mount = %+v, want %+v", m, want)
			}
		}
	}
	if resolvCount != 1 || hostsCount != 1 {
		t.Errorf("got resolvCount=%d hostsCount=%d, want 1 each", resolvCount, hostsCount)
	}
}
