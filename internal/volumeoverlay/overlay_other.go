//go:build !linux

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

package volumeoverlay

import (
	"context"
	"errors"
)

type unsupportedManager struct{}

// NewManager returns a stub Manager on non-Linux hosts.
func NewManager() Manager {
	return unsupportedManager{}
}

func (unsupportedManager) Mount(context.Context, MountConfig) (MountStats, error) {
	return MountStats{}, errors.New("volumeoverlay: host overlayfs mounts are only supported on Linux")
}

func (unsupportedManager) Unmount(context.Context, UnmountConfig) error {
	return errors.New("volumeoverlay: host overlayfs mounts are only supported on Linux")
}
