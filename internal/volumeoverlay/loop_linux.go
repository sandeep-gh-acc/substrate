//go:build linux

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
	"errors"
	"fmt"
	"os"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	loopControlPath  = "/dev/loop-control"
	loopMajor        = 7
	miscMajor        = 10
	loopControlMinor = 237

	// Linux <linux/loop.h> ioctl constants.
	ioctlLoopSetFD       = 0x4C00
	ioctlLoopClrFD       = 0x4C01
	ioctlLoopSetStatus64 = 0x4C04
	ioctlLoopGetStatus64 = 0x4C05
	ioctlLoopCtlGetFree  = 0x4C82

	loFlagsAutoClear = 4
	loNameSize       = 64

	maxLoopAttachAttempts = 16
)

// loopBinding identifies a loop device and the backing file (device, inode) it
// was attached to, so teardown never interferes if the kernel already
// autocleared and recycled the loop device for another actor.
type loopBinding struct {
	devPath string
	dev     uint64
	ino     uint64
}

// loopInfo64 matches struct loop_info64 in <linux/loop.h>.
type loopInfo64 struct {
	Device         uint64
	Inode          uint64
	Rdevice        uint64
	Offset         uint64
	SizeLimit      uint64
	Number         uint32
	EncryptType    uint32
	EncryptKeySize uint32
	Flags          uint32
	FileName       [loNameSize]byte
	CryptName      [loNameSize]byte
	EncryptKey     [32]byte
	Init           [2]uint64
}

// attachLoop binds imagePath to a free /dev/loopN device with LO_FLAGS_AUTOCLEAR.
// The caller owns the returned *os.File and must close it AFTER mounting the
// loop device (closing before mount would trigger autoclear immediately).
func attachLoop(imagePath string) (loopBinding, *os.File, error) {
	imgFile, err := os.OpenFile(imagePath, os.O_RDWR, 0)
	if err != nil {
		return loopBinding{}, nil, fmt.Errorf("opening backing image %q: %w", imagePath, err)
	}
	defer imgFile.Close()

	var imgStat unix.Stat_t
	if err := unix.Fstat(int(imgFile.Fd()), &imgStat); err != nil {
		return loopBinding{}, nil, fmt.Errorf("fstat backing image %q: %w", imagePath, err)
	}

	if err := ensureLoopControlNode(); err != nil {
		return loopBinding{}, nil, err
	}

	ctrlFile, err := os.OpenFile(loopControlPath, os.O_RDWR, 0)
	if err != nil {
		return loopBinding{}, nil, fmt.Errorf("opening %s (does the container have /dev/loop-control access?): %w", loopControlPath, err)
	}
	defer ctrlFile.Close()

	var lastErr error
	for attempt := 0; attempt < maxLoopAttachAttempts; attempt++ {
		idx, _, errno := unix.Syscall(unix.SYS_IOCTL, ctrlFile.Fd(), ioctlLoopCtlGetFree, 0)
		if errno != 0 {
			return loopBinding{}, nil, fmt.Errorf("LOOP_CTL_GET_FREE on %s: %w", loopControlPath, errno)
		}
		devPath := fmt.Sprintf("/dev/loop%d", idx)
		if err := ensureLoopDeviceNode(devPath, uint32(idx)); err != nil {
			return loopBinding{}, nil, err
		}

		loopFile, err := os.OpenFile(devPath, os.O_RDWR, 0)
		if err != nil {
			return loopBinding{}, nil, fmt.Errorf("opening loop device %q: %w", devPath, err)
		}

		if _, _, errno := unix.Syscall(unix.SYS_IOCTL, loopFile.Fd(), ioctlLoopSetFD, imgFile.Fd()); errno != 0 {
			_ = loopFile.Close()
			if errors.Is(errno, unix.EBUSY) {
				lastErr = fmt.Errorf("LOOP_SET_FD on %s: %w", devPath, errno)
				continue
			}
			return loopBinding{}, nil, fmt.Errorf("LOOP_SET_FD(%s -> %s): %w", devPath, imagePath, errno)
		}

		var info loopInfo64
		info.Flags = loFlagsAutoClear
		copy(info.FileName[:loNameSize-1], imagePath)
		if _, _, errno := unix.Syscall(unix.SYS_IOCTL, loopFile.Fd(), ioctlLoopSetStatus64, uintptr(unsafe.Pointer(&info))); errno != 0 {
			_, _, _ = unix.Syscall(unix.SYS_IOCTL, loopFile.Fd(), ioctlLoopClrFD, 0)
			_ = loopFile.Close()
			return loopBinding{}, nil, fmt.Errorf("LOOP_SET_STATUS64 on %s: %w", devPath, errno)
		}

		// Read back the kernel's Device/Inode identity for race-free detach verification.
		var actual loopInfo64
		devID := uint64(imgStat.Dev)
		inoID := uint64(imgStat.Ino)
		if _, _, stErr := unix.Syscall(unix.SYS_IOCTL, loopFile.Fd(), ioctlLoopGetStatus64, uintptr(unsafe.Pointer(&actual))); stErr == 0 && actual.Inode != 0 {
			devID = actual.Device
			inoID = actual.Inode
		}

		return loopBinding{devPath: devPath, dev: devID, ino: inoID}, loopFile, nil
	}
	return loopBinding{}, nil, fmt.Errorf("failed to attach free loop device after %d attempts: %w", maxLoopAttachAttempts, lastErr)
}

func ensureLoopControlNode() error {
	if _, err := os.Stat(loopControlPath); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat %q: %w", loopControlPath, err)
	}
	dev := int(unix.Mkdev(miscMajor, loopControlMinor))
	if err := unix.Mknod(loopControlPath, unix.S_IFCHR|0o660, dev); err != nil && !errors.Is(err, unix.EEXIST) {
		return fmt.Errorf("mknod %q (%d:%d): %w", loopControlPath, miscMajor, loopControlMinor, err)
	}
	return nil
}

func ensureLoopDeviceNode(devPath string, minor uint32) error {
	if _, err := os.Stat(devPath); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat %q: %w", devPath, err)
	}
	dev := int(unix.Mkdev(loopMajor, minor))
	if err := unix.Mknod(devPath, unix.S_IFBLK|0o660, dev); err != nil && !errors.Is(err, unix.EEXIST) {
		return fmt.Errorf("mknod %q (7:%d): %w", devPath, minor, err)
	}
	return nil
}

// detachLoop ensures binding.devPath is detached from our backing file and
// waits briefly until the kernel reports ENXIO (or shows a different backing
// inode, meaning our binding was already autocleared and recycled). This ensures
// an NFS unmount of the backing volume does not race async autoclear teardown.
func detachLoop(binding loopBinding) error {
	if binding.devPath == "" {
		return nil
	}
	f, err := os.OpenFile(binding.devPath, os.O_RDWR, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("opening loop device %q for detach: %w", binding.devPath, err)
	}
	defer f.Close()

	stillOurs := func() (bool, error) {
		var info loopInfo64
		_, _, stErr := unix.Syscall(unix.SYS_IOCTL, f.Fd(), ioctlLoopGetStatus64, uintptr(unsafe.Pointer(&info)))
		if errors.Is(stErr, unix.ENXIO) {
			return false, nil
		}
		if stErr != 0 {
			return false, stErr
		}
		if binding.ino != 0 && (info.Device != binding.dev || info.Inode != binding.ino) {
			// Already detached and reassigned to a different backing file.
			return false, nil
		}
		return true, nil
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		ours, stErr := stillOurs()
		if stErr != nil {
			return fmt.Errorf("LOOP_GET_STATUS64 on %q: %w", binding.devPath, stErr)
		}
		if !ours {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("loop device %q still attached to backing inode %d after timeout", binding.devPath, binding.ino)
		}
		_, _, errno := unix.Syscall(unix.SYS_IOCTL, f.Fd(), ioctlLoopClrFD, 0)
		if errno != 0 && !errors.Is(errno, unix.ENXIO) && !errors.Is(errno, unix.EBUSY) {
			return fmt.Errorf("LOOP_CLR_FD on %q: %w", binding.devPath, errno)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
