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

package imagecache

import (
	"encoding/binary"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func putDirents(blk []byte, entries []struct {
	name  string
	nid   uint64
	ftype uint8
}) uint64 {
	nameOff := uint16(len(entries) * erofsDirentSize)
	for i, e := range entries {
		off := i * erofsDirentSize
		binary.LittleEndian.PutUint64(blk[off:off+8], e.nid)
		binary.LittleEndian.PutUint16(blk[off+8:off+10], nameOff)
		blk[off+10] = e.ftype
		copy(blk[nameOff:], e.name)
		nameOff += uint16(len(e.name))
	}
	return uint64(nameOff)
}

func buildTestErofsImage(t *testing.T) string {
	t.Helper()
	const blkSize = 4096
	// 7 blocks:
	//   blk 0: superblock at [1024..1152]
	//   blk 1: inode metadata area (meta_blkaddr = 1)
	//     nid 1 (off 32):  root dir "/" (extended, flat-plain -> blk 2)
	//     nid 3 (off 96):  dir "etc" (extended, flat-plain -> blk 3)
	//     nid 5 (off 160): file "passwd" (extended + 12B xattr header, flat-plain -> blk 4)
	//     nid 8 (off 256): file "group" (compact, flat-inline directly after inode)
	//     nid 12 (off 384): symlink "passwd-link" -> "/etc/passwd" (extended, flat-plain -> blk 5)
	//     nid 14 (off 448): empty file "empty" (extended, flat-plain, nullAddr)
	//   blk 2: "/" dir data
	//   blk 3: "/etc" dir data
	//   blk 4: "/etc/passwd" data
	//   blk 5: "/etc/passwd-link" target data
	img := make([]byte, 6*blkSize)

	sb := img[erofsSuperOffset : erofsSuperOffset+erofsSuperSize]
	binary.LittleEndian.PutUint32(sb[0:4], erofsSuperMagicV1)
	sb[12] = 12 // 4 KiB
	binary.LittleEndian.PutUint16(sb[14:16], 1)
	binary.LittleEndian.PutUint32(sb[36:40], 6)
	binary.LittleEndian.PutUint32(sb[40:44], 1)

	passwdData := []byte("root:x:0:0:root:/root:/bin/sh\nagent:x:1000:1000::/home/agent:/bin/bash\n")
	copy(img[4*blkSize:], passwdData)

	linkTarget := []byte("/etc/passwd")
	copy(img[5*blkSize:], linkTarget)

	rootSize := putDirents(img[2*blkSize:3*blkSize], []struct {
		name  string
		nid   uint64
		ftype uint8
	}{
		{".", 1, 2},
		{"..", 1, 2},
		{"etc", 3, 2},
	})
	etcSize := putDirents(img[3*blkSize:4*blkSize], []struct {
		name  string
		nid   uint64
		ftype uint8
	}{
		{".", 3, 2},
		{"..", 1, 2},
		{"empty", 14, 1},
		{"group", 8, 1},
		{"passwd", 5, 1},
		{"passwd-link", 12, 7},
	})

	meta := img[blkSize : 2*blkSize]
	writeExt := func(nid uint64, mode uint16, size uint64, rawBlk uint32, xattrIcount uint16) {
		b := meta[nid<<5:]
		binary.LittleEndian.PutUint16(b[0:2], erofsLayoutExtended|(erofsDataFlatPlain<<1))
		binary.LittleEndian.PutUint16(b[2:4], xattrIcount)
		binary.LittleEndian.PutUint16(b[4:6], mode)
		binary.LittleEndian.PutUint64(b[8:16], size)
		binary.LittleEndian.PutUint32(b[16:20], rawBlk)
	}

	writeExt(1, syscall.S_IFDIR|0o755, rootSize, 2, 0)
	writeExt(3, syscall.S_IFDIR|0o755, etcSize, 3, 0)
	writeExt(5, syscall.S_IFREG|0o644, uint64(len(passwdData)), 4, 1) // 1 => 12-byte xattr header
	writeExt(12, syscall.S_IFLNK|0o777, uint64(len(linkTarget)), 5, 0)
	writeExt(14, syscall.S_IFREG|0o644, 0, erofsNullAddr, 0)

	// Compact inode with inline tail data for /etc/group (plus 12B xattr hdr -> icount=1).
	groupData := []byte("agent:x:1000:\n")
	g := meta[8<<5:]
	binary.LittleEndian.PutUint16(g[0:2], erofsLayoutCompact|(erofsDataFlatInline<<1))
	binary.LittleEndian.PutUint16(g[2:4], 1) // 12 bytes of inline xattr hdr before inline data
	binary.LittleEndian.PutUint16(g[4:6], syscall.S_IFREG|0o644)
	binary.LittleEndian.PutUint32(g[8:12], uint32(len(groupData)))
	binary.LittleEndian.PutUint32(g[16:20], erofsNullAddr)
	copy(g[erofsInodeCompactSize+erofsXattrHdrSize:], groupData)

	p := filepath.Join(t.TempDir(), "container_image.img")
	if err := os.WriteFile(p, img, 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestImageReadFileErofs(t *testing.T) {
	imgPath := buildTestErofsImage(t)
	img := &Image{
		ErofsLayers: []ErofsLayer{{Path: imgPath, Digest: "sha256:test"}},
	}

	got, err := img.ReadFile("etc/passwd")
	if err != nil {
		t.Fatalf("ReadFile(etc/passwd): %v", err)
	}
	wantPasswd := "root:x:0:0:root:/root:/bin/sh\nagent:x:1000:1000::/home/agent:/bin/bash\n"
	if string(got) != wantPasswd {
		t.Errorf("etc/passwd = %q, want %q", string(got), wantPasswd)
	}

	got, err = img.ReadFile("/etc/group")
	if err != nil {
		t.Fatalf("ReadFile(/etc/group): %v", err)
	}
	if string(got) != "agent:x:1000:\n" {
		t.Errorf("etc/group = %q, want agent:x:1000:\\n", string(got))
	}

	got, err = img.ReadFile("etc/passwd-link")
	if err != nil {
		t.Fatalf("ReadFile(etc/passwd-link): %v", err)
	}
	if string(got) != wantPasswd {
		t.Errorf("symlink read = %q, want %q", string(got), wantPasswd)
	}

	got, err = img.ReadFile("etc/empty")
	if err != nil {
		t.Fatalf("ReadFile(etc/empty): %v", err)
	}
	if len(got) != 0 {
		t.Errorf("etc/empty len = %d, want 0", len(got))
	}

	if _, err := img.ReadFile("etc/missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("ReadFile(missing) = %v, want fs.ErrNotExist", err)
	}
	if _, err := img.ReadFile("etc/passwd/child"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("ReadFile(non-dir ancestor) = %v, want fs.ErrNotExist", err)
	}
}
