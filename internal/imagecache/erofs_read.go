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
	"bytes"
	"encoding/binary"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"
	"syscall"
)

const (
	erofsSuperOffset       = 1024
	erofsSuperSize         = 128
	erofsSuperMagicV1      = 0xE0F5E1E2
	erofsInodeSlotBits     = 5
	erofsInodeCompactSize  = 32
	erofsInodeExtendedSize = 64
	erofsXattrHdrSize      = 12
	erofsDirentSize        = 12
	erofsNullAddr          = 0xFFFFFFFF

	erofsLayoutCompact  = 0
	erofsLayoutExtended = 1

	erofsDataFlatPlain  = 0
	erofsDataFlatInline = 2

	erofsMaxSymlinkHops = 40
	erofsMaxDirSize     = 16 << 20
)

type erofsInode struct {
	off        uint64
	inodeLen   uint64
	xattrLen   uint64
	dataLayout uint16
	mode       uint16
	size       uint64
	rawBlkAddr uint32
}

type erofsReader struct {
	f           *os.File
	fileSize    uint64
	blkSzBits   uint8
	blkSize     uint64
	rootNID     uint64
	metaBlockAt uint64
}

func openErofsReader(imgPath string) (*erofsReader, error) {
	f, err := os.Open(imgPath)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("erofs image %q is not a regular file", imgPath)
	}
	size := uint64(fi.Size())
	if size < erofsSuperOffset+erofsSuperSize {
		_ = f.Close()
		return nil, fmt.Errorf("erofs image %q too small (%d bytes)", imgPath, size)
	}
	var sb [erofsSuperSize]byte
	if _, err := f.ReadAt(sb[:], erofsSuperOffset); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("reading erofs superblock from %q: %w", imgPath, err)
	}
	magic := binary.LittleEndian.Uint32(sb[0:4])
	if magic != erofsSuperMagicV1 {
		_ = f.Close()
		return nil, fmt.Errorf("erofs image %q has bad magic 0x%08x", imgPath, magic)
	}
	bits := sb[12]
	if bits < 9 || bits > 16 {
		_ = f.Close()
		return nil, fmt.Errorf("erofs image %q has unsupported blkszbits %d", imgPath, bits)
	}
	blkSize := uint64(1) << bits
	rootNID := uint64(binary.LittleEndian.Uint16(sb[14:16]))
	metaBlkAddr := uint64(binary.LittleEndian.Uint32(sb[40:44]))
	return &erofsReader{
		f:           f,
		fileSize:    size,
		blkSzBits:   bits,
		blkSize:     blkSize,
		rootNID:     rootNID,
		metaBlockAt: metaBlkAddr << bits,
	}, nil
}

func (r *erofsReader) close() {
	_ = r.f.Close()
}

func (r *erofsReader) readExact(off, length uint64) ([]byte, error) {
	if length == 0 {
		return nil, nil
	}
	if off > r.fileSize || length > r.fileSize-off {
		return nil, fmt.Errorf("erofs read out of bounds: offset %d length %d fileSize %d", off, length, r.fileSize)
	}
	buf := make([]byte, length)
	if _, err := r.f.ReadAt(buf, int64(off)); err != nil {
		return nil, err
	}
	return buf, nil
}

func (r *erofsReader) readInode(nid uint64) (erofsInode, error) {
	off := r.metaBlockAt + (nid << erofsInodeSlotBits)
	hdr, err := r.readExact(off, 4)
	if err != nil {
		return erofsInode{}, err
	}
	format := binary.LittleEndian.Uint16(hdr[0:2])
	layout := format & 0x1
	dataLayout := (format >> 1) & 0x7

	var ino erofsInode
	ino.off = off
	ino.dataLayout = dataLayout
	switch layout {
	case erofsLayoutCompact:
		raw, err := r.readExact(off, erofsInodeCompactSize)
		if err != nil {
			return erofsInode{}, err
		}
		ino.inodeLen = erofsInodeCompactSize
		xattrCount := binary.LittleEndian.Uint16(raw[2:4])
		if xattrCount > 0 {
			ino.xattrLen = erofsXattrHdrSize + uint64(xattrCount-1)*4
		}
		ino.mode = binary.LittleEndian.Uint16(raw[4:6])
		ino.size = uint64(binary.LittleEndian.Uint32(raw[8:12]))
		ino.rawBlkAddr = binary.LittleEndian.Uint32(raw[16:20])
	case erofsLayoutExtended:
		raw, err := r.readExact(off, erofsInodeExtendedSize)
		if err != nil {
			return erofsInode{}, err
		}
		ino.inodeLen = erofsInodeExtendedSize
		xattrCount := binary.LittleEndian.Uint16(raw[2:4])
		if xattrCount > 0 {
			ino.xattrLen = erofsXattrHdrSize + uint64(xattrCount-1)*4
		}
		ino.mode = binary.LittleEndian.Uint16(raw[4:6])
		ino.size = binary.LittleEndian.Uint64(raw[8:16])
		ino.rawBlkAddr = binary.LittleEndian.Uint32(raw[16:20])
	default:
		return erofsInode{}, fmt.Errorf("unsupported erofs inode layout %d", layout)
	}
	return ino, nil
}

func (r *erofsReader) readData(ino erofsInode, maxBytes uint64) ([]byte, error) {
	if ino.size > maxBytes {
		return nil, fmt.Errorf("larger than %d bytes", maxBytes)
	}
	if ino.size == 0 {
		return nil, nil
	}
	switch ino.dataLayout {
	case erofsDataFlatPlain:
		if ino.rawBlkAddr == erofsNullAddr {
			return make([]byte, ino.size), nil
		}
		return r.readExact(uint64(ino.rawBlkAddr)<<r.blkSzBits, ino.size)
	case erofsDataFlatInline:
		tail := ino.size % r.blkSize
		head := ino.size - tail
		out := make([]byte, ino.size)
		if head > 0 {
			if ino.rawBlkAddr != erofsNullAddr {
				off := uint64(ino.rawBlkAddr) << r.blkSzBits
				b, err := r.readExact(off, head)
				if err != nil {
					return nil, err
				}
				copy(out[:head], b)
			}
		}
		if tail > 0 {
			tailOff := ino.off + ino.inodeLen + ino.xattrLen
			b, err := r.readExact(tailOff, tail)
			if err != nil {
				return nil, err
			}
			copy(out[head:], b)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported erofs data layout %d", ino.dataLayout)
	}
}

func (r *erofsReader) lookupInDir(dir erofsInode, name string) (uint64, bool, error) {
	if dir.size == 0 {
		return 0, false, nil
	}
	data, err := r.readData(dir, erofsMaxDirSize)
	if err != nil {
		return 0, false, err
	}
	for blkStart := uint64(0); blkStart < uint64(len(data)); blkStart += r.blkSize {
		blkEnd := min(blkStart+r.blkSize, uint64(len(data)))
		blk := data[blkStart:blkEnd]
		if len(blk) < erofsDirentSize {
			return 0, false, fmt.Errorf("corrupt erofs directory block (%d bytes)", len(blk))
		}
		firstNameOff := int(binary.LittleEndian.Uint16(blk[8:10]))
		if firstNameOff < erofsDirentSize || firstNameOff%erofsDirentSize != 0 || firstNameOff > len(blk) {
			return 0, false, fmt.Errorf("corrupt erofs dirent nameoff %d", firstNameOff)
		}
		nd := firstNameOff / erofsDirentSize
		for k := range nd {
			off := k * erofsDirentSize
			start := int(binary.LittleEndian.Uint16(blk[off+8 : off+10]))
			end := len(blk)
			if k+1 < nd {
				end = int(binary.LittleEndian.Uint16(blk[off+erofsDirentSize+8 : off+erofsDirentSize+10]))
			}
			if start < firstNameOff || end < start || end > len(blk) {
				return 0, false, fmt.Errorf("corrupt erofs dirent bounds [%d:%d]", start, end)
			}
			entryName := bytes.TrimRight(blk[start:end], "\x00")
			if string(entryName) == name {
				nid := binary.LittleEndian.Uint64(blk[off : off+8])
				return nid, true, nil
			}
		}
	}
	return 0, false, nil
}

// readErofsFile reads the uncompressed regular file at root-relative path rel
// from an EROFS v1 image file without mounting it.
func readErofsFile(imgPath, rel string) ([]byte, error) {
	r, err := openErofsReader(imgPath)
	if err != nil {
		return nil, err
	}
	defer r.close()

	curPath := path.Clean("/" + rel)
	for hops := 0; hops <= erofsMaxSymlinkHops; hops++ {
		trimmed := strings.TrimPrefix(curPath, "/")
		if trimmed == "" {
			return nil, fs.ErrInvalid
		}
		parts := strings.Split(trimmed, "/")
		nid := r.rootNID
		followedSymlink := false
		for i, part := range parts {
			ino, err := r.readInode(nid)
			if err != nil {
				return nil, err
			}
			if ino.mode&syscall.S_IFMT != syscall.S_IFDIR {
				return nil, syscall.ENOTDIR
			}
			childNID, found, err := r.lookupInDir(ino, part)
			if err != nil {
				return nil, err
			}
			if !found {
				return nil, fs.ErrNotExist
			}
			childIno, err := r.readInode(childNID)
			if err != nil {
				return nil, err
			}
			if childIno.mode&syscall.S_IFMT == syscall.S_IFLNK {
				targetBytes, err := r.readData(childIno, maxImageFileSize)
				if err != nil {
					return nil, err
				}
				target := string(targetBytes)
				parent := "/" + strings.Join(parts[:i], "/")
				var resolved string
				if strings.HasPrefix(target, "/") {
					resolved = path.Clean(target)
				} else {
					resolved = path.Clean(path.Join(parent, target))
				}
				if i+1 < len(parts) {
					resolved = path.Clean(path.Join(resolved, strings.Join(parts[i+1:], "/")))
				}
				curPath = resolved
				followedSymlink = true
				break
			}
			nid = childNID
			if i == len(parts)-1 {
				if childIno.mode&syscall.S_IFMT != syscall.S_IFREG {
					return nil, fs.ErrInvalid
				}
				return r.readData(childIno, maxImageFileSize)
			}
		}
		if !followedSymlink {
			break
		}
	}
	return nil, syscall.ELOOP
}
