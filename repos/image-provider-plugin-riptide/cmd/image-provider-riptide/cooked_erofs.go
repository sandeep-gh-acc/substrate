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

package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unicode/utf8"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"golang.org/x/sys/unix"
)

// ACE Contract #1 constants for cooked single-layer EROFS images pushed to
// Artifact Registry and exposed through gcfsd FUSE views.
const (
	aceCookedLabelKey = "com.google.ace.cooked"
	aceFstypeLabelKey = "com.google.ace.image.fstype"

	aceMetaFilename   = "ace_image_meta.json"
	aceConfigFilename = "container_config.json"
	aceImageFilename  = "container_image.img"

	aceSchemaVersion        = 1
	erofsBlockSizeBytes     = 4096
	pmemImageAlignmentBytes = 2 * 1024 * 1024

	maxMetaJSONBytes   = 64 * 1024
	maxConfigJSONBytes = 4 * 1024 * 1024

	erofsSuperblockOffset  = 1024
	erofsSuperblockReadLen = 1024
	erofsSuperMagicV1      = 0xE0F5E1E2
	erofsExpectedBlkSzBits = 12
	erofsAllowedDAXIncomp  = 0x00000004 // EROFS_FEATURE_INCOMPAT_CHUNKED_FILE
	erofsDirBlkBitsOffset  = 90

	warmupChunkBytes = 256 * 1024
)

// aceImageMeta is the parsed Contract #1 ace_image_meta.json descriptor inside
// a cooked single-layer OCI image.
type aceImageMeta struct {
	SchemaVersion    int    `json:"schema_version"`
	SourceImage      string `json:"source_image"`
	SourceDigest     string `json:"source_digest"`
	FSType           string `json:"fstype"`
	ImageFile        string `json:"image_file"`
	LogicalSizeBytes uint64 `json:"logical_size_bytes"`
	MetadataBytes    uint64 `json:"metadata_bytes"`
	BlockSizeBytes   uint32 `json:"block_size_bytes"`
	ImageSHA256      string `json:"image_sha256,omitempty"`
}

// verifiedErofsView holds a validated ACE-cooked EROFS FUSE view directory.
type verifiedErofsView struct {
	ImagePath   string
	ImageDigest string
	Config      *v1.Config
	Meta        aceImageMeta
}

// isCookedErofsImage reports whether an OCI image's outer config labels and
// layer count identify an ACE-cooked single-layer EROFS image.
func isCookedErofsImage(cfg *v1.Config, layerCount int) bool {
	if cfg == nil || layerCount != 1 {
		return false
	}
	return cfg.Labels[aceCookedLabelKey] == "true" && cfg.Labels[aceFstypeLabelKey] == "erofs"
}

// isCanonicalSHA256 reports whether s matches "sha256:<64-lowercase-or-hex>".
func isCanonicalSHA256(s string) bool {
	hexPart, ok := strings.CutPrefix(s, "sha256:")
	if !ok || len(hexPart) != 64 {
		return false
	}
	for i := 0; i < len(hexPart); i++ {
		b := hexPart[i]
		isHex := (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

func statDevIno(fi os.FileInfo) (dev, ino uint64, ok bool) {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, 0, false
	}
	return uint64(st.Dev), st.Ino, true
}

// openRegularNoFollow opens path without following symlinks and ensures it is
// a regular file on the same filesystem device (expectedDev) as the view root.
func openRegularNoFollow(path, label string, expectedDev uint64) (*os.File, uint64, error) {
	lstat, err := os.Lstat(path)
	if err != nil {
		return nil, 0, fmt.Errorf("missing or inaccessible %s (%s): %w", label, path, err)
	}
	if !lstat.Mode().IsRegular() {
		return nil, 0, fmt.Errorf("%s (%s) must be a regular file", label, path)
	}
	ldev, lino, ok := statDevIno(lstat)
	if !ok {
		return nil, 0, fmt.Errorf("missing unix stat for %s (%s)", label, path)
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, 0, fmt.Errorf("opening %s (%s): %w", label, path, err)
	}
	f := os.NewFile(uintptr(fd), path)
	fstat, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, 0, fmt.Errorf("fstat %s (%s): %w", label, path, err)
	}
	if !fstat.Mode().IsRegular() {
		_ = f.Close()
		return nil, 0, fmt.Errorf("%s changed to non-regular file on open", label)
	}
	fdev, fino, ok := statDevIno(fstat)
	if !ok || fdev != ldev || fino != lino {
		_ = f.Close()
		return nil, 0, fmt.Errorf("%s file identity mismatch between lstat and open", label)
	}
	if fdev != expectedDev {
		_ = f.Close()
		return nil, 0, fmt.Errorf("%s (%s) crossed filesystem boundary (dev %d != view dev %d)", label, path, fdev, expectedDev)
	}
	if fstat.Size() < 0 {
		_ = f.Close()
		return nil, 0, fmt.Errorf("%s has negative size %d", label, fstat.Size())
	}
	return f, uint64(fstat.Size()), nil
}

func readBoundedUTF8(path, label string, minBytes, maxBytes, expectedDev uint64) ([]byte, error) {
	f, sz, err := openRegularNoFollow(path, label, expectedDev)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	if sz < minBytes || sz > maxBytes {
		return nil, fmt.Errorf("%s size %d outside allowed range [%d, %d]", label, sz, minBytes, maxBytes)
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(maxBytes)+1))
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", label, err)
	}
	if uint64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%s exceeded %d bytes", label, maxBytes)
	}
	if !utf8.Valid(data) {
		return nil, fmt.Errorf("%s is not valid UTF-8", label)
	}
	return data, nil
}

func containsNUL(v any) bool {
	switch x := v.(type) {
	case string:
		return strings.IndexByte(x, 0) >= 0
	case []any:
		for _, elem := range x {
			if containsNUL(elem) {
				return true
			}
		}
	case map[string]any:
		for k, val := range x {
			if strings.IndexByte(k, 0) >= 0 || containsNUL(val) {
				return true
			}
		}
	}
	return false
}

func parseAndValidateContainerConfig(raw []byte) (*v1.Config, error) {
	if bytes.IndexByte(raw, 0) >= 0 {
		return nil, fmt.Errorf("%s contains raw NUL byte", aceConfigFilename)
	}
	var root map[string]any
	if err := json.Unmarshal(raw, &root); err != nil || root == nil {
		return nil, fmt.Errorf("invalid %s JSON: %v", aceConfigFilename, err)
	}
	if containsNUL(root) {
		return nil, fmt.Errorf("%s contains decoded NUL byte", aceConfigFilename)
	}
	cfgObj, ok := root["config"].(map[string]any)
	if !ok || cfgObj == nil {
		return nil, fmt.Errorf("%s must contain a top-level 'config' object", aceConfigFilename)
	}
	for _, key := range []string{"Entrypoint", "Cmd", "Env"} {
		val, present := cfgObj[key]
		if !present || val == nil {
			continue
		}
		arr, ok := val.([]any)
		if !ok {
			return nil, fmt.Errorf("%s config.%s must be an array of strings", aceConfigFilename, key)
		}
		for i, elem := range arr {
			if _, ok := elem.(string); !ok {
				return nil, fmt.Errorf("%s config.%s[%d] must be a string", aceConfigFilename, key, i)
			}
		}
	}
	for _, key := range []string{"User", "WorkingDir"} {
		val, present := cfgObj[key]
		if !present || val == nil {
			continue
		}
		if _, ok := val.(string); !ok {
			return nil, fmt.Errorf("%s config.%s must be a string", aceConfigFilename, key)
		}
	}
	cf, err := v1.ParseConfigFile(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("parsing %s as OCI config: %w", aceConfigFilename, err)
	}
	return &cf.Config, nil
}

// validateErofsSuperblock verifies the 1024-byte superblock region [1024..2048]
// of an uncompressed 4 KiB-block EROFS image matching ACE Contract #1 and
// gVisor/Linux DAX constraints.
func validateErofsSuperblock(sb []byte, logicalSizeBytes uint64) error {
	if len(sb) < erofsSuperblockReadLen {
		return fmt.Errorf("erofs superblock short read: got %d, want %d", len(sb), erofsSuperblockReadLen)
	}
	magic := binary.LittleEndian.Uint32(sb[0:4])
	if magic != erofsSuperMagicV1 {
		return fmt.Errorf("invalid EROFS superblock magic 0x%08x (want 0x%08x)", magic, erofsSuperMagicV1)
	}
	blkSzBits := sb[12]
	if blkSzBits != erofsExpectedBlkSzBits {
		return fmt.Errorf("EROFS blkszbits=%d (want %d for 4096-byte blocks)", blkSzBits, erofsExpectedBlkSzBits)
	}
	blocks := uint64(binary.LittleEndian.Uint32(sb[36:40]))
	if blocks == 0 {
		return fmt.Errorf("EROFS sb_blocks must be non-zero")
	}
	if blocks > logicalSizeBytes/erofsBlockSizeBytes {
		return fmt.Errorf("EROFS blocks (%d * %d) exceeds logical_size_bytes (%d)", blocks, erofsBlockSizeBytes, logicalSizeBytes)
	}
	dirBlkBits := sb[erofsDirBlkBitsOffset]
	if dirBlkBits != 0 {
		return fmt.Errorf("EROFS dirblkbits=%d (want 0)", dirBlkBits)
	}
	incompat := binary.LittleEndian.Uint32(sb[80:84])
	if incompat&^erofsAllowedDAXIncomp != 0 {
		return fmt.Errorf("EROFS feature_incompat=0x%08x contains unsupported flags (allowed mask 0x%08x)", incompat, erofsAllowedDAXIncomp)
	}
	extraDevices := binary.LittleEndian.Uint16(sb[86:88])
	if extraDevices != 0 {
		return fmt.Errorf("EROFS extra_devices=%d (want 0 for single-device image)", extraDevices)
	}
	return nil
}

// validateCookedErofsView verifies ACE Contract #1 files and superblock inside
// viewDir (the single-layer gcfsd FUSE view root directory). containerd-gcfs-grpc
// exposes each snapshot's fs directory as a symlink pointing into the gcfsd
// FUSE mount, so viewDir itself is resolved before enforcing O_NOFOLLOW and
// same-device checks on the untrusted image files inside it.
func validateCookedErofsView(viewDir, fallbackDigest string) (*verifiedErofsView, error) {
	resolvedViewDir, err := filepath.EvalSymlinks(viewDir)
	if err != nil {
		return nil, fmt.Errorf("view directory %q inaccessible: %w", viewDir, err)
	}
	dirStat, err := os.Lstat(resolvedViewDir)
	if err != nil {
		return nil, fmt.Errorf("view directory %q inaccessible: %w", resolvedViewDir, err)
	}
	if !dirStat.Mode().IsDir() {
		return nil, fmt.Errorf("view path %q is not a real directory", resolvedViewDir)
	}
	viewDev, _, ok := statDevIno(dirStat)
	if !ok {
		return nil, fmt.Errorf("missing unix stat for view directory %q", resolvedViewDir)
	}

	metaRaw, err := readBoundedUTF8(filepath.Join(resolvedViewDir, aceMetaFilename), aceMetaFilename, 2, maxMetaJSONBytes, viewDev)
	if err != nil {
		return nil, err
	}
	var meta aceImageMeta
	if err := json.Unmarshal(metaRaw, &meta); err != nil {
		return nil, fmt.Errorf("invalid %s: %w", aceMetaFilename, err)
	}
	if meta.SchemaVersion != aceSchemaVersion {
		return nil, fmt.Errorf("unsupported schema_version %d (want %d)", meta.SchemaVersion, aceSchemaVersion)
	}
	if meta.FSType != "erofs" {
		return nil, fmt.Errorf("unsupported fstype %q (want \"erofs\")", meta.FSType)
	}
	if meta.ImageFile != aceImageFilename {
		return nil, fmt.Errorf("image_file=%q (want %q)", meta.ImageFile, aceImageFilename)
	}
	if meta.BlockSizeBytes != erofsBlockSizeBytes {
		return nil, fmt.Errorf("block_size_bytes=%d (want %d)", meta.BlockSizeBytes, erofsBlockSizeBytes)
	}
	if meta.LogicalSizeBytes == 0 || meta.LogicalSizeBytes%pmemImageAlignmentBytes != 0 {
		return nil, fmt.Errorf("logical_size_bytes=%d must be a positive multiple of %d (2 MiB)", meta.LogicalSizeBytes, pmemImageAlignmentBytes)
	}
	if meta.MetadataBytes > meta.LogicalSizeBytes {
		return nil, fmt.Errorf("metadata_bytes=%d exceeds logical_size_bytes=%d", meta.MetadataBytes, meta.LogicalSizeBytes)
	}

	cfgRaw, err := readBoundedUTF8(filepath.Join(resolvedViewDir, aceConfigFilename), aceConfigFilename, 2, maxConfigJSONBytes, viewDev)
	if err != nil {
		return nil, err
	}
	innerCfg, err := parseAndValidateContainerConfig(cfgRaw)
	if err != nil {
		return nil, err
	}

	imgPath := filepath.Join(resolvedViewDir, aceImageFilename)
	imgFile, actualLen, err := openRegularNoFollow(imgPath, aceImageFilename, viewDev)
	if err != nil {
		return nil, err
	}
	defer func() { _ = imgFile.Close() }()
	if actualLen != meta.LogicalSizeBytes {
		return nil, fmt.Errorf("%s actual size (%d) != logical_size_bytes (%d)", aceImageFilename, actualLen, meta.LogicalSizeBytes)
	}

	var sb [erofsSuperblockReadLen]byte
	if _, err := imgFile.ReadAt(sb[:], erofsSuperblockOffset); err != nil {
		return nil, fmt.Errorf("reading superblock [1024..2048] from %s: %w", imgPath, err)
	}
	if err := validateErofsSuperblock(sb[:], meta.LogicalSizeBytes); err != nil {
		return nil, err
	}

	digest := fallbackDigest
	if meta.ImageSHA256 != "" {
		if !isCanonicalSHA256(meta.ImageSHA256) {
			return nil, fmt.Errorf("invalid image_sha256 %q in %s", meta.ImageSHA256, aceMetaFilename)
		}
		digest = strings.ToLower(meta.ImageSHA256)
	}
	return &verifiedErofsView{
		ImagePath:   imgPath,
		ImageDigest: digest,
		Config:      innerCfg,
		Meta:        meta,
	}, nil
}

// warmupErofsMetadata sequentially reads the EROFS metadata region
// [0..metadataBytes) into the kernel/gcfsd page cache. Best-effort; errors are
// ignored so a slow/interrupted warmup never blocks container startup.
func warmupErofsMetadata(ctx context.Context, imagePath string, metadataBytes uint64) uint64 {
	if metadataBytes == 0 {
		return 0
	}
	f, err := os.Open(imagePath)
	if err != nil {
		return 0
	}
	defer func() { _ = f.Close() }()
	buf := make([]byte, warmupChunkBytes)
	var offset uint64
	for offset < metadataBytes {
		if ctx.Err() != nil {
			break
		}
		toRead := metadataBytes - offset
		if toRead > warmupChunkBytes {
			toRead = warmupChunkBytes
		}
		n, err := f.ReadAt(buf[:toRead], int64(offset))
		if n > 0 {
			offset += uint64(n)
		}
		if err != nil {
			break
		}
	}
	return offset
}
