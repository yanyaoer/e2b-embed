//go:build linux

package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	headers "github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// A pause upload that ran out of its retry budget leaves its snapshot on this
// node as the only copy. In memory that copy lives only as long as the
// process: the diff files sit in the build cache NewCache empties at start,
// the snapfile and metafile in the template cache startup reclaim resets, and
// the diff headers exist nowhere else. PersistHeld puts all of it in a
// directory of its own under the held-uploads root, and RestoreHeldUploads
// turns each such directory back into an Upload after a restart, so the layer
// still reaches storage once storage takes writes again (muse #1269, #1255).
//
// One directory per build, named by the build ID:
//
//	manifest.json   heldManifest; written last, so a directory without it is
//	                an interrupted persist and is removed
//	memfile         memfile diff body          (when the snapshot has one)
//	memfile.header  memfile diff header        (serialized, still pending)
//	rootfs          rootfs diff body           (when the snapshot has one)
//	rootfs.header   rootfs diff header         (serialized, still pending)
//	snapfile        Firecracker snapfile       (not for filesystem-only)
//	metadata.json   the metafile
//
// Bodies are hard links when the root shares a filesystem with the caches,
// copies otherwise. The directory goes away when the upload lands.
const (
	heldManifestVersion = 1

	heldManifestName  = "manifest.json"
	heldMemfile       = "memfile"
	heldMemfileHeader = "memfile.header"
	heldRootfs        = "rootfs"
	heldRootfsHeader  = "rootfs.header"
	heldSnapfile      = "snapfile"
	heldMetafile      = "metadata.json"

	heldTempPrefix = ".tmp-"

	// heldPersistTimeout bounds the waits PersistHeld does on the snapshot:
	// both diff headers and paths were resolved by the upload that just
	// failed, so anything slower means they never will be.
	heldPersistTimeout = 30 * time.Second
)

// heldManifest is everything NewUpload needs besides the files.
type heldManifest struct {
	Version          int               `json:"version"`
	BuildID          string            `json:"build_id"`
	UseCase          string            `json:"use_case"`
	ObjectMetadata   map[string]string `json:"object_metadata,omitempty"`
	FilesystemOnly   bool              `json:"filesystem_only"`
	MemfileBlockSize uint64            `json:"memfile_block_size"`
	RootfsBlockSize  uint64            `json:"rootfs_block_size"`
	// Files lists the files the directory holds, besides the manifest.
	Files  []string  `json:"files"`
	HeldAt time.Time `json:"held_at"`
}

func (m heldManifest) has(name string) bool { return slices.Contains(m.Files, name) }

// PersistHeld copies what a re-upload reads into root/<build ID>, so a restart
// does not lose the only copy of a snapshot whose upload failed. It returns
// the directory, which the upload removes once it lands (Finish without an
// error, or Relanded). An empty root persists nothing.
func (u *Upload) PersistHeld(ctx context.Context, root string) (dir string, err error) {
	if root == "" {
		return "", nil
	}
	ctx, cancel := context.WithTimeout(ctx, heldPersistTimeout)
	defer cancel()

	if err := os.MkdirAll(root, 0o700); err != nil {
		return "", fmt.Errorf("create held uploads root: %w", err)
	}
	tmp, err := os.MkdirTemp(root, heldTempPrefix+u.buildID.String()+"-")
	if err != nil {
		return "", fmt.Errorf("create held upload dir: %w", err)
	}
	defer func() {
		if err != nil {
			_ = os.RemoveAll(tmp)
		}
	}()

	m := heldManifest{
		Version:          heldManifestVersion,
		BuildID:          u.buildID.String(),
		UseCase:          u.useCase,
		ObjectMetadata:   u.objectMetadata,
		FilesystemOnly:   u.snap.FilesystemSnapshot,
		MemfileBlockSize: u.snap.MemorySnapshot.BlockSize,
		RootfsBlockSize:  u.snap.RootfsBlockSize,
		HeldAt:           time.Now().UTC(),
	}
	add := func(name string) { m.Files = append(m.Files, name) }

	diffs := []struct {
		diff              build.Diff
		header            *DiffHeader
		bodyName, hdrName string
	}{
		{u.snap.MemorySnapshot.Diff, u.snap.MemorySnapshot.DiffHeader, heldMemfile, heldMemfileHeader},
		{u.snap.RootfsDiff, u.snap.RootfsDiffHeader, heldRootfs, heldRootfsHeader},
	}
	for _, d := range diffs {
		if d.header == nil {
			continue
		}
		h, err := d.header.WaitWithContext(ctx)
		if err != nil {
			return "", fmt.Errorf("%s header: %w", d.bodyName, err)
		}
		if h == nil {
			continue
		}
		data, err := headers.SerializeHeader(h)
		if err != nil {
			return "", fmt.Errorf("serialize %s header: %w", d.bodyName, err)
		}
		if err := os.WriteFile(filepath.Join(tmp, d.hdrName), data, 0o600); err != nil {
			return "", fmt.Errorf("write %s header: %w", d.bodyName, err)
		}
		add(d.hdrName)

		if d.diff == nil {
			continue
		}
		src, err := d.diff.CachePath(ctx)
		if err != nil {
			return "", fmt.Errorf("%s diff path: %w", d.bodyName, err)
		}
		if src == "" {
			continue
		}
		if err := linkOrCopy(src, filepath.Join(tmp, d.bodyName)); err != nil {
			return "", fmt.Errorf("hold %s: %w", d.bodyName, err)
		}
		add(d.bodyName)
	}

	if !u.snap.FilesystemSnapshot {
		if u.snap.Snapfile == nil {
			return "", errors.New("snapshot has no snapfile")
		}
		if err := linkOrCopy(u.snap.Snapfile.Path(), filepath.Join(tmp, heldSnapfile)); err != nil {
			return "", fmt.Errorf("hold snapfile: %w", err)
		}
		add(heldSnapfile)
	}
	if u.snap.Metafile == nil {
		return "", errors.New("snapshot has no metafile")
	}
	if err := linkOrCopy(u.snap.Metafile.Path(), filepath.Join(tmp, heldMetafile)); err != nil {
		return "", fmt.Errorf("hold metafile: %w", err)
	}
	add(heldMetafile)

	data, err := json.Marshal(m)
	if err != nil {
		return "", fmt.Errorf("encode held manifest: %w", err)
	}
	if err := writeFileSync(filepath.Join(tmp, heldManifestName), data); err != nil {
		return "", fmt.Errorf("write held manifest: %w", err)
	}

	dir = filepath.Join(root, u.buildID.String())
	if err := os.RemoveAll(dir); err != nil {
		return "", fmt.Errorf("replace held upload dir: %w", err)
	}
	if err := os.Rename(tmp, dir); err != nil {
		return "", fmt.Errorf("publish held upload dir: %w", err)
	}
	u.heldDir.Store(&dir)

	return dir, nil
}

// dropHeld removes the upload's held directory, once storage has the layer.
func (u *Upload) dropHeld(ctx context.Context) {
	p := u.heldDir.Swap(nil)
	if p == nil {
		return
	}
	if err := os.RemoveAll(*p); err != nil {
		logger.L().Warn(ctx, "failed to remove the held copy of a landed snapshot upload",
			logger.WithBuildID(u.buildID.String()), zap.String("dir", *p), zap.Error(err))
	}
}

// HeldDir is the directory PersistHeld or RestoreHeldUploads gave the upload,
// empty when there is none (or it has landed).
func (u *Upload) HeldDir() string {
	if p := u.heldDir.Load(); p != nil {
		return *p
	}

	return ""
}

// BuildID is the build the upload puts in storage.
func (u *Upload) BuildID() uuid.UUID { return u.buildID }

// RestoreHeldUploads registers an Upload for every held directory under root,
// with no template cache pin: the restarted node has no cache entry for the
// build. The caller runs each until it lands and then calls Finish(ctx, nil),
// which removes the directory. A leftover temporary directory (a persist the
// restart interrupted) is removed. A directory that cannot be restored is
// left in place for a person to look at, and reported in the joined error.
func RestoreHeldUploads(
	ctx context.Context,
	root string,
	uploads *Uploads,
	store storage.StorageProvider,
	cfg storage.CompressConfig,
	ff *featureflags.Client,
) ([]*Upload, error) {
	if root == "" {
		return nil, nil
	}
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read held uploads root: %w", err)
	}

	var restored []*Upload
	var errs []error
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(root, e.Name())
		if strings.HasPrefix(e.Name(), heldTempPrefix) {
			if err := os.RemoveAll(dir); err != nil {
				errs = append(errs, fmt.Errorf("remove interrupted held upload %s: %w", dir, err))
			}

			continue
		}
		u, err := restoreHeld(ctx, dir, uploads, store, cfg, ff)
		if err != nil {
			errs = append(errs, fmt.Errorf("restore held upload %s: %w", dir, err))

			continue
		}
		restored = append(restored, u)
	}

	return restored, errors.Join(errs...)
}

func restoreHeld(
	ctx context.Context,
	dir string,
	uploads *Uploads,
	store storage.StorageProvider,
	cfg storage.CompressConfig,
	ff *featureflags.Client,
) (*Upload, error) {
	data, err := os.ReadFile(filepath.Join(dir, heldManifestName))
	if err != nil {
		return nil, fmt.Errorf("read manifest: %w", err)
	}
	var m heldManifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("decode manifest: %w", err)
	}
	if m.Version != heldManifestVersion {
		return nil, fmt.Errorf("manifest version %d, want %d", m.Version, heldManifestVersion)
	}
	buildID, err := uuid.Parse(m.BuildID)
	if err != nil {
		return nil, fmt.Errorf("manifest build id: %w", err)
	}
	if filepath.Base(dir) != buildID.String() {
		return nil, fmt.Errorf("manifest is for build %s", buildID)
	}

	diff := func(name string) build.Diff {
		if !m.has(name) {
			return &build.NoDiff{}
		}

		return &heldDiff{path: filepath.Join(dir, name)}
	}
	header := func(name string) (*DiffHeader, error) {
		if !m.has(name) {
			return NewResolvedDiffHeader(nil), nil
		}
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		h, err := headers.DeserializeBytes(data)
		if err != nil {
			return nil, fmt.Errorf("decode %s: %w", name, err)
		}

		return NewResolvedDiffHeader(h), nil
	}

	memHeader, err := header(heldMemfileHeader)
	if err != nil {
		return nil, err
	}
	rootHeader, err := header(heldRootfsHeader)
	if err != nil {
		return nil, err
	}
	if !m.has(heldMetafile) {
		return nil, errors.New("no metafile")
	}
	snap := &Snapshot{
		MemorySnapshot: MemorySnapshot{
			Diff:       diff(heldMemfile),
			DiffHeader: memHeader,
			BlockSize:  m.MemfileBlockSize,
		},
		RootfsDiff:         diff(heldRootfs),
		RootfsDiffHeader:   rootHeader,
		Metafile:           heldFile(filepath.Join(dir, heldMetafile)),
		BuildID:            buildID,
		FilesystemSnapshot: m.FilesystemOnly,
		RootfsBlockSize:    m.RootfsBlockSize,
	}
	if !m.FilesystemOnly {
		if !m.has(heldSnapfile) {
			return nil, errors.New("no snapfile")
		}
		snap.Snapfile = heldFile(filepath.Join(dir, heldSnapfile))
	}

	u, err := NewUpload(ctx, uploads, snap, store, cfg, ff, m.UseCase, m.ObjectMetadata, nil)
	if err != nil {
		return nil, err
	}
	u.heldDir.Store(&dir)

	return u, nil
}

// heldDiff is a diff body in a held directory. An upload reads only its path.
type heldDiff struct {
	build.NoDiff

	path string
}

func (d *heldDiff) CachePath(context.Context) (string, error) { return d.path, nil }

// heldFile is a snapfile or metafile in a held directory.
type heldFile string

func (f heldFile) Path() string { return string(f) }
func (f heldFile) Close() error { return nil }

// linkOrCopy makes dst the same bytes as src: a hard link when both are on one
// filesystem (no extra space, and the cache deleting src leaves dst intact),
// a copy otherwise.
func linkOrCopy(src, dst string) error {
	if err := os.Link(src, dst); err == nil {
		return nil
	}

	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()

		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()

		return err
	}

	return out.Close()
}

func writeFileSync(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()

		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()

		return err
	}

	return f.Close()
}
