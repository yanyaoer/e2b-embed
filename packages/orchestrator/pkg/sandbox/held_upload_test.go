//go:build linux

package sandbox

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	headers "github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// heldTestSnapshot is a paused snapshot as the caches hold it: memfile and
// rootfs diff bodies with pending V4 headers mapping onto the build itself, a
// snapfile and a metafile, all in cacheDir.
type heldTestSnapshot struct {
	snap                       *Snapshot
	mem, root, snapf, metaf    []byte
	memPath, rootPath          string
	memHeader, rootHeader      *headers.Header
	snapfilePath, metafilePath string
}

func newHeldTestSnapshot(t *testing.T, cacheDir string) heldTestSnapshot {
	t.Helper()

	buildID := uuid.New()
	pending := func(blocks int64) *headers.Header {
		size := uint64(blocks * testBlockSize)
		h, err := headers.NewHeader(&headers.Metadata{
			Version: headers.MetadataVersionV4, BlockSize: testBlockSize, Size: size,
			BuildId: buildID, BaseBuildId: buildID,
		}, []headers.BuildMap{{Offset: 0, Length: size, BuildId: buildID}})
		require.NoError(t, err)
		h.IncompletePendingUpload = true

		return h
	}
	write := func(name string, data []byte) string {
		p := filepath.Join(cacheDir, name)
		require.NoError(t, os.WriteFile(p, data, 0o600))

		return p
	}

	s := heldTestSnapshot{
		mem:        bytes.Repeat([]byte{0xa1}, 2*testBlockSize),
		root:       bytes.Repeat([]byte{0xb2}, 3*testBlockSize),
		snapf:      []byte("snapfile bytes"),
		metaf:      []byte(`{"template":"held"}`),
		memHeader:  pending(2),
		rootHeader: pending(3),
	}
	s.memPath = write(buildID.String()+"-memfile.cache", s.mem)
	s.rootPath = write(buildID.String()+"-rootfs.cache", s.root)
	s.snapfilePath = write(buildID.String()+"-snapfile", s.snapf)
	s.metafilePath = write(buildID.String()+"-metadata.json", s.metaf)

	s.snap = &Snapshot{
		MemorySnapshot: MemorySnapshot{
			Diff:       &heldDiff{path: s.memPath},
			DiffHeader: NewResolvedDiffHeader(s.memHeader),
			BlockSize:  testBlockSize,
		},
		RootfsDiff:       &heldDiff{path: s.rootPath},
		RootfsDiffHeader: NewResolvedDiffHeader(s.rootHeader),
		Snapfile:         template.NewLocalFileLink(s.snapfilePath),
		Metafile:         template.NewLocalFileLink(s.metafilePath),
		BuildID:          buildID,
		RootfsBlockSize:  testBlockSize,
	}

	return s
}

func localStore(t *testing.T) (storage.StorageProvider, string) {
	t.Helper()

	base := t.TempDir()
	store, err := storage.NewProvider(t.Context(), storage.Spec{Provider: storage.LocalStorageProvider, BasePath: base})
	require.NoError(t, err)

	return store, base
}

// A pause snapshot whose upload failed is kept on disk with everything a
// re-upload reads, and survives the restart that empties the caches: the
// restored upload puts the same bytes and a finalized header in storage, and
// landing removes the held copy. This is muse #1269: before it, the headers
// lived only in the orchestrator's memory, and a restart lost the layer.
func TestHeldUpload_SurvivesRestartAndLands(t *testing.T) {
	ctx := t.Context()
	cacheDir, heldRoot := t.TempDir(), filepath.Join(t.TempDir(), "held-uploads")
	s := newHeldTestSnapshot(t, cacheDir)
	store, base := localStore(t)

	u, err := NewUpload(ctx, nil, s.snap, store, storage.CompressConfig{}, nil, storage.UseCasePause, storage.ObjectMetadata{"team": "t1"}, nil)
	require.NoError(t, err)
	u.Finish(ctx, errors.New("retry budget exhausted"))

	dir, err := u.PersistHeld(ctx, heldRoot)
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(heldRoot, s.snap.BuildID.String()), dir)
	assert.Equal(t, dir, u.HeldDir())

	// The restart: NewCache and startup reclaim empty the caches.
	require.NoError(t, os.RemoveAll(cacheDir))

	restored, err := RestoreHeldUploads(ctx, heldRoot, nil, store, storage.CompressConfig{}, nil)
	require.NoError(t, err)
	require.Len(t, restored, 1)
	r := restored[0]
	assert.Equal(t, s.snap.BuildID, r.BuildID())
	assert.Equal(t, dir, r.HeldDir())
	assert.Equal(t, storage.UseCasePause, r.useCase)
	assert.Equal(t, storage.ObjectMetadata{"team": "t1"}, r.objectMetadata)

	require.NoError(t, r.Run(ctx))

	paths := storage.Paths{BuildID: s.snap.BuildID.String()}
	for _, f := range []struct {
		path string
		want []byte
	}{
		{paths.DataFile(string(build.Memfile), storage.CompressionNone), s.mem},
		{paths.DataFile(string(build.Rootfs), storage.CompressionNone), s.root},
		{paths.Snapfile(), s.snapf},
		{paths.Metadata(), s.metaf},
	} {
		got, err := os.ReadFile(filepath.Join(base, f.path))
		require.NoError(t, err, f.path)
		assert.Equal(t, f.want, got, f.path)
	}
	for _, c := range []struct {
		t    build.DiffType
		want *headers.Header
	}{
		{build.Memfile, s.memHeader},
		{build.Rootfs, s.rootHeader},
	} {
		h, _, err := headers.LoadHeader(ctx, store, paths.HeaderFile(string(c.t)))
		require.NoError(t, err, c.t)
		assert.False(t, h.IncompletePendingUpload, c.t)
		assert.Equal(t, c.want.Metadata.Size, h.Metadata.Size, c.t)
		assert.Equal(t, c.want.Mapping.Builds(), h.Mapping.Builds(), c.t)
		assert.Contains(t, h.Builds, s.snap.BuildID, "%s header carries the build's own entry", c.t)
	}

	r.Finish(ctx, nil)
	assert.NoDirExists(t, dir, "a landed upload removes its held copy")
	assert.Empty(t, r.HeldDir())
}

// A filesystem-only snapshot has no memfile and no snapfile: only what it
// uploads is held, and the restored upload does not look for the rest.
func TestHeldUpload_FilesystemOnly(t *testing.T) {
	ctx := t.Context()
	cacheDir, heldRoot := t.TempDir(), t.TempDir()
	s := newHeldTestSnapshot(t, cacheDir)
	s.snap.FilesystemSnapshot = true
	s.snap.MemorySnapshot = MemorySnapshot{Diff: &build.NoDiff{}, DiffHeader: NewResolvedDiffHeader(nil)}
	s.snap.Snapfile = nil
	store, base := localStore(t)

	u, err := NewUpload(ctx, nil, s.snap, store, storage.CompressConfig{}, nil, storage.UseCasePause, nil, nil)
	require.NoError(t, err)
	dir, err := u.PersistHeld(ctx, heldRoot)
	require.NoError(t, err)

	var m heldManifest
	data, err := os.ReadFile(filepath.Join(dir, heldManifestName))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &m))
	assert.True(t, m.FilesystemOnly)
	assert.ElementsMatch(t, []string{heldRootfsHeader, heldRootfs, heldMetafile}, m.Files)

	require.NoError(t, os.RemoveAll(cacheDir))
	restored, err := RestoreHeldUploads(ctx, heldRoot, nil, store, storage.CompressConfig{}, nil)
	require.NoError(t, err)
	require.Len(t, restored, 1)
	require.NoError(t, restored[0].Run(ctx))

	paths := storage.Paths{BuildID: s.snap.BuildID.String()}
	assert.FileExists(t, filepath.Join(base, paths.DataFile(string(build.Rootfs), storage.CompressionNone)))
	assert.NoFileExists(t, filepath.Join(base, paths.Snapfile()))
	assert.NoFileExists(t, filepath.Join(base, paths.HeaderFile(string(build.Memfile))))
}

// A re-upload that lands in the same process (Relanded) removes the held copy
// as well; a failed Finish keeps it.
func TestHeldUpload_RelandedDropsTheCopy(t *testing.T) {
	ctx := t.Context()
	s := newHeldTestSnapshot(t, t.TempDir())
	store, _ := localStore(t)

	u, err := NewUpload(ctx, nil, s.snap, store, storage.CompressConfig{}, nil, storage.UseCasePause, nil, nil)
	require.NoError(t, err)
	u.Finish(ctx, errors.New("retry budget exhausted"))
	dir, err := u.PersistHeld(ctx, t.TempDir())
	require.NoError(t, err)
	require.DirExists(t, dir)

	require.True(t, u.Relanded(ctx))
	assert.NoDirExists(t, dir)
}

// Restore removes a persist a restart interrupted (no manifest yet, under
// its temporary name), restores the rest, and leaves a directory it cannot
// read in place, reporting it.
func TestRestoreHeldUploads_SkipsWhatItCannotRestore(t *testing.T) {
	ctx := t.Context()
	heldRoot := t.TempDir()
	s := newHeldTestSnapshot(t, t.TempDir())
	store, _ := localStore(t)

	u, err := NewUpload(ctx, nil, s.snap, store, storage.CompressConfig{}, nil, storage.UseCasePause, nil, nil)
	require.NoError(t, err)
	_, err = u.PersistHeld(ctx, heldRoot)
	require.NoError(t, err)

	interrupted := filepath.Join(heldRoot, heldTempPrefix+uuid.NewString()+"-123")
	require.NoError(t, os.MkdirAll(interrupted, 0o700))
	broken := filepath.Join(heldRoot, uuid.NewString())
	require.NoError(t, os.MkdirAll(broken, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(broken, heldManifestName), []byte("{"), 0o600))

	restored, err := RestoreHeldUploads(ctx, heldRoot, nil, store, storage.CompressConfig{}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), broken)
	require.Len(t, restored, 1)
	assert.Equal(t, s.snap.BuildID, restored[0].BuildID())
	assert.NoDirExists(t, interrupted)
	assert.DirExists(t, broken)
}

// No root configured, or none created yet, restores nothing.
func TestRestoreHeldUploads_NoRoot(t *testing.T) {
	restored, err := RestoreHeldUploads(t.Context(), "", nil, nil, storage.CompressConfig{}, nil)
	require.NoError(t, err)
	assert.Empty(t, restored)

	restored, err = RestoreHeldUploads(t.Context(), filepath.Join(t.TempDir(), "absent"), nil, nil, storage.CompressConfig{}, nil)
	require.NoError(t, err)
	assert.Empty(t, restored)
}
