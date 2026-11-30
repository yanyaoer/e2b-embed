package sandbox

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/uploadresult"
)

// The upload's outcome is recorded for the API (it moves a paused build out
// of upload_pending by it): a failed Finish records Failed with its reason,
// and a re-upload that lands later (Relanded) replaces it with Landed.
func TestUploadResult_RecordsFailureThenReland(t *testing.T) {
	ctx := t.Context()
	uploads, _ := newUploads(t)
	results := uploadresult.NewMemoryStore()
	uploads.results = results
	s := newHeldTestSnapshot(t, t.TempDir())
	store, _ := localStore(t)

	u, err := NewUpload(ctx, uploads, s.snap, store, storage.CompressConfig{}, nil, storage.UseCasePause, nil, nil)
	require.NoError(t, err)

	got, err := results.Get(ctx, s.snap.BuildID)
	require.NoError(t, err)
	assert.Equal(t, uploadresult.Unknown, got.State, "nothing is recorded before the upload ends")

	u.Finish(ctx, errors.New("retry budget exhausted"))
	got, err = results.Get(ctx, s.snap.BuildID)
	require.NoError(t, err)
	assert.Equal(t, uploadresult.Result{State: uploadresult.Failed, Reason: "retry budget exhausted"}, got)

	require.True(t, u.Relanded(ctx))
	got, err = results.Get(ctx, s.snap.BuildID)
	require.NoError(t, err)
	assert.Equal(t, uploadresult.Landed, got.State)
}

// An upload that lands records Landed.
func TestUploadResult_RecordsLanded(t *testing.T) {
	ctx := t.Context()
	uploads, _ := newUploads(t)
	results := uploadresult.NewMemoryStore()
	uploads.results = results
	s := newHeldTestSnapshot(t, t.TempDir())
	store, _ := localStore(t)

	u, err := NewUpload(ctx, uploads, s.snap, store, storage.CompressConfig{}, nil, storage.UseCasePause, nil, nil)
	require.NoError(t, err)
	u.Finish(ctx, nil)

	got, err := results.Get(ctx, s.snap.BuildID)
	require.NoError(t, err)
	assert.Equal(t, uploadresult.Landed, got.State)
}
