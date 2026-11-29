//go:build linux

package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jellydator/ttlcache/v3"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/retry"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

// outcomeLog stands in for the template cache's upload finisher and records
// every outcome it is called with, in order.
type outcomeLog struct {
	mu       sync.Mutex
	outcomes []template.UploadOutcome
}

func (l *outcomeLog) finish(o template.UploadOutcome) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.outcomes = append(l.outcomes, o)
}

func (l *outcomeLog) got() []template.UploadOutcome {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]template.UploadOutcome(nil), l.outcomes...)
}

// heldUpload is a filesystem-only snapshot upload whose storage writes return
// putErrs in turn and then succeed, wired into a snapshotResult.
func heldUpload(t *testing.T, putErrs ...error) (*snapshotResult, *outcomeLog, *atomic.Int64) {
	t.Helper()

	metaPath := filepath.Join(t.TempDir(), "metadata.json")
	require.NoError(t, os.WriteFile(metaPath, []byte("{}"), 0o600))

	buildID := uuid.New()
	store := storage.NewMockStorageProvider(t)
	blob := storage.NewMockBlob(t)
	store.EXPECT().OpenBlob(mock.Anything, storage.Paths{BuildID: buildID.String()}.Metadata()).Return(blob, nil).Maybe()
	var puts atomic.Int64
	blob.EXPECT().Put(mock.Anything, []byte("{}"), mock.Anything).RunAndReturn(func(context.Context, []byte, ...storage.PutOption) error {
		n := puts.Add(1)
		if int(n) <= len(putErrs) {
			return putErrs[n-1]
		}

		return nil
	}).Maybe()

	uploads := sandbox.NewUploads(nil, store, nil, nil, nil)
	t.Cleanup(uploads.Stop)

	log := &outcomeLog{}
	upload, err := sandbox.NewUpload(t.Context(), uploads, &sandbox.Snapshot{
		BuildID:            buildID,
		FilesystemSnapshot: true,
		MemorySnapshot: sandbox.MemorySnapshot{
			Diff:       &build.NoDiff{},
			DiffHeader: sandbox.NewResolvedDiffHeader(nil),
		},
		RootfsDiff:       &build.NoDiff{},
		RootfsDiffHeader: sandbox.NewResolvedDiffHeader(nil),
		Metafile:         template.NewLocalFileLink(metaPath),
	}, store, storage.CompressConfig{}, nil, storage.UseCasePause, nil, log.finish)
	require.NoError(t, err)

	return &snapshotResult{
		upload:         upload,
		completeUpload: upload.Finish,
		abandonUpload:  upload.Abandon,
	}, log, &puts
}

// fastReuploads shortens the re-upload schedule for one test. Tests that call
// it are not parallel: the schedule is package state.
func fastReuploads(t *testing.T) {
	t.Helper()

	initial, maxInterval := reuploadInitialInterval, reuploadMaxInterval
	reuploadInitialInterval, reuploadMaxInterval = time.Millisecond, 4*time.Millisecond
	t.Cleanup(func() { reuploadInitialInterval, reuploadMaxInterval = initial, maxInterval })
}

func shutdownServer(t *testing.T) (*Server, context.CancelFunc) {
	t.Helper()

	s := &Server{info: &service.ServiceInfo{}, uploadFailedCounter: noop.Int64Counter{}, uploadedBuilds: ttlcache.New[string, struct{}]()}
	s.shutdownCtx, s.shutdown = context.WithCancel(context.Background())
	t.Cleanup(s.shutdown)

	return s, s.shutdown
}

// A pause upload that ran out of its retry budget is retried from the held
// local copy until storage takes it, and then reported landed: the cache gets
// UploadLanded after the UploadFailed, which returns the pin and lifts the
// holds. Storage being down for a while costs one attempt per interval.
func TestKeepReuploading_RelandsOnceStorageRecovers(t *testing.T) {
	fastReuploads(t)
	s, _ := shutdownServer(t)
	storageDown := errors.New("PutObject: 500 Internal Server Error")
	res, log, puts := heldUpload(t, storageDown, storageDown, storageDown)

	res.completeUpload(t.Context(), storageDown)
	s.keepReuploading(t.Context(), testHarvestSandbox(), res)

	assert.Equal(t, []template.UploadOutcome{template.UploadFailed, template.UploadLanded}, log.got())
	assert.Equal(t, int64(4), puts.Load(), "three failed re-uploads, then the one that landed")
	assert.False(t, res.upload.Relanded(t.Context()), "a relanded upload does not reland again")
}

// An attempt that fails with an error retrying cannot fix ends the re-uploads
// without a reland: the layer stays held.
func TestKeepReuploading_StopsOnNonRetryableError(t *testing.T) {
	fastReuploads(t)
	s, _ := shutdownServer(t)
	res, log, puts := heldUpload(t, storage.ErrObjectNotExist)

	res.completeUpload(t.Context(), errors.New("retry budget exhausted"))
	s.keepReuploading(t.Context(), testHarvestSandbox(), res)

	assert.Equal(t, []template.UploadOutcome{template.UploadFailed}, log.got())
	assert.Equal(t, int64(1), puts.Load())
}

// Shutdown ends the re-uploads: a restart loses the held copy either way, so
// a graceful shutdown has nothing to wait for.
func TestKeepReuploading_StopsAtShutdown(t *testing.T) {
	fastReuploads(t)
	s, shutdown := shutdownServer(t)
	storageDown := errors.New("PutObject: 500 Internal Server Error")
	errs := make([]error, 1000)
	for i := range errs {
		errs[i] = storageDown
	}
	res, log, puts := heldUpload(t, errs...)
	res.completeUpload(t.Context(), storageDown)

	done := make(chan struct{})
	go func() {
		s.keepReuploading(t.Context(), testHarvestSandbox(), res)
		close(done)
	}()
	require.Eventually(t, func() bool { return puts.Load() >= 2 }, 5*time.Second, time.Millisecond)
	shutdown()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("keepReuploading did not stop at shutdown")
	}
	assert.Equal(t, []template.UploadOutcome{template.UploadFailed}, log.got())
}

// Relanded acts only after a failed Finish, and once: a landed, abandoned or
// still running upload has nothing to reland.
func TestUploadRelanded_OnlyAfterAFailedFinish(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		end  func(*snapshotResult)
		want bool
	}{
		{name: "still running", end: func(*snapshotResult) {}},
		{name: "landed", end: func(r *snapshotResult) { r.completeUpload(context.Background(), nil) }},
		{name: "abandoned", end: func(r *snapshotResult) { r.abandonUpload(context.Background(), errors.New("discarded")) }},
		{name: "failed", end: func(r *snapshotResult) { r.completeUpload(context.Background(), errors.New("s3 500")) }, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			res, _, _ := heldUpload(t)
			tc.end(res)

			assert.Equal(t, tc.want, res.upload.Relanded(t.Context()))
			assert.False(t, res.upload.Relanded(t.Context()), "never twice")
		})
	}
}

// A retained capture's failed upload stays offered to peers from this node,
// its only copy. Once a re-upload lands, the reland withdraws the offer and
// marks the build uploaded, as a landed first upload would have.
func TestAdvertiseSnapshot_RelandWithdrawsTheOffer(t *testing.T) {
	t.Parallel()

	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.PeerToPeerChunkTransferFlag.Key()).VariationForAll(true))
	ff, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ff.Close(context.WithoutCancel(t.Context())) })

	for _, retained := range []bool{true, false} {
		t.Run(map[bool]string{true: "retained", false: "pause"}[retained], func(t *testing.T) {
			t.Parallel()

			const buildID = "build-1"
			peers := &peerTable{nodes: map[string]string{}}
			s := &Server{
				info:                &service.ServiceInfo{},
				featureFlags:        ff,
				peerRegistry:        peers,
				uploadedBuilds:      ttlcache.New[string, struct{}](),
				uploadFailedCounter: noop.Int64Counter{},
			}
			res, log, _ := heldUpload(t)
			res.completeUpload, res.abandonUpload, res.relandUpload, _ = s.advertiseSnapshot(t.Context(), res.upload, buildID, retained)

			res.completeUpload(t.Context(), errors.New("s3 500"))
			_, offered, err := peers.Lookup(t.Context(), buildID)
			require.NoError(t, err)
			require.Equal(t, retained, offered, "only a retained capture stays offered after a failure")
			require.False(t, s.uploadedBuilds.Has(buildID))

			res.relandUpload(t.Context())

			_, offered, err = peers.Lookup(t.Context(), buildID)
			require.NoError(t, err)
			assert.False(t, offered, "the reland withdraws the offer")
			assert.True(t, s.uploadedBuilds.Has(buildID), "storage has the build now")
			assert.Equal(t, []template.UploadOutcome{template.UploadFailed, template.UploadLanded}, log.got())
		})
	}
}

// Only an upload that ran out of its retry budget is retried from the held
// copy; one that stopped on a non-retryable error is not.
func TestKeepsReuploading(t *testing.T) {
	t.Parallel()

	exhausted := retry.Do(t.Context(), retry.Policy{TotalBudget: time.Millisecond, AttemptTimeout: time.Millisecond, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond, Multiplier: 1},
		isRetryableUploadErr, func(context.Context) error { return errors.New("s3 500") }, nil)
	require.ErrorIs(t, exhausted, retry.ErrBudgetExhausted)
	assert.True(t, keepsReuploading(exhausted))

	terminal := retry.Do(t.Context(), defaultUploadRetryPolicy(), isRetryableUploadErr, func(context.Context) error { return storage.ErrObjectNotExist }, nil)
	require.Error(t, terminal)
	assert.False(t, keepsReuploading(terminal))
	assert.False(t, keepsReuploading(nil))
}
