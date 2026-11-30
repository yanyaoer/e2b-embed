package orchestrator

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/db/pkg/types"
	"github.com/e2b-dev/infra/packages/db/queries"
	"github.com/e2b-dev/infra/packages/shared/pkg/uploadresult"
)

// fakeUploadDB keeps build statuses in memory and applies the SQL guard of
// SetSnapshotBuildUploadOutcome (only unlanded rows move).
type fakeUploadDB struct {
	mu      sync.Mutex
	status  map[uuid.UUID]types.BuildStatus
	reason  map[uuid.UUID]string
	sandbox map[uuid.UUID]string
}

func newFakeUploadDB() *fakeUploadDB {
	return &fakeUploadDB{status: map[uuid.UUID]types.BuildStatus{}, reason: map[uuid.UUID]string{}, sandbox: map[uuid.UUID]string{}}
}

func (f *fakeUploadDB) add(status types.BuildStatus, sandboxID string) uuid.UUID {
	id := uuid.New()
	f.status[id] = status
	f.sandbox[id] = sandboxID

	return id
}

func (f *fakeUploadDB) ListUnlandedSnapshotBuilds(_ context.Context, maxRows int32) ([]queries.ListUnlandedSnapshotBuildsRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var rows []queries.ListUnlandedSnapshotBuildsRow
	for id, s := range f.status {
		if s.UploadUnlanded() && int32(len(rows)) < maxRows {
			rows = append(rows, queries.ListUnlandedSnapshotBuildsRow{BuildID: id, Status: s, SandboxID: f.sandbox[id]})
		}
	}

	return rows, nil
}

func (f *fakeUploadDB) SetSnapshotBuildUploadOutcome(_ context.Context, arg queries.SetSnapshotBuildUploadOutcomeParams) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.status[arg.BuildID].UploadUnlanded() {
		return 0, nil
	}
	f.status[arg.BuildID] = arg.Status
	f.reason[arg.BuildID] = arg.Reason.Message

	return 1, nil
}

type fakeInvalidator struct{ ids []string }

func (f *fakeInvalidator) Invalidate(_ context.Context, sandboxID string) {
	f.ids = append(f.ids, sandboxID)
}

// A pending build stays pending until its node records a result; a failure
// makes it upload_failed, and a later landing (a re-upload) makes it success.
// Each change drops the sandbox's cached snapshot.
func TestReconcileUploadOutcomes_PendingFailedThenLanded(t *testing.T) {
	ctx := t.Context()
	db := newFakeUploadDB()
	results := uploadresult.NewMemoryStore()
	cache := &fakeInvalidator{}
	build := db.add(types.BuildStatusUploadPending, "sbx-1")
	other := db.add(types.BuildStatusSuccess, "sbx-2")

	n, err := reconcileUploadOutcomesOnce(ctx, db, results, cache)
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.Equal(t, types.BuildStatusUploadPending, db.status[build], "nothing recorded yet: still pending")

	require.NoError(t, results.Record(ctx, build, errors.New("retry budget exhausted")))
	n, err = reconcileUploadOutcomesOnce(ctx, db, results, cache)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Equal(t, types.BuildStatusUploadFailed, db.status[build])
	assert.Contains(t, db.reason[build], "retry budget exhausted")

	n, err = reconcileUploadOutcomesOnce(ctx, db, results, cache)
	require.NoError(t, err)
	assert.Zero(t, n, "an upload_failed build is not rewritten for the same failure")

	require.NoError(t, results.Record(ctx, build, nil))
	n, err = reconcileUploadOutcomesOnce(ctx, db, results, cache)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Equal(t, types.BuildStatusSuccess, db.status[build])
	assert.Equal(t, []string{"sbx-1", "sbx-1"}, cache.ids)
	assert.Equal(t, types.BuildStatusSuccess, db.status[other])
}

// A result the node records before the API writes upload_pending (a fast
// upload) is still picked up on the next pass.
func TestReconcileUploadOutcomes_ResultBeforePending(t *testing.T) {
	ctx := t.Context()
	db := newFakeUploadDB()
	results := uploadresult.NewMemoryStore()
	id := uuid.New()
	require.NoError(t, results.Record(ctx, id, nil))
	db.status[id] = types.BuildStatusUploadPending
	db.sandbox[id] = "sbx"

	n, err := reconcileUploadOutcomesOnce(ctx, db, results, nil)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Equal(t, types.BuildStatusSuccess, db.status[id])
}

func TestPauseBuildStatus(t *testing.T) {
	assert.Equal(t, types.BuildStatusSuccess, (&Orchestrator{}).pauseBuildStatus())
	assert.Equal(t, types.BuildStatusUploadPending, (&Orchestrator{recordUploadPending: true}).pauseBuildStatus())
}

// An unlanded snapshot is placed only on its origin node, and refused when
// that node is unavailable instead of falling back to another node.
func TestUnlandedSnapshotCandidates(t *testing.T) {
	_, err := unlandedSnapshotCandidates(nil, "node-a")
	require.ErrorIs(t, err, errOriginUnavailable)
	assert.Contains(t, err.Error(), "node-a")

	origin := &nodemanager.Node{ID: "node-a"}
	got, err := unlandedSnapshotCandidates(origin, "node-a")
	require.NoError(t, err)
	assert.Equal(t, []*nodemanager.Node{origin}, got)
}

func TestBuildStatusUploadUnlanded(t *testing.T) {
	assert.True(t, types.BuildStatusUploadPending.UploadUnlanded())
	assert.True(t, types.BuildStatusUploadFailed.UploadUnlanded())
	assert.False(t, types.BuildStatusSuccess.UploadUnlanded())
	assert.False(t, types.BuildStatusFailed.UploadUnlanded())
}
