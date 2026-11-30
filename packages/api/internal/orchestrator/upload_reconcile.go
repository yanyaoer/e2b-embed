package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/db/pkg/types"
	"github.com/e2b-dev/infra/packages/db/queries"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/uploadresult"
)

const (
	// uploadReconcileInterval is how often unlanded snapshot builds are
	// checked against the results nodes record. A build waits at most this
	// long after its upload lands before it may resume on another node.
	uploadReconcileInterval = 15 * time.Second
	// uploadReconcileBatch bounds one pass; the rest wait for the next.
	uploadReconcileBatch = 500
)

// uploadOutcomeDB is the part of the database the reconciler uses.
type uploadOutcomeDB interface {
	ListUnlandedSnapshotBuilds(ctx context.Context, maxRows int32) ([]queries.ListUnlandedSnapshotBuildsRow, error)
	SetSnapshotBuildUploadOutcome(ctx context.Context, arg queries.SetSnapshotBuildUploadOutcomeParams) (int64, error)
}

// pauseBuildStatus is what a pause records once the node took the snapshot:
// success, or upload_pending until the node reports the upload landed.
func (o *Orchestrator) pauseBuildStatus() types.BuildStatus {
	if o.recordUploadPending {
		return types.BuildStatusUploadPending
	}

	return types.BuildStatusSuccess
}

// reconcileUploadOutcomes moves unlanded snapshot builds on by the results
// their nodes record, every interval, until ctx ends. #1269.
func (o *Orchestrator) reconcileUploadOutcomes(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := reconcileUploadOutcomesOnce(ctx, o.sqlcDB, o.uploadResults, o.snapshotCache); err != nil {
				logger.L().Warn(ctx, "reconciling snapshot upload outcomes", zap.Error(err))
			}
		}
	}
}

// reconcileUploadOutcomesOnce makes one pass: a build whose upload landed
// becomes success, one whose upload gave up becomes upload_failed (with the
// node's reason), and nothing recorded leaves it as it is. It drops the
// cached snapshot of every sandbox it changed, so the next resume reads the
// new status, and returns how many builds it changed.
func reconcileUploadOutcomesOnce(ctx context.Context, db uploadOutcomeDB, results uploadresult.Store, cache SnapshotCacheInvalidator) (int, error) {
	rows, err := db.ListUnlandedSnapshotBuilds(ctx, uploadReconcileBatch)
	if err != nil {
		return 0, err
	}

	changed := 0
	for _, row := range rows {
		if ctx.Err() != nil {
			return changed, ctx.Err()
		}

		result, err := results.Get(ctx, row.BuildID)
		if err != nil {
			logger.L().Warn(ctx, "reading snapshot upload result", logger.WithBuildID(row.BuildID.String()), zap.Error(err))

			continue
		}

		params := queries.SetSnapshotBuildUploadOutcomeParams{BuildID: row.BuildID}
		switch {
		case result.State == uploadresult.Landed:
			params.Status = types.BuildStatusSuccess
		case result.State == uploadresult.Failed && row.Status != types.BuildStatusUploadFailed:
			params.Status = types.BuildStatusUploadFailed
			params.Reason = types.BuildReason{Message: "snapshot upload did not land: " + result.Reason}
		default:
			continue
		}

		n, err := db.SetSnapshotBuildUploadOutcome(ctx, params)
		if err != nil {
			logger.L().Warn(ctx, "recording snapshot upload outcome", logger.WithBuildID(row.BuildID.String()), zap.Error(err))

			continue
		}
		if n == 0 {
			continue
		}

		changed++
		logger.L().Info(ctx, "snapshot upload outcome recorded",
			logger.WithBuildID(row.BuildID.String()),
			logger.WithSandboxID(row.SandboxID),
			zap.String("status", string(params.Status)),
		)
		if cache != nil {
			cache.Invalidate(context.WithoutCancel(ctx), row.SandboxID)
		}
	}

	return changed, nil
}

// errOriginUnavailable says an unlanded snapshot's origin node cannot take it.
var errOriginUnavailable = errors.New("snapshot upload has not landed and its origin node is unavailable")

// unlandedSnapshotCandidates is the only placement candidate for a snapshot
// whose upload has not landed: origin, the vetted node it was taken on (nil
// when it is gone, not accepting requests or outside the partition).
func unlandedSnapshotCandidates(origin *nodemanager.Node, originID string) ([]*nodemanager.Node, error) {
	if origin == nil {
		return nil, fmt.Errorf("%w: node %s", errOriginUnavailable, originID)
	}

	return []*nodemanager.Node{origin}, nil
}
