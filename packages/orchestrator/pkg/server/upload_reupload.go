//go:build linux

package server

import (
	"context"
	"errors"
	"time"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	sbxlogger "github.com/e2b-dev/infra/packages/shared/pkg/logger/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/retry"
)

// A pause upload that ran out of its retry budget leaves its snapshot held on
// this node as the only copy (template.Cache.uploadFinisher). keepReuploading
// retries it from there at these intervals, doubling from the first to the
// cap, until it lands, fails for good, or the server shuts down. Variables so
// tests can shorten them.
var (
	reuploadInitialInterval = 1 * time.Minute
	reuploadMaxInterval     = 10 * time.Minute
	reuploadAttemptTimeout  = uploadTimeout
)

// keepsReuploading reports whether a pause upload that ended with err is
// retried from its held copy: only one that ran out of its retry budget. One
// that stopped on an error retrying cannot fix would only fail again.
func keepsReuploading(err error) bool {
	return errors.Is(err, retry.ErrBudgetExhausted)
}

// keepReuploading retries res's failed upload until it lands, then ends it
// with relandUpload: the cache lifts the holds and returns the pin, and the
// layer no longer exists only here. Storage being down for days (muse #1255:
// SeaweedFS out of volumes) costs one attempt per interval per held layer.
// It stops without a reland when an attempt fails with an error retrying
// cannot fix, or on shutdown: a restart loses the held copy either way, so
// there is nothing for a graceful shutdown to wait for.
func (s *Server) keepReuploading(ctx context.Context, sbx *sandbox.Sandbox, res *snapshotResult) {
	if s.shutdownCtx == nil {
		return
	}
	ctx, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	defer context.AfterFunc(s.shutdownCtx, stop)()

	reland := res.relandUpload
	if reland == nil {
		reland = func(ctx context.Context) { res.upload.Relanded(ctx) }
	}

	interval := reuploadInitialInterval
	for attempt := 1; ; attempt++ {
		select {
		case <-ctx.Done():
			sbxlogger.I(sbx).Warn(ctx, "stopped re-uploading a held snapshot at shutdown: the local copy is lost with this process",
				zap.Int("attempts", attempt-1))

			return
		case <-time.After(interval):
		}

		attemptCtx, cancel := context.WithTimeout(ctx, reuploadAttemptTimeout)
		err := res.upload.Run(attemptCtx)
		cancel()

		if err == nil {
			reland(ctx)
			sbxlogger.I(sbx).Info(ctx, "held snapshot re-uploaded after its upload had failed",
				zap.Int("attempts", attempt))

			return
		}
		if ctx.Err() != nil {
			continue
		}
		if !isRetryableUploadErr(err) {
			sbxlogger.I(sbx).Error(ctx, "stopped re-uploading a held snapshot: the error is not retryable",
				zap.Int("attempts", attempt), zap.Error(err))

			return
		}
		sbxlogger.I(sbx).Warn(ctx, "held snapshot re-upload failed, retrying",
			zap.Int("attempt", attempt), zap.Duration("next", min(2*interval, reuploadMaxInterval)), zap.Error(err))

		interval = min(2*interval, reuploadMaxInterval)
	}
}
