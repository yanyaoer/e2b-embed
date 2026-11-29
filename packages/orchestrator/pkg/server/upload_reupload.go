//go:build linux

package server

import (
	"context"
	"errors"
	"time"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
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

// keepFailedUpload follows a pause upload that ended with err. When the retry
// budget ran out, the local copy is held and still readable: it is kept on
// disk for a restart (persistHeldUpload) and retried at a low rate outside the
// drain (keepReuploading), so storage recovering is enough to bring the layer
// back, without a person re-uploading it.
func (s *Server) keepFailedUpload(ctx context.Context, sbx *sandbox.Sandbox, res *snapshotResult, err error) {
	if !keepsReuploading(err) {
		return
	}
	s.persistHeldUpload(ctx, sbx, res)
	go s.keepReuploading(ctx, sbx, res)
}

// keepReuploading retries res's failed upload until it lands, then ends it
// with relandUpload: the cache lifts the holds and returns the pin, and the
// layer no longer exists only here. Storage being down for days (muse #1255:
// SeaweedFS out of volumes) costs one attempt per interval per held layer.
// It stops without a reland when an attempt fails with an error retrying
// cannot fix, or on shutdown; the copy persistHeldUpload put on disk then
// stays for the next start (resumeHeldUploads).
func (s *Server) keepReuploading(ctx context.Context, sbx *sandbox.Sandbox, res *snapshotResult) {
	reland := res.relandUpload
	if reland == nil {
		reland = func(ctx context.Context) { res.upload.Relanded(ctx) }
	}

	s.reuploadUntilLanded(ctx, sbxlogger.I(sbx).Logger, res.upload.Run, reland)
}

// reuploadUntilLanded runs run every interval, doubling from
// reuploadInitialInterval to reuploadMaxInterval, outside the shutdown drain,
// until an attempt succeeds, which it ends with landed. It reports whether
// that happened: false after an error retrying cannot fix, or at shutdown.
func (s *Server) reuploadUntilLanded(ctx context.Context, log logger.Logger, run func(context.Context) error, landed func(context.Context)) bool {
	if s.shutdownCtx == nil {
		return false
	}
	ctx, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	defer context.AfterFunc(s.shutdownCtx, stop)()

	interval := reuploadInitialInterval
	for attempt := 1; ; attempt++ {
		select {
		case <-ctx.Done():
			log.Warn(ctx, "stopped re-uploading a held snapshot at shutdown",
				zap.Int("attempts", attempt-1))

			return false
		case <-time.After(interval):
		}

		attemptCtx, cancel := context.WithTimeout(ctx, reuploadAttemptTimeout)
		err := run(attemptCtx)
		cancel()

		if err == nil {
			landed(ctx)
			log.Info(ctx, "held snapshot re-uploaded after its upload had failed",
				zap.Int("attempts", attempt))

			return true
		}
		if ctx.Err() != nil {
			continue
		}
		if !isRetryableUploadErr(err) {
			log.Error(ctx, "stopped re-uploading a held snapshot: the error is not retryable",
				zap.Int("attempts", attempt), zap.Error(err))

			return false
		}
		log.Warn(ctx, "held snapshot re-upload failed, retrying",
			zap.Int("attempt", attempt), zap.Duration("next", min(2*interval, reuploadMaxInterval)), zap.Error(err))

		interval = min(2*interval, reuploadMaxInterval)
	}
}

// persistHeldUpload puts res's snapshot in the held-uploads directory, so a
// restart before the re-upload lands still has it to upload. A failure only
// costs that: the in-process re-upload goes on either way.
func (s *Server) persistHeldUpload(ctx context.Context, sbx *sandbox.Sandbox, res *snapshotResult) {
	dir, err := res.upload.PersistHeld(ctx, s.config.HeldUploadsDir)
	switch {
	case err != nil:
		sbxlogger.I(sbx).Error(ctx, "failed to keep a held snapshot on disk: a restart before it is re-uploaded loses it",
			zap.String("held_uploads_dir", s.config.HeldUploadsDir), zap.Error(err))
	case dir != "":
		sbxlogger.I(sbx).Info(ctx, "held snapshot kept on disk until it is re-uploaded", zap.String("dir", dir))
	}
}

// ResumeHeldUploads restores every snapshot a previous run of this node kept
// on disk because its upload failed (persistHeldUpload) and re-uploads each
// in the background until it lands, which removes its directory. Call it once
// at start, after the template cache has emptied the caches. A restored
// upload has no template cache entry: until it lands, the build resumes from
// storage as before and fails, but it no longer needs a person to upload it.
func (s *Server) ResumeHeldUploads(ctx context.Context) {
	uploads, err := sandbox.RestoreHeldUploads(ctx, s.config.HeldUploadsDir, s.uploads, s.persistence, s.config.StorageConfig.CompressConfig, s.featureFlags)
	if err != nil {
		logger.L().Error(ctx, "some held snapshot uploads could not be restored; their directories are left in place",
			zap.String("held_uploads_dir", s.config.HeldUploadsDir), zap.Error(err))
	}
	if len(uploads) == 0 {
		return
	}
	logger.L().Warn(ctx, "restored held snapshot uploads from a previous run",
		zap.String("held_uploads_dir", s.config.HeldUploadsDir), zap.Int("count", len(uploads)))

	for _, u := range uploads {
		go s.resumeHeldUpload(ctx, u)
	}
}

func (s *Server) resumeHeldUpload(ctx context.Context, u *sandbox.Upload) {
	log := logger.L().With(logger.WithBuildID(u.BuildID().String()), zap.String("dir", u.HeldDir()))
	var lastErr error
	run := func(ctx context.Context) error {
		lastErr = u.Run(ctx)

		return lastErr
	}
	if s.reuploadUntilLanded(ctx, log, run, func(ctx context.Context) { u.Finish(ctx, nil) }) {
		return
	}
	if lastErr != nil && !isRetryableUploadErr(lastErr) {
		// Wake whoever waits on the build; the directory stays for a person.
		u.Finish(context.WithoutCancel(ctx), lastErr)
	}
}
