// Package uploadresult records, per snapshot build, whether the orchestrator's
// upload of it to object storage landed. The orchestrator writes it when an
// upload finishes (and again when a re-upload of a failed one lands); the API
// reads it to move a paused build out of upload_pending.
//
// It is a durable key next to the orchestrator's upload-done pub/sub signal,
// which is fire-and-forget: an API that is not subscribed at that moment, or
// restarts, would otherwise never learn the outcome.
package uploadresult

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// TTL bounds how long a result is kept. It must outlive the time a build can
// stay upload_pending before the API reads it: the orchestrator's upload
// budget (2 h) plus the background re-upload of a held layer, which keeps
// trying until storage takes it.
const TTL = 14 * 24 * time.Hour

const (
	keyPrefix    = "orchestrator:upload:result:" // followed by the build ID
	landedValue  = "landed"
	failedPrefix = "failed:"
)

// State is a build's recorded upload outcome.
type State int

const (
	// Unknown: nothing recorded (still uploading, never uploaded, or expired).
	Unknown State = iota
	// Landed: the snapshot is in object storage.
	Landed
	// Failed: the upload gave up; the node may still hold the only copy and
	// keep re-uploading it, in which case a later Landed replaces this.
	Failed
)

// Result is one recorded outcome.
type Result struct {
	State State
	// Reason is the upload error of a Failed result.
	Reason string
}

// Key is the Redis key of buildID's result.
func Key(buildID uuid.UUID) string {
	return keyPrefix + buildID.String()
}

// Encode turns an upload's outcome (nil = landed) into the stored value.
func Encode(uploadErr error) string {
	if uploadErr == nil {
		return landedValue
	}

	return failedPrefix + uploadErr.Error()
}

// Decode reads a stored value; anything it does not recognise is Unknown.
func Decode(value string) Result {
	switch {
	case value == landedValue:
		return Result{State: Landed}
	case strings.HasPrefix(value, failedPrefix):
		return Result{State: Failed, Reason: strings.TrimPrefix(value, failedPrefix)}
	default:
		return Result{State: Unknown}
	}
}

// Store reads and writes results.
type Store interface {
	Record(ctx context.Context, buildID uuid.UUID, uploadErr error) error
	Get(ctx context.Context, buildID uuid.UUID) (Result, error)
}

// NewRedisStore keeps results in Redis. A nil client gives a nil Store.
func NewRedisStore(client redis.UniversalClient) Store {
	if client == nil {
		return nil
	}

	return &redisStore{client: client}
}

type redisStore struct {
	client redis.UniversalClient
}

func (s *redisStore) Record(ctx context.Context, buildID uuid.UUID, uploadErr error) error {
	return s.client.Set(ctx, Key(buildID), Encode(uploadErr), TTL).Err()
}

func (s *redisStore) Get(ctx context.Context, buildID uuid.UUID) (Result, error) {
	value, err := s.client.Get(ctx, Key(buildID)).Result()
	if errors.Is(err, redis.Nil) {
		return Result{State: Unknown}, nil
	}
	if err != nil {
		return Result{}, err
	}

	return Decode(value), nil
}

// MemoryStore keeps results in memory, for tests.
type MemoryStore struct {
	mu     sync.Mutex
	values map[uuid.UUID]string
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{values: map[uuid.UUID]string{}}
}

func (s *MemoryStore) Record(_ context.Context, buildID uuid.UUID, uploadErr error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.values[buildID] = Encode(uploadErr)

	return nil
}

func (s *MemoryStore) Get(_ context.Context, buildID uuid.UUID) (Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	value, ok := s.values[buildID]
	if !ok {
		return Result{State: Unknown}, nil
	}

	return Decode(value), nil
}
