//go:build linux

package build

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
)

// A held diff is the only copy of a layer whose upload failed: its TTL must not
// drop it, while an unheld diff added at the same time expires as usual.
func TestDiffStoreHeldSurvivesTTL(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)
	flags := flagsWithMaxBuildCachePercentage(t, 100)

	synctest.Test(t, func(t *testing.T) {
		ttl := 1 * time.Second
		store, err := NewDiffStore(c, flags, cachePath, ttl, 60*time.Second)
		require.NoError(t, err)
		store.Start(t.Context())
		t.Cleanup(store.Close)

		held := newRootFSDiff(t, cachePath, "held-build")
		store.Add(held)
		plain := newRootFSDiff(t, cachePath, "plain-build")
		store.Add(plain)

		require.True(t, store.Hold(held.CacheKey()), "the diff was cached when held")

		time.Sleep(10 * ttl)

		assert.True(t, store.Has(held), "a held diff outlives its TTL")
		assert.False(t, store.Has(plain), "an unheld diff still expires")
	})
}

// A re-Add of a held diff (the same build cached again) must not put it back
// on the TTL clock.
func TestDiffStoreHeldReAddKeepsNoTTL(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)
	flags := flagsWithMaxBuildCachePercentage(t, 100)

	synctest.Test(t, func(t *testing.T) {
		ttl := 1 * time.Second
		store, err := NewDiffStore(c, flags, cachePath, ttl, 60*time.Second)
		require.NoError(t, err)
		store.Start(t.Context())
		t.Cleanup(store.Close)

		diff := newRootFSDiff(t, cachePath, "held-readd")
		store.Add(diff)
		store.Hold(diff.CacheKey())
		store.Add(diff)

		time.Sleep(10 * ttl)

		assert.True(t, store.Has(diff))
	})
}

// A hold on a key that is not cached yet still protects the diff once it is
// added: the upload can fail before the diff reaches the store.
func TestDiffStoreHoldBeforeAdd(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)
	flags := flagsWithMaxBuildCachePercentage(t, 100)

	synctest.Test(t, func(t *testing.T) {
		ttl := 1 * time.Second
		store, err := NewDiffStore(c, flags, cachePath, ttl, 60*time.Second)
		require.NoError(t, err)
		store.Start(t.Context())
		t.Cleanup(store.Close)

		diff := newRootFSDiff(t, cachePath, "held-early")
		assert.False(t, store.Hold(diff.CacheKey()), "nothing cached yet")
		store.Add(diff)

		time.Sleep(10 * ttl)

		assert.True(t, store.Has(diff))
	})
}

// Disk-pressure eviction skips a held diff and picks the next-oldest instead.
// Unlike Pin, Unpin (the provisional swap's) does not lift a hold.
func TestDiffStoreHeldSkippedByEviction(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)
	flags := flagsWithMaxBuildCachePercentage(t, 100)
	store, err := NewDiffStore(c, flags, cachePath, 60*time.Second, 4*time.Second)
	require.NoError(t, err)

	oldest := newRootFSDiff(t, cachePath, "held-oldest")
	store.Add(oldest)
	newer := newRootFSDiff(t, cachePath, "held-newer")
	store.Add(newer)

	store.Pin(oldest.CacheKey())
	store.Hold(oldest.CacheKey())
	store.Unpin(oldest.CacheKey())

	// Hold's lookup refreshes the held entry's LRU position, so the first scan
	// picks the newer one either way; the second scan has nothing but the held
	// entry left and must still leave it alone.
	for range 2 {
		_, err = store.deleteOldestFromCache(t.Context())
		require.NoError(t, err)
	}
	assert.False(t, store.isBeingDeleted(oldest.CacheKey()), "a held diff is never scheduled")
	assert.True(t, store.isBeingDeleted(newer.CacheKey()))
}

// A delete scheduled before the hold landed is cancelled by Hold, and the diff
// survives past the delete's delay.
func TestDiffStoreHoldCancelsScheduledDelete(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)
	flags := flagsWithMaxBuildCachePercentage(t, 100)

	synctest.Test(t, func(t *testing.T) {
		delay := 4 * time.Second
		store, err := NewDiffStore(c, flags, cachePath, 60*time.Second, delay)
		require.NoError(t, err)

		diff := newRootFSDiff(t, cachePath, "held-scheduled")
		store.Add(diff)

		_, err = store.deleteOldestFromCache(t.Context())
		require.NoError(t, err)
		require.True(t, store.isBeingDeleted(diff.CacheKey()), "the delete is scheduled")

		store.Hold(diff.CacheKey())
		time.Sleep(2 * delay)
		synctest.Wait()

		assert.True(t, store.Has(diff), "the held diff survives the scheduled delete")
	})
}

// Once a later re-upload put the layer in storage, Unhold returns the diff to
// the store's TTL: it expires like any other diff.
func TestDiffStoreUnholdReturnsToTTL(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)
	flags := flagsWithMaxBuildCachePercentage(t, 100)

	synctest.Test(t, func(t *testing.T) {
		ttl := 1 * time.Second
		store, err := NewDiffStore(c, flags, cachePath, ttl, 60*time.Second)
		require.NoError(t, err)
		store.Start(t.Context())
		t.Cleanup(store.Close)

		relanded := newRootFSDiff(t, cachePath, "relanded-build")
		store.Add(relanded)
		still := newRootFSDiff(t, cachePath, "still-held-build")
		store.Add(still)

		require.True(t, store.Hold(relanded.CacheKey()))
		require.True(t, store.Hold(still.CacheKey()))
		time.Sleep(10 * ttl)
		require.True(t, store.Has(relanded), "held through the TTL before the re-upload")

		require.True(t, store.Unhold(relanded.CacheKey()), "the diff was cached when unheld")
		assert.False(t, store.isHeld(relanded.CacheKey()))
		time.Sleep(10 * ttl)

		assert.False(t, store.Has(relanded), "an unheld diff expires again")
		assert.True(t, store.Has(still), "lifting one hold leaves the others")
	})
}
