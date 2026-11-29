//go:build linux

package template

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A failed upload leaves the entry as the only copy of the snapshot, so its
// finish keeps the upload's pin: the entry stays reachable to a lookup after
// its TTL and after every sandbox has returned its own pin. A landed or
// abandoned upload returns the pin as before.
func TestUploadFinisher_FailedKeepsThePin(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		outcome  UploadOutcome
		wantHeld bool
	}{
		{outcome: UploadLanded, wantHeld: false},
		{outcome: UploadFailed, wantHeld: true},
		{outcome: UploadAbandoned, wantHeld: false},
	} {
		t.Run(fmt.Sprint(tc.outcome), func(t *testing.T) {
			t.Parallel()

			c, _ := newReleaseTestCache(t, time.Hour, true, true)
			tmpl := newLayerTestTemplate("layer", layerKindPause)
			tmpl.lm.upload.Store(0)
			tmpl.resolve()

			releaseSandbox := admit(t, c, tmpl)
			finish := c.uploadFinisher(tmpl, pinForTest(t, c, tmpl))
			releaseSandbox()

			finish(tc.outcome)

			assert.Equal(t, tc.wantHeld, c.pinHolding(tmpl), "upload pin after the finish")
			if tc.wantHeld {
				assert.True(t, resident(c, tmpl.key), "the only copy stays reachable")
				tmpl.assertNotClosed(t)
			}
		})
	}
}

// A re-upload that lands after the failed finish reports UploadLanded: that
// returns the pin the failure kept and moves the mark to landed, so the entry
// leaves the unlanded count (which reads the mark) and goes back to its TTL.
// Nothing panics on a nil build store.
func TestUploadFinisher_FailedThenRelandedReturnsThePin(t *testing.T) {
	t.Parallel()

	c, _ := newReleaseTestCache(t, time.Hour, true, true)
	tmpl := newLayerTestTemplate("layer", layerKindPause)
	tmpl.lm.upload.Store(0)
	tmpl.resolve()

	releaseSandbox := admit(t, c, tmpl)
	finish := c.uploadFinisher(tmpl, pinForTest(t, c, tmpl), "build/memfile", "build/rootfs.ext4")
	releaseSandbox()
	finish(UploadFailed)
	require.True(t, c.pinHolding(tmpl))

	finish(UploadLanded)

	assert.False(t, c.pinHolding(tmpl), "the reland returns the pin")
	assert.Equal(t, UploadLanded, UploadOutcome(tmpl.lm.upload.Load()))
	assert.True(t, resident(c, tmpl.key), "the entry stays cached on its TTL")
}

// Every other later finish is a no-op: a second failure keeps the one pin, and
// nothing after a reland, a landed or an abandoned first finish acts again.
func TestUploadFinisher_OtherLaterFinishesDoNothing(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		calls   []UploadOutcome
		want    UploadOutcome
		pinHeld bool
	}{
		{name: "failed twice", calls: []UploadOutcome{UploadFailed, UploadFailed}, want: UploadFailed, pinHeld: true},
		{name: "failed then abandoned", calls: []UploadOutcome{UploadFailed, UploadAbandoned}, want: UploadFailed, pinHeld: true},
		{name: "relanded twice", calls: []UploadOutcome{UploadFailed, UploadLanded, UploadLanded}, want: UploadLanded},
		{name: "relanded then failed", calls: []UploadOutcome{UploadFailed, UploadLanded, UploadFailed}, want: UploadLanded},
		{name: "landed then failed", calls: []UploadOutcome{UploadLanded, UploadFailed}, want: UploadLanded},
		{name: "abandoned then landed", calls: []UploadOutcome{UploadAbandoned, UploadLanded}, want: UploadAbandoned},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			c, _ := newReleaseTestCache(t, time.Hour, true, true)
			tmpl := newLayerTestTemplate("layer", layerKindPause)
			tmpl.lm.upload.Store(0)
			tmpl.resolve()

			var releases int
			pin := pinForTest(t, c, tmpl)
			finish := c.uploadFinisher(tmpl, func() { releases++; pin() })
			for _, o := range tc.calls {
				finish(o)
			}

			assert.Equal(t, tc.pinHeld, c.pinHolding(tmpl))
			assert.LessOrEqual(t, releases, 1, "the pin is returned at most once")
			assert.Equal(t, tc.want, UploadOutcome(tmpl.lm.upload.Load()))
		})
	}
}
