//go:build linux

package template

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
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

// Only the first finish acts: a later landed finish of the same upload cannot
// return a pin the failed finish kept, and nothing panics on a nil build store.
func TestUploadFinisher_FailedHoldIsFirstFinishOnly(t *testing.T) {
	t.Parallel()

	c, _ := newReleaseTestCache(t, time.Hour, true, true)
	tmpl := newLayerTestTemplate("layer", layerKindPause)
	tmpl.lm.upload.Store(0)
	tmpl.resolve()

	finish := c.uploadFinisher(tmpl, pinForTest(t, c, tmpl), "build/memfile", "build/rootfs.ext4")
	finish(UploadFailed)
	finish(UploadLanded)

	assert.True(t, c.pinHolding(tmpl))
	assert.Equal(t, UploadFailed, UploadOutcome(tmpl.lm.upload.Load()))
}
