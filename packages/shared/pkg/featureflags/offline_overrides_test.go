package featureflags

import (
	"testing"

	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Test-only flags: the overrides write the shared offline store, so these
// tests never touch a real flag another test reads.
var (
	overrideTestBool = NewBoolFlag("test-offline-override-bool", false)
	overrideTestJSON = NewJSONFlag("test-offline-override-json", ldvalue.FromJSONMarshal(map[string]any{"enabled": false}))
	overrideTestKeep = NewBoolFlag("test-offline-override-untouched", false)
)

// Not parallel: Update on the shared offline store races any client another
// parallel test is building on it (concurrent map write inside the SDK).
//
//nolint:paralleltest // writes the shared offline store
func TestApplyOfflineOverrides_ReplacesFallbacks(t *testing.T) {
	keys, err := applyOfflineOverrides(`{"test-offline-override-bool": true, "test-offline-override-json": {"enabled": true, "bestEffort": true}}`)
	require.NoError(t, err)
	assert.Equal(t, []string{"test-offline-override-bool", "test-offline-override-json"}, keys)

	client, err := NewClientWithDatasource(launchDarklyOfflineStore)
	require.NoError(t, err)

	assert.True(t, client.BoolFlag(t.Context(), overrideTestBool))
	got := client.JSONFlag(t.Context(), overrideTestJSON)
	assert.True(t, got.GetByKey("enabled").BoolValue())
	assert.True(t, got.GetByKey("bestEffort").BoolValue())
	assert.False(t, client.BoolFlag(t.Context(), overrideTestKeep), "a flag not named keeps its fallback")
}

func TestApplyOfflineOverrides_EmptyAppliesNothing(t *testing.T) {
	t.Parallel()

	keys, err := applyOfflineOverrides("")
	require.NoError(t, err)
	assert.Empty(t, keys)
}

// A malformed value must stop the node from starting rather than leave it on
// the fallbacks it was meant to change.
//
//nolint:paralleltest // a valid entry before the bad one would write the shared store
func TestApplyOfflineOverrides_RejectsMalformed(t *testing.T) {
	for _, raw := range []string{
		`not json`,
		`["memfile-diff-dedup"]`,
		`{"": true}`,
		`{"test-offline-override-bool": null}`,
	} {
		_, err := applyOfflineOverrides(raw)
		assert.Error(t, err, raw)
	}
}
