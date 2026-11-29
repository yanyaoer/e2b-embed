package featureflags

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"sync"

	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
)

// offlineOverridesEnv names a JSON object of flag key -> value that replaces
// the code fallbacks when the client runs offline (no LaunchDarkly key). A
// self-hosted node has no other way to turn a flag on, so this is how a
// single node is canaried, e.g.
//
//	E2B_FEATURE_FLAG_OVERRIDES='{"memfile-diff-dedup":{"enabled":true}}'
//
// It has no effect when the client is connected to LaunchDarkly.
const offlineOverridesEnv = "E2B_FEATURE_FLAG_OVERRIDES"

// applyOfflineOverrides writes the overrides in raw into the offline store and
// returns the keys it applied, sorted. An empty raw applies nothing. A raw that
// is not a JSON object is an error: a typo must not silently run a node on the
// fallbacks it was meant to change.
func applyOfflineOverrides(raw string) ([]string, error) {
	if raw == "" {
		return nil, nil
	}

	var overrides map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &overrides); err != nil {
		return nil, fmt.Errorf("%s is not a JSON object of flag key to value: %w", offlineOverridesEnv, err)
	}

	keys := make([]string, 0, len(overrides))
	for key, value := range overrides {
		if key == "" {
			return nil, fmt.Errorf("%s has an empty flag key", offlineOverridesEnv)
		}
		v := ldvalue.Parse(value)
		if v.IsNull() {
			return nil, fmt.Errorf("%s: flag %q has a null value", offlineOverridesEnv, key)
		}
		launchDarklyOfflineStore.Update(launchDarklyOfflineStore.Flag(key).ValueForAll(v))
		keys = append(keys, key)
	}
	sort.Strings(keys)

	return keys, nil
}

func applyOfflineOverridesFromEnv() ([]string, error) {
	offlineOverridesOnce.Do(func() {
		offlineOverridesKeys, offlineOverridesErr = applyOfflineOverrides(os.Getenv(offlineOverridesEnv))
	})

	return offlineOverridesKeys, offlineOverridesErr
}

// The overrides are written once, before the first offline client is built:
// the test data source's Update races a client already reading the store, so
// a second client must not re-apply them. Concurrent first callers wait on the
// Once until the store is written.
var (
	offlineOverridesOnce sync.Once
	offlineOverridesKeys []string
	offlineOverridesErr  error
)
