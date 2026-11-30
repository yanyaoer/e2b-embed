package uploadresult

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEncodeDecode(t *testing.T) {
	assert.Equal(t, Result{State: Landed}, Decode(Encode(nil)))
	assert.Equal(t, Result{State: Failed, Reason: "put: 500: failed: again"}, Decode(Encode(errors.New("put: 500: failed: again"))))
	assert.Equal(t, Result{State: Unknown}, Decode(""))
	assert.Equal(t, Result{State: Unknown}, Decode("something else"))
}

func TestMemoryStore_LaterRecordReplaces(t *testing.T) {
	ctx := t.Context()
	s := NewMemoryStore()
	id := uuid.New()

	got, err := s.Get(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, Unknown, got.State)

	require.NoError(t, s.Record(ctx, id, errors.New("budget")))
	got, err = s.Get(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, Failed, got.State)

	require.NoError(t, s.Record(ctx, id, nil))
	got, err = s.Get(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, Landed, got.State)
}

func TestNewRedisStore_NilClient(t *testing.T) {
	assert.Nil(t, NewRedisStore(nil))
}
