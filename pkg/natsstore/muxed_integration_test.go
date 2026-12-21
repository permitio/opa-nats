//go:build integration

package natsstore

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/open-policy-agent/opa/v1/logging"
	"github.com/open-policy-agent/opa/v1/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMuxedTenantIsolation_Integration exercises the real NATS-touching paths:
// a single muxed bucket "DATA" with keys "<tenant>.<...>", verifying that
// per-tenant access reads ONLY that tenant's slice and lands at the same OPA
// path as the old bucket-per-tenant layout (data.nats.kv.<tenant>.<...>).
func TestMuxedTenantIsolation_Integration(t *testing.T) {
	srv := startJetStream(t)
	nc, err := nats.Connect(srv.ClientURL(), nats.Timeout(time.Second))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := nc.JetStream()
	require.NoError(t, err)

	kv, err := js.CreateKeyValue(&nats.KeyValueConfig{Bucket: "DATA", History: 1})
	require.NoError(t, err)

	_, err = kv.PutString("t1.members", `["alice","bob"]`)
	require.NoError(t, err)
	_, err = kv.PutString("t1.profile.name", `"acme"`)
	require.NoError(t, err)
	_, err = kv.PutString("t2.secret", `"must-not-leak"`)
	require.NoError(t, err)

	cfg := DefaultConfig()
	cfg.ServerURL = srv.ClientURL()
	cfg.Bucket = "DATA"
	client, err := NewNATSClient(cfg, logging.Get())
	require.NoError(t, err)
	t.Cleanup(client.conn.Close)

	t.Run("tenantKeys returns only the tenant's slice", func(t *testing.T) {
		k1, err := client.tenantKeys(context.Background(), "t1")
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"t1.members", "t1.profile.name"}, k1)

		k2, err := client.tenantKeys(context.Background(), "t2")
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"t2.secret"}, k2)

		// an unknown tenant gets nothing (not the whole bucket)
		k3, err := client.tenantKeys(context.Background(), "t9")
		require.NoError(t, err)
		assert.Empty(t, k3)
	})

	t.Run("bulk load places tenant data at data.nats.kv.<tenant> and excludes others", func(t *testing.T) {
		dt, err := NewDataTransformer(logging.Get())
		require.NoError(t, err)
		store := NewMockStore()

		require.NoError(t, dt.LoadBucketDataBulk(context.Background(), "t1", client, store, false))

		members, err := store.Read(context.Background(), nil, storage.Path{"nats", "kv", "t1", "members"})
		require.NoError(t, err)
		assert.Equal(t, []interface{}{"alice", "bob"}, members)

		name, err := store.Read(context.Background(), nil, storage.Path{"nats", "kv", "t1", "profile", "name"})
		require.NoError(t, err)
		assert.Equal(t, "acme", name)

		// tenant 2's secret must never have been loaded by a t1 load
		_, err = store.Read(context.Background(), nil, storage.Path{"nats", "kv", "t2", "secret"})
		assert.True(t, storage.IsNotFound(err), "t2 data must not leak into a t1 load, got err=%v", err)
	})

	t.Run("root tenant strips the tenant token to the data root", func(t *testing.T) {
		dt, err := NewDataTransformer(logging.Get())
		require.NoError(t, err)
		store := NewMockStore()

		require.NoError(t, dt.LoadBucketDataBulk(context.Background(), "t1", client, store, true))

		// root mode: data.<rest> (no nats/kv/<tenant> prefix)
		members, err := store.Read(context.Background(), nil, storage.Path{"members"})
		require.NoError(t, err)
		assert.Equal(t, []interface{}{"alice", "bob"}, members)
	})
}
