package natsstore

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/open-policy-agent/opa/v1/ast"
	"github.com/open-policy-agent/opa/v1/plugins"
	"github.com/open-policy-agent/opa/v1/rego"
	"github.com/open-policy-agent/opa/v1/storage"
	"github.com/open-policy-agent/opa/v1/storage/inmem"
	"github.com/open-policy-agent/opa/v1/topdown/builtins"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// startWithUnreadableKey runs the plugin against a private server that lists every
// key to it and never answers its read of one of them, so that read times out.
func startWithUnreadableKey(t *testing.T, values map[string]string, unreadable string) *PluginFactory {
	t.Helper()
	srv, err := server.NewServer(&server.Options{
		Host:      "127.0.0.1",
		Port:      -1,
		JetStream: true,
		StoreDir:  t.TempDir(),
		NoLog:     true,
		NoSigs:    true,
		Users: []*server.User{
			{Username: "fixture-writer", Password: "fixture-password"},
			{Username: "fixture-reader", Password: "fixture-password", Permissions: &server.Permissions{
				Publish: &server.SubjectPermission{
					Deny: []string{"$JS.API.DIRECT.GET.KV_DATA.$KV.DATA." + unreadable},
				},
			}},
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})
	srv.Start()
	require.True(t, srv.ReadyForConnections(5*time.Second))

	urlFor := func(user string) string {
		return strings.Replace(srv.ClientURL(), "://", "://"+user+":fixture-password@", 1)
	}
	nc, err := nats.Connect(urlFor("fixture-writer"))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := nc.JetStream()
	require.NoError(t, err)
	kv, err := js.CreateKeyValue(&nats.KeyValueConfig{Bucket: "DATA"})
	require.NoError(t, err)
	for key, value := range values {
		_, err := kv.PutString(key, value)
		require.NoError(t, err)
	}

	manager := &plugins.Manager{Store: inmem.New()}
	factory := NewPluginFactory()
	raw, err := json.Marshal(map[string]string{"server_url": urlFor("fixture-reader"), "bucket": "DATA"})
	require.NoError(t, err)
	cfg, err := factory.Validate(manager, raw)
	require.NoError(t, err)
	plugin := factory.New(manager, cfg)
	require.NotNil(t, plugin)
	t.Cleanup(func() { plugin.Stop(t.Context()) })
	require.NoError(t, plugin.Start(t.Context()))
	return factory
}

func TestGetDataReportsAFailedRead(t *testing.T) {
	factory := startWithUnreadableKey(t, map[string]string{
		"t1.data.schema.types":     `{"doc":{"actions":["read"]}}`,
		"t1.data.settings.broken":  `{"on":true}`,
		"t1.data.settings.broken2": `{"on":true}`,
		"t1.data.settings.good":    `{"on":true}`,
	}, "t1.data.settings.broken")

	// One query: every read below shares the snapshot that the first one takes.
	ctx := rego.BuiltinContext{Context: t.Context(), Cache: builtins.Cache{}}
	get := func(path string) (*ast.Term, error) {
		return factory.getDataBuiltin(ctx, ast.StringTerm("t1"), ast.StringTerm(path))
	}

	for path, expected := range map[string]string{
		"data.schema.types":        `{"doc": {"actions": ["read"]}}`,
		"data.schema":              `{"types": {"doc": {"actions": ["read"]}}}`,
		"data.settings.good":       `{"on": true}`,
		"data.settings.broken2.on": `true`,
		"data.settings.absent":     `null`,
	} {
		value, err := get(path)
		require.NoError(t, err, path)
		assert.Equal(t, 0, value.Value.Compare(ast.MustParseTerm(expected).Value), "%s = %s", path, value)
	}

	for _, path := range []string{
		"data.settings.broken",    // the key itself
		"data.settings.broken.on", // below it
		"data.settings",           // above it: the object would lack an entry
		"data",
		"data.settings.*", // a pattern that can match it
	} {
		value, err := get(path)
		require.ErrorContains(t, err, "data.settings.broken", path)
		assert.Nil(t, value, path)
	}
}

func TestPolicyAfterAFailedRead(t *testing.T) {
	factory := startWithUnreadableKey(t, map[string]string{
		"t1.data.grants":          `{"editor":["read"]}`,
		"t1.data.settings.broken": `{"on":true}`,
	}, "t1.data.settings.broken")
	query, err := rego.New(
		rego.Query("result = {k: v | some k, v in data.example}"),
		rego.Store(factory.Store()),
		rego.Module("example.rego", `package example

import rego.v1

watched := nats.kv.watch_bucket("t1")

grants := data.nats.kv.t1.data.grants if {
	watched
} else := nats.kv.get_data("t1", "data.grants")

settings := data.nats.kv.t1.data.settings if {
	watched
} else := nats.kv.get_data("t1", "data.settings")

allowed if "read" in grants.editor
`),
	).PrepareForEval(t.Context())
	require.NoError(t, err)
	evaluate := func() map[string]any {
		results, err := query.Eval(t.Context())
		require.NoError(t, err)
		require.Len(t, results, 1)
		result, ok := results[0].Bindings["result"].(map[string]any)
		require.True(t, ok)
		return result
	}

	first := evaluate()
	assert.Equal(t, false, first["watched"])
	assert.Equal(t, true, first["allowed"], "a read that failed elsewhere must not change this decision")
	assert.NotContains(t, first, "settings", "an incomplete object must stay undefined")

	// The watcher delivers the key without the read that failed.
	require.Eventually(t, func() bool {
		if !factory.getBucketDataManager().watcherManager.HasWatcher("t1") {
			return false
		}
		_, err := storage.ReadOne(t.Context(), factory.Store(), storage.Path{"nats", "kv", "t1", "data", "settings", "broken"})
		return err == nil
	}, time.Minute, 50*time.Millisecond)
	next := evaluate()
	assert.Equal(t, true, next["watched"])
	assert.Equal(t, true, next["allowed"])
	assert.Equal(t, map[string]any{"broken": map[string]any{"on": true}}, next["settings"])
}
