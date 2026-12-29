package natsstore

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/open-policy-agent/opa/v1/ast"
	"github.com/open-policy-agent/opa/v1/rego"
	"github.com/open-policy-agent/opa/v1/storage"
	"github.com/open-policy-agent/opa/v1/storage/inmem"
	"github.com/open-policy-agent/opa/v1/topdown/builtins"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// startJetStream creates a private loopback server and storage directory for this test.
func startJetStream(t *testing.T) *server.Server {
	t.Helper()
	return runJetStream(t, -1, t.TempDir())
}

// runJetStream starts a loopback server on port, or on a free one for -1, with the data in dir.
func runJetStream(t *testing.T, port int, dir string) *server.Server {
	t.Helper()
	s, err := server.NewServer(&server.Options{
		Host:      "127.0.0.1",
		Port:      port,
		JetStream: true,
		StoreDir:  dir,
		NoLog:     true,
		NoSigs:    true,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		s.Shutdown()
		s.WaitForShutdown()
	})
	s.Start()
	require.True(t, s.ReadyForConnections(5*time.Second))
	return s
}

func TestConnectionDetailsRemainPrivate(t *testing.T) {
	srv := startJetStream(t)
	logger := &recordingLogger{}
	cfg := DefaultConfig()
	const userinfo = "fixture-user:fixture-password@"
	cfg.ServerURL = strings.Replace(srv.ClientURL(), "://", "://"+userinfo, 1)
	client, err := NewNATSClient(cfg, logger)
	require.NoError(t, err)
	client.conn.Close()

	// A malformed port makes the URL parser include its full input in the underlying error.
	cfg.ServerURL = "nats://" + userinfo + "127.0.0.1:invalid"
	_, err = NewNATSClient(cfg, logger)
	require.ErrorContains(t, err, "server_url")
	for _, private := range []string{"fixture-user", "fixture-password", srv.ClientURL()} {
		assert.NotContains(t, fmt.Sprintf("%+v", err), private)
		assert.NotContains(t, strings.Join(logger.all(), "\n"), private)
	}
}

func TestTLSConfiguration(t *testing.T) {
	srv := startJetStream(t)
	cfg := DefaultConfig()
	cfg.Bucket = "DATA"
	cfg.ServerURL = srv.ClientURL()
	cfg.TLSCACert = filepath.Join(t.TempDir(), "missing-ca.pem")
	_, err := NewNATSClient(cfg, &recordingLogger{})
	require.ErrorContains(t, err, "TLS settings")
	assert.NotContains(t, err.Error(), cfg.TLSCACert)

	cfg.TLSCert = "missing-cert.pem"
	require.ErrorContains(t, cfg.Validate(), "tls_cert and tls_key")
	cfg.TLSKey = "missing-key.pem"
	require.NoError(t, cfg.Validate())
	_, err = NewNATSClient(cfg, &recordingLogger{})
	require.ErrorContains(t, err, "TLS client certificate")
	cfg.TLSCert = ""
	require.ErrorContains(t, cfg.Validate(), "tls_cert and tls_key")
}

func TestPluginClosesProbeAndLiveConnections(t *testing.T) {
	srv := startJetStream(t)
	manager := newPluginManager(t, &recordingLogger{})
	factory := NewPluginFactory()
	config, err := json.Marshal(map[string]string{"server_url": srv.ClientURL(), "bucket": "TEST"})
	require.NoError(t, err)
	validated, err := factory.Validate(manager, config)
	require.NoError(t, err)
	noConnections := func() bool { return srv.NumClients() == 0 }
	require.Eventually(t, noConnections, 3*time.Second, 10*time.Millisecond)

	plugin := factory.New(manager, validated)
	require.NotNil(t, plugin)
	require.NoError(t, plugin.Start(t.Context()))
	require.Equal(t, 1, srv.NumClients())
	previous := factory.getBucketDataManager()
	plugin.Reconfigure(t.Context(), validated)
	require.NotSame(t, previous, factory.getBucketDataManager())
	require.True(t, previous.natsClient.conn.IsClosed())
	plugin.Stop(t.Context())
	require.Eventually(t, noConnections, 3*time.Second, 10*time.Millisecond)
}

func TestBuiltinTenantCacheAndWatch(t *testing.T) {
	srv := startJetStream(t)
	nc, err := nats.Connect(srv.ClientURL())
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := nc.JetStream()
	require.NoError(t, err)
	kv, err := js.CreateKeyValue(&nats.KeyValueConfig{Bucket: "TENANTS"})
	require.NoError(t, err)
	for key, value := range map[string]string{
		"root.region": "\"eu\"",
		"a.role":      "\"reader\"",
		"b.role":      "\"editor\"",
	} {
		_, err := kv.PutString(key, value)
		require.NoError(t, err)
	}

	manager := newPluginManager(t, &recordingLogger{})
	factory := NewPluginFactory()
	raw, err := json.Marshal(map[string]string{
		"server_url": srv.ClientURL(), "bucket": "TENANTS", "root_tenant": "root",
	})
	require.NoError(t, err)
	cfg, err := factory.Validate(manager, raw)
	require.NoError(t, err)
	plugin := factory.New(manager, cfg)
	require.NotNil(t, plugin)
	t.Cleanup(func() { plugin.Stop(t.Context()) })
	require.NoError(t, plugin.Start(t.Context()))

	ctx := rego.BuiltinContext{Context: t.Context(), Cache: builtins.Cache{}}
	readRole := func(tenant string) *ast.Term {
		t.Helper()
		value, err := factory.getDataBuiltin(ctx, ast.StringTerm(tenant), ast.StringTerm("role"))
		require.NoError(t, err)
		return value
	}
	tenant := ast.StringTerm("a")
	watched, err := factory.watchBucketBuiltin(ctx, tenant)
	require.NoError(t, err)
	assert.Equal(t, ast.BooleanTerm(false), watched)
	assert.Equal(t, ast.StringTerm("reader"), readRole("a"))
	assert.Equal(t, ast.StringTerm("editor"), readRole("b"))
	assert.Equal(t, ast.NullTerm(), readRole("absent"))
	_, err = factory.watchBucketBuiltin(ctx, ast.StringTerm("a.*"))
	require.ErrorContains(t, err, "invalid tenant id")

	require.Eventually(t, func() bool {
		return factory.getBucketDataManager().watcherManager.HasWatcher("a")
	}, 3*time.Second, 10*time.Millisecond)
	watched, err = factory.watchBucketBuiltin(ctx, tenant)
	require.NoError(t, err)
	assert.Equal(t, ast.BooleanTerm(true), watched)

	_, err = kv.PutString("a.role", "\"owner\"")
	require.NoError(t, err)
	// A query sees its first read throughout evaluation. The live OPA store advances.
	assert.Equal(t, ast.StringTerm("reader"), readRole("a"))
	require.Eventually(t, func() bool {
		txn, err := manager.Store.NewTransaction(t.Context())
		if err != nil {
			return false
		}
		defer manager.Store.Abort(t.Context(), txn)
		value, err := manager.Store.Read(t.Context(), txn, storage.Path{"nats", "kv", "a", "role"})
		return err == nil && value == "owner"
	}, 3*time.Second, 10*time.Millisecond)
}

func TestMissingPluginFactory(t *testing.T) {
	var factory *PluginFactory
	require.Nil(t, factory.getBucketDataManager())
	watched, err := factory.watchBucketBuiltin(rego.BuiltinContext{}, ast.StringTerm("tenant"))
	require.NoError(t, err)
	assert.Equal(t, ast.BooleanTerm(false), watched)
}

func TestBucketWatcherRestart(t *testing.T) {
	srv := startJetStream(t)
	logger := &recordingLogger{}
	cfg := DefaultConfig()
	cfg.Bucket = "DATA"
	cfg.ServerURL = srv.ClientURL()
	client, err := NewNATSClient(cfg, logger)
	require.NoError(t, err)
	t.Cleanup(client.conn.Close)
	kv, err := client.js.CreateKeyValue(&nats.KeyValueConfig{Bucket: cfg.Bucket})
	require.NoError(t, err)
	_, err = kv.PutString("tenant.role", "reader")
	require.NoError(t, err)
	dt, err := NewDataTransformer(logger)
	require.NoError(t, err)
	w, err := NewBucketWatcher("tenant", client, logger, dt, inmem.New(), false)
	require.NoError(t, err)
	for range 2 {
		require.NoError(t, w.Start())
		require.NoError(t, w.Stop())
		require.NoError(t, w.Stop())
	}
}
