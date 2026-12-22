package natsstore

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/open-policy-agent/opa/v1/logging"
	"github.com/open-policy-agent/opa/v1/plugins"
	"github.com/open-policy-agent/opa/v1/rego"
	"github.com/open-policy-agent/opa/v1/storage"
	"github.com/open-policy-agent/opa/v1/storage/inmem"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// settleTime covers the 10 to 20 seconds nats.go needs to notice that a watch lost its consumer.
const settleTime = 45 * time.Second

// mounts maps each tenant that startPlugin watches to the place of its keys in OPA's data.
var mounts = map[string]string{"root": "", "a": "/nats/kv/a"}

// newPluginManager returns a manager that accepts status updates, unlike a zero value.
func newPluginManager(t *testing.T, logger logging.Logger) *plugins.Manager {
	t.Helper()
	manager, err := plugins.New([]byte(`{}`), "test", inmem.New(), plugins.Logger(logger))
	require.NoError(t, err)
	return manager
}

// runningPlugin is a plugin started the way OPA starts it, watching the root tenant and tenant a.
type runningPlugin struct {
	manager  *plugins.Manager
	plugin   *Plugin
	logger   *recordingLogger
	watchers []*BucketWatcher
}

func startPlugin(t *testing.T, srv *server.Server, settings map[string]any) *runningPlugin {
	t.Helper()
	config := map[string]any{
		"server_url": srv.ClientURL(), "bucket": "DATA", "root_tenant": "root", "reconnect_wait": "100ms",
	}
	maps.Copy(config, settings)
	raw, err := json.Marshal(config)
	require.NoError(t, err)

	logger := &recordingLogger{}
	manager := newPluginManager(t, logger)
	factory := NewPluginFactory()
	validated, err := factory.Validate(manager, raw)
	require.NoError(t, err)
	plugin, ok := factory.New(manager, validated).(*Plugin)
	require.True(t, ok)
	manager.Register(PluginName, plugin)
	t.Cleanup(func() { plugin.Stop(t.Context()) })
	require.NoError(t, plugin.Start(t.Context()))

	watchers := plugin.bucketDataManager.watcherManager
	tenant, err := watchers.GetOrCreateWatcher("a", manager.Store)
	require.NoError(t, err)
	return &runningPlugin{
		manager: manager, plugin: plugin, logger: logger,
		watchers: []*BucketWatcher{watchers.rootWatcher, tenant},
	}
}

// value returns what OPA holds at path, or nil if there is nothing.
func (p *runningPlugin) value(t *testing.T, path string) any {
	t.Helper()
	value, err := storage.ReadOne(t.Context(), p.manager.Store, storage.MustParsePath(path))
	if err != nil {
		require.True(t, storage.IsNotFound(err), "unexpected store error: %v", err)
		return nil
	}
	return value
}

func (p *runningPlugin) waitForValue(t *testing.T, path string, want any) {
	t.Helper()
	deadline := time.Now().Add(settleTime)
	for p.value(t, path) != want {
		require.True(t, time.Now().Before(deadline), "%s is still %v, want %v", path, p.value(t, path), want)
		time.Sleep(20 * time.Millisecond)
	}
}

func (p *runningPlugin) waitForState(t *testing.T, want plugins.State) {
	t.Helper()
	require.Eventually(t, func() bool {
		return p.manager.PluginStatus()[PluginName].State == want
	}, 10*time.Second, 10*time.Millisecond, "plugin status never became %s", want)
}

// waitForWatchesToEnd returns once nats.go has given up on the watches of both tenants.
func (p *runningPlugin) waitForWatchesToEnd(t *testing.T) {
	t.Helper()
	for _, w := range p.watchers {
		require.Eventually(t, func() bool {
			select {
			case <-w.watcherLoopExited:
				return true
			default:
				return p.logged("Watch for bucket "+w.bucketName+" ended") > 0
			}
		}, settleTime, 20*time.Millisecond, "the watch for %s did not end", w.bucketName)
	}
}

// logged counts the log lines that contain text.
func (p *runningPlugin) logged(text string) int {
	count := 0
	for _, line := range p.logger.all() {
		if strings.Contains(line, text) {
			count++
		}
	}
	return count
}

// openBucket returns the DATA bucket on srv, and creates it if it doesn't exist.
func openBucket(t *testing.T, srv *server.Server) (nats.JetStreamContext, nats.KeyValue) {
	t.Helper()
	nc, err := nats.Connect(srv.ClientURL())
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := nc.JetStream()
	require.NoError(t, err)
	kv, err := js.CreateKeyValue(&nats.KeyValueConfig{Bucket: "DATA"})
	require.NoError(t, err)
	return js, kv
}

func putString(t *testing.T, kv nats.KeyValue, key, value string) {
	t.Helper()
	_, err := kv.PutString(key, strconv.Quote(value))
	require.NoError(t, err)
}

// stopServer shuts srv down and returns the port it used.
func stopServer(t *testing.T, srv *server.Server) int {
	t.Helper()
	_, text, err := net.SplitHostPort(srv.Addr().String())
	require.NoError(t, err)
	port, err := strconv.Atoi(text)
	require.NoError(t, err)
	srv.Shutdown()
	srv.WaitForShutdown()
	return port
}

func TestUpdatesResumeAfterLongOutage(t *testing.T) {
	dir := t.TempDir()
	srv := runJetStream(t, -1, dir)
	_, kv := openBucket(t, srv)
	for tenant := range mounts {
		for _, key := range []string{".kept", ".changed", ".deleted"} {
			putString(t, kv, tenant+key, "old")
		}
	}
	// One attempt is over long before the server is back.
	p := startPlugin(t, srv, map[string]any{"max_reconnect_attempts": 1})
	port := stopServer(t, srv)

	// Change the same data on another port, where the plugin can't see it.
	elsewhere := runJetStream(t, -1, dir)
	_, kv = openBucket(t, elsewhere)
	for tenant := range mounts {
		putString(t, kv, tenant+".changed", "new")
		require.NoError(t, kv.Delete(tenant+".deleted"))
	}
	stopServer(t, elsewhere)
	time.Sleep(time.Second)
	for _, mount := range mounts {
		assert.Equal(t, "old", p.value(t, mount+"/changed"), "OPA keeps its data during the outage")
		assert.Equal(t, "old", p.value(t, mount+"/deleted"), "OPA keeps its data during the outage")
	}

	runJetStream(t, port, dir)
	for _, mount := range mounts {
		p.waitForValue(t, mount+"/changed", "new")
		p.waitForValue(t, mount+"/deleted", nil)
		assert.Equal(t, "old", p.value(t, mount+"/kept"))
	}
	for tenant := range mounts {
		assert.LessOrEqual(t, p.logged("key="+tenant+".kept "), 1, "only the changes are sent again")
	}
}

func TestRecreatedBucketKeepsMissingKeys(t *testing.T) {
	srv := startJetStream(t)
	_, kv := openBucket(t, srv)
	// Write often enough that the new bucket starts far below the sequence the watches reached.
	for range 10 {
		for tenant := range mounts {
			putString(t, kv, tenant+".kept", "old")
			putString(t, kv, tenant+".missing", "old")
		}
	}
	p := startPlugin(t, srv, map[string]any{"max_reconnect_attempts": 1000})
	port := stopServer(t, srv)

	dir := t.TempDir()
	elsewhere := runJetStream(t, -1, dir)
	_, kv = openBucket(t, elsewhere)
	for tenant := range mounts {
		putString(t, kv, tenant+".kept", "recreated")
	}
	stopServer(t, elsewhere)

	_, kv = openBucket(t, runJetStream(t, port, dir))
	for _, mount := range mounts {
		p.waitForValue(t, mount+"/kept", "recreated")
		assert.Equal(t, "old", p.value(t, mount+"/missing"), "nothing deleted this key")
	}
	for tenant := range mounts {
		putString(t, kv, tenant+".kept", "new")
		putString(t, kv, tenant+".missing", "new")
	}
	for _, mount := range mounts {
		p.waitForValue(t, mount+"/kept", "new")
		p.waitForValue(t, mount+"/missing", "new")
	}
}

func TestWatchReopensAfterItEnds(t *testing.T) {
	srv := startJetStream(t)
	js, kv := openBucket(t, srv)
	for tenant := range mounts {
		putString(t, kv, tenant+".role", "old")
	}
	p := startPlugin(t, srv, nil)
	require.NoError(t, js.DeleteKeyValue("DATA"))
	p.waitForWatchesToEnd(t)
	for _, mount := range mounts {
		assert.Equal(t, "old", p.value(t, mount+"/role"), "OPA keeps its data while the bucket is gone")
	}

	_, kv = openBucket(t, srv)
	for tenant := range mounts {
		putString(t, kv, tenant+".role", "new")
	}
	for _, mount := range mounts {
		p.waitForValue(t, mount+"/role", "new")
	}
	p.waitForState(t, plugins.StateOK)
}

// watchGoroutines counts the calls that a watcher, or nats.go for its watch, has on any stack.
func watchGoroutines() int {
	stacks := make([]byte, 4<<20)
	text := string(stacks[:runtime.Stack(stacks, true)])
	return strings.Count(text, "natsstore.(*BucketWatcher)") + strings.Count(text, "(*js).subscribe")
}

func TestStopWhileWatchIsRetrying(t *testing.T) {
	before := watchGoroutines()
	srv := startJetStream(t)
	js, kv := openBucket(t, srv)
	putString(t, kv, "a.role", "old")
	p := startPlugin(t, srv, nil)
	require.NoError(t, js.DeleteKeyValue("DATA"))
	p.waitForWatchesToEnd(t)
	reopening := p.plugin.bucketDataManager.natsClient.reopening
	require.Eventually(t, func() bool { return len(reopening) == 1 }, time.Second, time.Millisecond)
	assert.Never(t, func() bool { return len(reopening) == 0 }, time.Second, 5*time.Millisecond,
		"a watcher that failed keeps its turn while it pauses")

	start := time.Now()
	p.plugin.Stop(t.Context())
	assert.Less(t, time.Since(start), time.Second)
	require.Eventually(t, func() bool { return watchGoroutines() <= before },
		5*time.Second, 50*time.Millisecond, "a stopped watcher left a goroutine behind")
}

func TestPluginStatusFollowsConnection(t *testing.T) {
	dir := t.TempDir()
	srv := runJetStream(t, -1, dir)
	openBucket(t, srv)
	p := startPlugin(t, srv, nil)
	p.waitForState(t, plugins.StateOK)

	port := stopServer(t, srv)
	p.waitForState(t, plugins.StateErr)
	runJetStream(t, port, dir)
	p.waitForState(t, plugins.StateOK)
	assert.Len(t, p.logger.atLevel(logging.Error), 1, "one error for the outage")
	assert.Equal(t, 1, p.logged("every watch is open"), "one line for the recovery")
}

func TestSettingsWithoutEffectAreNamed(t *testing.T) {
	url := startJetStream(t).ClientURL()
	values := map[string]any{"ttl": "10m", "refresh_interval": "30s", "max_reconnect_attempts": 10}
	for _, set := range [][]string{
		{"ttl", "refresh_interval", "max_reconnect_attempts"},
		{"max_reconnect_attempts"},
		{},
	} {
		t.Run(strings.Join(append(set, "set"), " "), func(t *testing.T) {
			config := map[string]any{"server_url": url, "bucket": "DATA"}
			for _, name := range set {
				config[name] = values[name]
			}
			raw, err := json.Marshal(config)
			require.NoError(t, err)
			logger := &recordingLogger{}
			_, err = NewPluginFactory().Validate(newPluginManager(t, logger), raw)
			require.NoError(t, err)

			var warnings []string
			for _, line := range logger.atLevel(logging.Warn) {
				if strings.Contains(line, "no effect") {
					warnings = append(warnings, line)
				}
			}
			if len(set) == 0 {
				assert.Empty(t, warnings)
				return
			}
			require.Len(t, warnings, 1)
			for name := range values {
				assert.Equal(t, config[name] != nil, strings.Contains(warnings[0], name), name)
			}
		})
	}
}

func TestStopDuringOutage(t *testing.T) {
	before := watchGoroutines()
	srv := startJetStream(t)
	openBucket(t, srv)
	p := startPlugin(t, srv, nil)
	stopServer(t, srv)
	p.waitForState(t, plugins.StateErr)

	start := time.Now()
	p.plugin.Stop(t.Context())
	assert.Less(t, time.Since(start), 3*time.Second, "Stop waited for a server that is gone")
	require.Eventually(t, func() bool { return watchGoroutines() <= before },
		5*time.Second, 50*time.Millisecond, "a stopped watcher left a goroutine behind")
}

func TestQueuedReadsFailFastInLongOutage(t *testing.T) {
	srv := startJetStream(t)
	openBucket(t, srv)
	cfg := DefaultConfig()
	cfg.ServerURL, cfg.Bucket = srv.ClientURL(), "DATA"
	client, err := NewNATSClient(cfg, &recordingLogger{})
	require.NoError(t, err)
	t.Cleanup(client.conn.Close)

	// The outage gets long while a read waits for another one to open the bucket.
	client.mu.Lock()
	failed := make(chan error, 1)
	go func() {
		_, err := client.getBucket()
		failed <- err
	}()
	time.Sleep(100 * time.Millisecond)
	longAgo := time.Now().Add(-time.Hour)
	client.downSince.Store(&longAgo)
	client.mu.Unlock()
	require.ErrorIs(t, <-failed, nats.ErrDisconnected)
}

func TestLongOutageOnlyFailsReadsFromServer(t *testing.T) {
	srv := startJetStream(t)
	_, kv := openBucket(t, srv)
	putString(t, kv, "a.role", "reader")
	putString(t, kv, "b.role", "editor")
	p := startPlugin(t, srv, nil)
	client := p.plugin.bucketDataManager.natsClient
	bucket, err := client.getBucket()
	require.NoError(t, err)
	now, longAgo := time.Now(), time.Now().Add(-time.Hour)
	client.downSince.Store(&now)
	_, err = bucket.Get("a.role")
	require.NoError(t, err, "a short outage may end before the request times out")
	client.downSince.Store(nil)

	stopServer(t, srv)
	p.waitForState(t, plugins.StateErr)
	client.downSince.Store(&longAgo)
	query := func(tenant string) (rego.ResultSet, error) {
		start := time.Now()
		defer func() { assert.Less(t, time.Since(start), time.Second, "the query waited for NATS") }()
		return rego.New(
			rego.Query(`nats.kv.watch_bucket("`+tenant+`"); role := data.nats.kv.`+tenant+`.role`),
			rego.Store(p.manager.Store), rego.StrictBuiltinErrors(true),
		).Eval(t.Context())
	}
	result, err := query("a")
	require.NoError(t, err)
	require.Len(t, result, 1, "a watched tenant answers from OPA's store")
	assert.Equal(t, "reader", result[0].Bindings["role"])
	_, err = query("b")
	require.ErrorContains(t, err, nats.ErrDisconnected.Error())
	_, err = bucket.Get("a.role")
	require.ErrorIs(t, err, nats.ErrDisconnected)
}

func TestRecreatedBucketReopensOneWatchAtATime(t *testing.T) {
	srv := startJetStream(t)
	js, kv := openBucket(t, srv)
	p := startPlugin(t, srv, nil)
	client := p.plugin.bucketDataManager.natsClient
	waitForConsumers := func() {
		t.Helper()
		require.Eventually(t, func() bool {
			info, err := js.StreamInfo("KV_DATA")
			return err == nil && info.State.Consumers == len(mounts)
		}, 10*time.Second, 20*time.Millisecond, "want one consumer per watched tenant")
	}
	waitForConsumers()

	// Take the turn that every watcher needs, then make the bucket look like a new one.
	client.reopening <- struct{}{}
	require.Eventually(t, func() bool {
		client.stateMu.Lock()
		defer client.stateMu.Unlock()
		if client.bucketCreated.IsZero() {
			return false
		}
		client.bucketCreated = client.bucketCreated.Add(-time.Hour)
		return true
	}, 10*time.Second, 10*time.Millisecond)
	client.checkBucket()
	p.waitForWatchesToEnd(t)
	p.waitForState(t, plugins.StateErr)
	waitForConsumers() // The old watches stay open until they are replaced.

	<-client.reopening
	p.waitForState(t, plugins.StateOK)
	waitForConsumers()
	for tenant := range mounts {
		putString(t, kv, tenant+".role", "new")
	}
	for _, mount := range mounts {
		p.waitForValue(t, mount+"/role", "new")
	}
}

func TestMissingBucketIsLoggedOnce(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ServerURL, cfg.Bucket = startJetStream(t).ClientURL(), "MISSING"
	logger := &recordingLogger{}
	manager, err := NewBucketDataManager(cfg, logger)
	require.NoError(t, err)
	require.NoError(t, manager.Start(t.Context()))
	time.Sleep(retryWait + time.Second)
	require.NoError(t, manager.Stop(t.Context()))
	assert.Len(t, logger.atLevel(logging.Warn), 1)
}

func TestClientErrorsHideDetails(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ServerURL = startJetStream(t).ClientURL()
	logger := &recordingLogger{}
	client, err := NewNATSClient(cfg, logger)
	require.NoError(t, err)
	t.Cleanup(client.conn.Close)

	const private = "text that came from the server"
	report := client.conn.Opts.AsyncErrorCB
	report(client.conn, nil, fmt.Errorf("%w: %s", nats.ErrPermissionViolation, private))
	report(client.conn, nil, errors.New(private))
	assert.Equal(t, []string{"NATS client error: " + nats.ErrPermissionViolation.Error()}, logger.atLevel(logging.Warn))
	assert.NotContains(t, strings.Join(logger.all(), "\n"), private)
}

func TestReconfigureKeepsRootTenantAndStatus(t *testing.T) {
	srv := startJetStream(t)
	_, kv := openBucket(t, srv)
	p := startPlugin(t, srv, nil)
	config := *p.plugin.config
	p.plugin.Reconfigure(t.Context(), &config)
	p.waitForState(t, plugins.StateOK)
	putString(t, kv, "root.role", "new")
	p.waitForValue(t, "/role", "new")

	broken := config
	broken.ServerURL = "nats://127.0.0.1:invalid"
	p.plugin.Reconfigure(t.Context(), &broken)
	p.waitForState(t, plugins.StateErr)
}
