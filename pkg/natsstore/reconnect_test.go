package natsstore

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/open-policy-agent/opa/v1/ast"
	"github.com/open-policy-agent/opa/v1/logging"
	"github.com/open-policy-agent/opa/v1/plugins"
	"github.com/open-policy-agent/opa/v1/rego"
	"github.com/open-policy-agent/opa/v1/storage"
	"github.com/open-policy-agent/opa/v1/storage/inmem"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testServerAddr starts a JetStream server for the test. Without a nats-server
// binary it uses the one CI provides on :4222, and outside CI it skips.
func testServerAddr(t *testing.T) string {
	t.Helper()
	bin, err := exec.LookPath("nats-server")
	if err != nil {
		if os.Getenv("CI") == "" {
			t.Skip("nats-server not found on PATH")
		}
		return "127.0.0.1:4222"
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	_, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)

	cmd := exec.Command(bin, "-a", "127.0.0.1", "-p", port, "-js", "-sd", t.TempDir())
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	require.Eventually(t, func() bool {
		nc, err := nats.Connect("nats://" + addr)
		if err != nil {
			return false
		}
		nc.Close()
		return true
	}, 10*time.Second, 50*time.Millisecond)
	return addr
}

// proxy sits between the plugin and the server so a test can cut the
// connection, while still writing to the server directly.
type proxy struct {
	listener net.Listener
	target   string

	mu          sync.Mutex
	down        bool
	rejectAuths int
	stallLeft   int // bytes still forwarded to clients; negative is no limit
	clients     map[net.Conn]bool
}

func newProxy(t *testing.T, target string) *proxy {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &proxy{listener: l, target: target, stallLeft: -1, clients: map[net.Conn]bool{}}
	t.Cleanup(func() {
		_ = l.Close()
		p.setDown(true)
	})
	go func() {
		for {
			client, err := l.Accept()
			if err != nil {
				return
			}
			go p.serve(client)
		}
	}()
	return p
}

func (p *proxy) url() string { return "nats://" + p.listener.Addr().String() }

func (p *proxy) serve(client net.Conn) {
	p.mu.Lock()
	down, reject := p.down, p.rejectAuths > 0
	if reject && !down {
		p.rejectAuths--
	}
	p.mu.Unlock()
	if down {
		_ = client.Close()
		return
	}
	if reject {
		_, _ = io.WriteString(client, "INFO {\"max_payload\":1048576}\r\n-ERR 'Authorization Violation'\r\n")
		time.Sleep(50 * time.Millisecond)
		_ = client.Close()
		return
	}
	server, err := net.Dial("tcp", p.target)
	if err != nil {
		_ = client.Close()
		return
	}
	p.mu.Lock()
	p.clients[client] = true
	p.mu.Unlock()
	go func() {
		_, _ = io.Copy(server, client)
		_ = server.Close()
		p.mu.Lock()
		delete(p.clients, client)
		p.mu.Unlock()
	}()
	p.forward(client, server)
	_ = client.Close()
}

// forward copies server traffic to the client, silently dropping it once a
// stall limit is used up.
func (p *proxy) forward(client io.Writer, server io.Reader) {
	buf := make([]byte, 32*1024)
	for {
		n, err := server.Read(buf)
		p.mu.Lock()
		pass := n
		if p.stallLeft >= 0 {
			pass = min(n, p.stallLeft)
			p.stallLeft -= pass
		}
		p.mu.Unlock()
		if pass > 0 {
			if _, err := client.Write(buf[:pass]); err != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (p *proxy) stallAfter(bytes int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stallLeft = bytes
}

func (p *proxy) setDown(down bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = down
	if down {
		for c := range p.clients {
			_ = c.Close()
		}
	}
}

// sendError writes a server error line to every connected client.
func (p *proxy) sendError(message string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.clients {
		_, _ = io.WriteString(c, "-ERR '"+message+"'\r\n")
	}
}

func (p *proxy) active() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.clients)
}

type env struct {
	proxy   *proxy
	bucket  string
	js      nats.JetStreamContext
	kv      nats.KeyValue
	manager *plugins.Manager
	plugin  *Plugin
	logger  *recordingLogger
}

func newEnv(t *testing.T) *env {
	t.Helper()
	addr := testServerAddr(t)
	admin, err := nats.Connect("nats://" + addr)
	require.NoError(t, err)
	t.Cleanup(admin.Close)
	js, err := admin.JetStream()
	require.NoError(t, err)

	e := &env{
		proxy:  newProxy(t, addr),
		bucket: fmt.Sprintf("test_%d", time.Now().UnixNano()),
		js:     js,
		logger: &recordingLogger{},
	}
	e.kv, err = js.CreateKeyValue(&nats.KeyValueConfig{Bucket: e.bucket})
	require.NoError(t, err)
	t.Cleanup(func() { _ = js.DeleteKeyValue(e.bucket) })
	return e
}

func (e *env) put(t *testing.T, key, value string) {
	t.Helper()
	_, err := e.kv.PutString(key, value)
	require.NoError(t, err)
}

func (e *env) config(t *testing.T, extra map[string]any) []byte {
	t.Helper()
	config := map[string]any{
		"server_url":     e.proxy.url(),
		"bucket":         e.bucket,
		"reconnect_wait": "20ms",
	}
	for k, v := range extra {
		config[k] = v
	}
	raw, err := json.Marshal(config)
	require.NoError(t, err)
	return raw
}

// start runs the plugin the way OPA does.
func (e *env) start(t *testing.T, extra map[string]any) {
	t.Helper()
	manager, err := plugins.New([]byte{}, "test", inmem.New(), plugins.Logger(e.logger))
	require.NoError(t, err)
	e.manager = manager

	factory := NewPluginFactory()
	config, err := factory.Validate(manager, e.config(t, extra))
	require.NoError(t, err)
	plugin, ok := factory.New(manager, config).(*Plugin)
	require.True(t, ok)
	manager.Register(PluginName, plugin)
	require.NoError(t, plugin.Start(context.Background()))
	e.plugin = plugin
	t.Cleanup(func() { plugin.Stop(context.Background()) })
	e.waitState(t, plugins.StateOK)
}

func (e *env) watch(t *testing.T, tenant string) *BucketWatcher {
	t.Helper()
	w, err := e.plugin.bucketDataManager.watcherManager.GetOrCreateWatcher(tenant, e.manager.Store)
	require.NoError(t, err)
	return w
}

func (e *env) state() plugins.State {
	return e.manager.PluginStatus()[PluginName].State
}

func (e *env) waitState(t *testing.T, state plugins.State) {
	t.Helper()
	require.Eventually(t, func() bool { return e.state() == state },
		15*time.Second, 10*time.Millisecond, "plugin status never became %s", state)
}

func (e *env) read(path string) (any, bool) {
	value, err := storage.ReadOne(context.Background(), e.manager.Store, storage.MustParsePath(path))
	return value, err == nil
}

func (e *env) waitValue(t *testing.T, path, want string) {
	t.Helper()
	require.Eventually(t, func() bool {
		value, ok := e.read(path)
		return ok && value == want
	}, 15*time.Second, 10*time.Millisecond, "%s never became %q", path, want)
}

func TestReconnect_ReloadsChangesMadeDuringOutage(t *testing.T) {
	e := newEnv(t)
	for _, tenant := range []string{"root", "t1"} {
		for _, key := range []string{"changed", "deleted", "purged", "compacted"} {
			e.put(t, tenant+"."+key, `"old"`)
		}
	}
	// max_reconnect_attempts is what existing configs set; it must not apply.
	e.start(t, map[string]any{"root_tenant": "root", "max_reconnect_attempts": 1})
	e.watch(t, "t1")
	conn := e.plugin.bucketDataManager.natsClient.connection()
	// Data that didn't come from NATS shares the root and must survive.
	require.NoError(t, storage.WriteOne(context.Background(), e.manager.Store,
		storage.AddOp, storage.MustParsePath("/other"), "bundle"))

	e.proxy.setDown(true)
	e.waitState(t, plugins.StateErr)
	for _, tenant := range []string{"root", "t1"} {
		// Compacting leaves no trace of this delete, so the key is kept.
		require.NoError(t, e.kv.Delete(tenant+".compacted"))
	}
	require.NoError(t, e.kv.PurgeDeletes(nats.DeleteMarkersOlderThan(-1)))
	for _, tenant := range []string{"root", "t1"} {
		e.put(t, tenant+".changed", `"new"`)
		e.put(t, tenant+".added", `"new"`)
		require.NoError(t, e.kv.Delete(tenant+".deleted"))
		require.NoError(t, e.kv.Purge(tenant+".purged"))
	}
	time.Sleep(500 * time.Millisecond) // many reconnect attempts
	assert.Equal(t, plugins.StateErr, e.state())
	value, _ := e.read("/nats/kv/t1/changed")
	assert.Equal(t, "old", value, "cached data is still served during the outage")

	e.proxy.setDown(false)
	e.waitState(t, plugins.StateOK)

	for _, prefix := range []string{"", "/nats/kv/t1"} {
		// The status says the data is current, so no polling here.
		for _, key := range []string{"changed", "added"} {
			value, _ := e.read(prefix + "/" + key)
			assert.Equal(t, "new", value, "%s/%s", prefix, key)
		}
		kept, _ := e.read(prefix + "/compacted")
		assert.Equal(t, "old", kept, "%s/compacted", prefix)
		for _, key := range []string{"deleted", "purged"} {
			_, ok := e.read(prefix + "/" + key)
			assert.False(t, ok, "%s/%s should be gone", prefix, key)
		}
	}
	other, _ := e.read("/other")
	assert.Equal(t, "bundle", other)
	assert.Same(t, conn, e.plugin.bucketDataManager.natsClient.connection(),
		"the client must have reconnected, not been replaced")

	// The new watches deliver later changes.
	e.put(t, "root.added", `"later"`)
	e.put(t, "t1.added", `"later"`)
	e.waitValue(t, "/added", "later")
	e.waitValue(t, "/nats/kv/t1/added", "later")
}

func TestReconnect_FailedReloadKeepsDataAndStatus(t *testing.T) {
	e := newEnv(t)
	e.put(t, "t1.a", `"old"`)
	e.start(t, nil)
	e.watch(t, "t1")

	e.proxy.setDown(true)
	e.waitState(t, plugins.StateErr)
	require.NoError(t, e.js.DeleteKeyValue(e.bucket))
	var mu sync.Mutex
	var reported []plugins.State
	e.manager.RegisterPluginStatusListener("test", func(all map[string]*plugins.Status) {
		mu.Lock()
		defer mu.Unlock()
		reported = append(reported, all[PluginName].State)
	})
	e.proxy.setDown(false)

	require.Eventually(t, func() bool {
		return e.plugin.bucketDataManager.natsClient.connection().IsConnected()
	}, 15*time.Second, 10*time.Millisecond)
	time.Sleep(500 * time.Millisecond)
	mu.Lock()
	assert.NotContains(t, reported, plugins.StateOK)
	mu.Unlock()
	assert.Equal(t, plugins.StateErr, e.state())
	value, _ := e.read("/nats/kv/t1/a")
	assert.Equal(t, "old", value)

	var err error
	e.kv, err = e.js.CreateKeyValue(&nats.KeyValueConfig{Bucket: e.bucket})
	require.NoError(t, err)
	e.put(t, "t1.b", `"new"`)
	e.waitState(t, plugins.StateOK)
	e.waitValue(t, "/nats/kv/t1/b", "new")
	value, _ = e.read("/nats/kv/t1/a")
	assert.Equal(t, "old", value)
}

func TestReconnect_SurvivesRepeatedAuthErrors(t *testing.T) {
	e := newEnv(t)
	e.start(t, nil)
	e.watch(t, "t1")
	conn := e.plugin.bucketDataManager.natsClient.connection()

	e.proxy.mu.Lock()
	e.proxy.rejectAuths = 5
	e.proxy.mu.Unlock()
	e.proxy.setDown(true)
	e.proxy.setDown(false)

	e.put(t, "t1.a", `"new"`)
	e.waitValue(t, "/nats/kv/t1/a", "new")
	e.waitState(t, plugins.StateOK)
	assert.Same(t, conn, e.plugin.bucketDataManager.natsClient.connection(),
		"the connection must not have been closed")
}

func TestReconnect_DialsAgainWhenConnectionIsClosed(t *testing.T) {
	e := newEnv(t)
	e.start(t, nil)
	e.watch(t, "t1")
	conn := e.plugin.bucketDataManager.natsClient.connection()

	// The client library closes the connection for good on errors like this.
	e.proxy.sendError("maximum account active connections exceeded")
	require.Eventually(t, conn.IsClosed, 5*time.Second, 10*time.Millisecond)

	e.put(t, "t1.a", `"new"`)
	e.waitValue(t, "/nats/kv/t1/a", "new")
	e.waitState(t, plugins.StateOK)
}

func TestWatcher_ReplacedWhenItsSubscriptionEnds(t *testing.T) {
	e := newEnv(t)
	e.start(t, nil)
	w := e.watch(t, "t1")

	w.mu.RLock()
	require.NoError(t, w.watcher.Stop())
	w.mu.RUnlock()

	e.put(t, "t1.a", `"new"`)
	e.waitValue(t, "/nats/kv/t1/a", "new")
	e.waitState(t, plugins.StateOK)
}

// Queries often have no deadline, and the client now reconnects forever. A
// read must not wait for the server once per key either.
func TestSnapshot_ReturnsDuringOutage(t *testing.T) {
	e := newEnv(t)
	for i := range 20 {
		e.put(t, fmt.Sprintf("t2.key%d", i), `"v"`)
	}
	e.start(t, nil)
	e.watch(t, "t1") // caches the bucket handle
	client := e.plugin.bucketDataManager.natsClient

	e.proxy.setDown(true)
	e.waitState(t, plugins.StateErr)

	elapsed := func() time.Duration {
		done := make(chan error, 1)
		start := time.Now()
		go func() {
			_, err := client.snapshot(context.Background(), "t2")
			done <- err
		}()
		select {
		case err := <-done:
			require.Error(t, err)
		case <-time.After(15 * time.Second):
			t.Fatal("snapshot blocked")
		}
		return time.Since(start)
	}

	elapsed() // a short outage: bounded by the request timeout

	client.mu.Lock()
	client.downSince = time.Now().Add(-time.Minute)
	client.mu.Unlock()
	assert.Less(t, elapsed(), time.Second, "a long outage fails at once")
}

// The client library reports the initial values as done after a few seconds of
// silence, whether or not they all arrived.
func TestSnapshot_FailsWhenDeliveryStalls(t *testing.T) {
	e := newEnv(t)
	value := strings.Repeat("v", 4096)
	for i := range 2000 {
		e.put(t, fmt.Sprintf("t1.key%d", i), value)
	}
	e.start(t, nil)
	client := e.plugin.bucketDataManager.natsClient

	e.proxy.stallAfter(1 << 20)
	snapshot, err := client.snapshot(context.Background(), "t1")
	if err == nil {
		t.Fatalf("got %d of 2000 keys without an error", len(snapshot.keys))
	}
}

// Keys the server accepts but Get refuses must not hold up a reload.
func TestReconnect_ReloadsKeysThatGetRefuses(t *testing.T) {
	e := newEnv(t)
	_, err := e.js.Publish("$KV."+e.bucket+".t1.user:1", []byte(`"old"`))
	require.NoError(t, err)
	_, err = e.js.Publish("$KV."+e.bucket+".t1.gone:1", []byte(`"old"`))
	require.NoError(t, err)
	e.start(t, nil)
	e.watch(t, "t1")
	e.waitValue(t, "/nats/kv/t1/user:1", "old")

	e.proxy.setDown(true)
	e.waitState(t, plugins.StateErr)
	e.put(t, "t1.other", `"new"`)
	stream, err := e.js.StreamInfo("KV_" + e.bucket)
	require.NoError(t, err)
	require.NoError(t, e.js.PurgeStream(stream.Config.Name,
		&nats.StreamPurgeRequest{Subject: "$KV." + e.bucket + ".t1.gone:1"}))
	e.proxy.setDown(false)

	e.waitState(t, plugins.StateOK)
	e.waitValue(t, "/nats/kv/t1/other", "new")
	e.waitValue(t, "/nats/kv/t1/user:1", "old")
	e.waitValue(t, "/nats/kv/t1/gone:1", "old")
}

func TestReconnect_DetectsSilentLink(t *testing.T) {
	previous := pingInterval
	pingInterval = 100 * time.Millisecond
	t.Cleanup(func() { pingInterval = previous })

	e := newEnv(t)
	e.start(t, nil)

	e.proxy.stallAfter(0)
	e.waitState(t, plugins.StateErr)
}

func TestReconfigure_KeepsTheRootTenantUpdated(t *testing.T) {
	e := newEnv(t)
	e.put(t, "root.a", `"old"`)
	e.start(t, map[string]any{"root_tenant": "root"})

	config, err := NewPluginFactory().Validate(e.manager, e.config(t, map[string]any{"root_tenant": "root"}))
	require.NoError(t, err)
	old := e.plugin.bucketDataManager.natsClient.connection()
	e.plugin.Reconfigure(context.Background(), config)
	assert.True(t, old.IsClosed(), "the old connection is closed")

	e.put(t, "root.a", `"new"`)
	e.waitValue(t, "/a", "new")
	e.proxy.setDown(true)
	e.waitState(t, plugins.StateErr)
}

func TestValidate_ClosesItsConnection(t *testing.T) {
	e := newEnv(t)
	manager, err := plugins.New([]byte{}, "test", inmem.New(), plugins.Logger(e.logger))
	require.NoError(t, err)

	_, err = NewPluginFactory().Validate(manager, e.config(t, nil))
	require.NoError(t, err)

	require.Eventually(t, func() bool { return e.proxy.active() == 0 }, 5*time.Second, 10*time.Millisecond)
}

func TestValidate_FailsWhenServerIsDown(t *testing.T) {
	e := newEnv(t)
	e.proxy.setDown(true)
	manager, err := plugins.New([]byte{}, "test", inmem.New(), plugins.Logger(e.logger))
	require.NoError(t, err)

	_, err = NewPluginFactory().Validate(manager, e.config(t, nil))
	require.Error(t, err)
}

func TestValidate_WarnsOnceAboutUnusedSettings(t *testing.T) {
	e := newEnv(t)
	manager, err := plugins.New([]byte{}, "test", inmem.New(), plugins.Logger(e.logger))
	require.NoError(t, err)

	_, err = NewPluginFactory().Validate(manager, e.config(t, map[string]any{
		"ttl": "10m", "refresh_interval": "30s", "max_reconnect_attempts": 10,
	}))
	require.NoError(t, err)

	var warnings []string
	for _, line := range e.logger.atLevel(logging.Warn) {
		if strings.Contains(line, "no effect") {
			warnings = append(warnings, line)
		}
	}
	require.Len(t, warnings, 1)
	assert.Contains(t, warnings[0], "ttl, refresh_interval, max_reconnect_attempts")
}

// duringOutage loads keys for a tenant, changes the bucket while the plugin is
// disconnected, and returns once the plugin reports OK again. It runs for a
// normal tenant and for the root tenant.
func duringOutage(t *testing.T, change func(t *testing.T, e *env, tenant string), check func(t *testing.T, e *env, tenant, path string)) {
	t.Helper()
	for name, root := range map[string]bool{"tenant": false, "root tenant": true} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			for _, key := range []string{"a", "b", "c"} {
				e.put(t, "t1."+key, `"old"`)
			}
			path := "/nats/kv/t1"
			if root {
				path = ""
				e.start(t, map[string]any{"root_tenant": "t1"})
			} else {
				e.start(t, nil)
				e.watch(t, "t1")
			}

			e.proxy.setDown(true)
			e.waitState(t, plugins.StateErr)
			change(t, e, "t1")
			e.proxy.setDown(false)
			e.waitState(t, plugins.StateOK)

			check(t, e, "t1", path)
		})
	}
}

func (e *env) assertValues(t *testing.T, path string, want map[string]string) {
	t.Helper()
	for key, value := range want {
		got, _ := e.read(path + "/" + key)
		assert.Equal(t, value, got, "%s/%s", path, key)
	}
}

// keptLines returns the ERROR lines about keys kept without a delete marker.
func (e *env) keptLines() []string {
	var lines []string
	for _, line := range e.logger.atLevel(logging.Error) {
		if strings.HasPrefix(line, "Kept ") {
			lines = append(lines, line)
		}
	}
	return lines
}

func (e *env) recreateBucket(t *testing.T) {
	t.Helper()
	require.NoError(t, e.js.DeleteKeyValue(e.bucket))
	var err error
	e.kv, err = e.js.CreateKeyValue(&nats.KeyValueConfig{Bucket: e.bucket})
	require.NoError(t, err)
}

func TestReload_KeepsDataWhenBucketIsEmptied(t *testing.T) {
	duringOutage(t,
		func(t *testing.T, e *env, _ string) {
			require.NoError(t, e.js.PurgeStream("KV_"+e.bucket))
		},
		func(t *testing.T, e *env, _, path string) {
			e.assertValues(t, path, map[string]string{"a": "old", "b": "old", "c": "old"})
			assert.Equal(t, []string{
				"Kept 3 keys of bucket t1 that are missing from NATS without a delete marker",
			}, e.keptLines())
		})
}

func TestReload_KeepsMissingKeysOfARecreatedBucketUntilTheyReturn(t *testing.T) {
	duringOutage(t,
		func(t *testing.T, e *env, tenant string) {
			e.recreateBucket(t)
			e.put(t, tenant+".a", `"new"`)
		},
		func(t *testing.T, e *env, tenant, path string) {
			e.assertValues(t, path, map[string]string{"a": "new", "b": "old", "c": "old"})
			require.Len(t, e.keptLines(), 1)
			assert.Contains(t, e.keptLines()[0], "Kept 2 keys")

			e.put(t, tenant+".b", `"refilled"`)
			e.put(t, tenant+".c", `"refilled"`)
			e.waitValue(t, path+"/b", "refilled")
			e.waitValue(t, path+"/c", "refilled")

			// Once back, they are removed by a delete like any other key.
			require.NoError(t, e.kv.Delete(tenant+".b"))
			require.Eventually(t, func() bool {
				_, ok := e.read(path + "/b")
				return !ok
			}, 15*time.Second, 10*time.Millisecond)
		})
}

func TestReload_RemovesOnlyKeysWithADeleteMarker(t *testing.T) {
	duringOutage(t,
		func(t *testing.T, e *env, tenant string) {
			require.NoError(t, e.kv.Delete(tenant+".a"))
			require.NoError(t, e.js.PurgeStream("KV_"+e.bucket,
				&nats.StreamPurgeRequest{Subject: "$KV." + e.bucket + "." + tenant + ".b"}))
		},
		func(t *testing.T, e *env, _, path string) {
			_, ok := e.read(path + "/a")
			assert.False(t, ok, "%s/a should be gone", path)
			e.assertValues(t, path, map[string]string{"b": "old", "c": "old"})
		})
}

// A key kept by one reload is still tracked by the next, which removes it once
// there is a marker for it.
func TestReload_KeptKeyIsRemovedByALaterMarker(t *testing.T) {
	e := newEnv(t)
	e.put(t, "t1.a", `"old"`)
	e.start(t, nil)
	e.watch(t, "t1")

	outage := func(change func()) {
		e.proxy.setDown(true)
		e.waitState(t, plugins.StateErr)
		change()
		e.proxy.setDown(false)
		e.waitState(t, plugins.StateOK)
	}
	outage(func() { require.NoError(t, e.js.PurgeStream("KV_"+e.bucket)) })
	e.assertValues(t, "/nats/kv/t1", map[string]string{"a": "old"})
	outage(func() { require.NoError(t, e.kv.Delete("t1.a")) })

	_, ok := e.read("/nats/kv/t1/a")
	assert.False(t, ok)
}

// The old watch usually delivers an outage's deletes itself once it resumes, so
// the reload's own handling of markers and missing keys is checked directly.
func TestApplySnapshot_RemovesByMarkerAndTracksKeptKeys(t *testing.T) {
	logger := &recordingLogger{}
	transformer, err := NewDataTransformer(logger)
	require.NoError(t, err)
	store := inmem.NewFromObject(map[string]any{
		"nats": map[string]any{"kv": map[string]any{"t1": map[string]any{"a": "old", "b": "old"}}},
	})
	snapshot := &tenantSnapshot{values: map[string][]byte{}, deleted: map[string]bool{"t1.a": true}}

	loaded, err := transformer.applySnapshot(context.Background(), "t1", snapshot, store, false,
		map[string]bool{"t1.a": true, "t1.b": true})

	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"t1.b": true}, loaded)
	value, err := storage.ReadOne(context.Background(), store, storage.MustParsePath("/nats/kv/t1"))
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"b": "old"}, value)
}

// A key written while a tenant is read moves to the back of the queue, so the
// read can't count on the number of messages announced when it started.
func TestSnapshot_IsCompleteWhileKeysAreWritten(t *testing.T) {
	e := newEnv(t)
	const n = 500
	for i := range n {
		e.put(t, fmt.Sprintf("t1.key%d", i), `"v"`)
	}
	e.start(t, nil)
	client := e.plugin.bucketDataManager.natsClient

	stop := make(chan struct{})
	var writers sync.WaitGroup
	for w := range 4 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for i := w; ; i += 7 {
				select {
				case <-stop:
					return
				default:
					_, _ = e.kv.PutString(fmt.Sprintf("t1.key%d", i%n), `"w"`)
				}
			}
		}()
	}
	defer func() {
		close(stop)
		writers.Wait()
	}()

	complete := 0
	for range 40 {
		snapshot, err := client.snapshot(context.Background(), "t1")
		if err != nil {
			continue
		}
		stopWatcher(snapshot.watcher)
		require.Len(t, snapshot.keys, n, "a read that succeeds has every key")
		complete++
	}
	assert.Positive(t, complete)
}

// A delete that arrives while the root tenant is being loaded must be applied.
func TestEnsureBucketLoaded_ReadsTheRootTenantOnce(t *testing.T) {
	e := newEnv(t)
	e.put(t, "root.a", `"old"`)
	e.start(t, map[string]any{"root_tenant": "root"})

	var loads int
	for _, line := range e.logger.atLevel(logging.Info) {
		if strings.HasPrefix(line, "Loaded ") {
			loads++
		}
	}
	assert.Equal(t, 1, loads)
}

func TestReconfigure_FailureKeepsTheOldConfiguration(t *testing.T) {
	e := newEnv(t)
	e.put(t, "t1.a", `"old"`)
	e.start(t, nil)
	e.watch(t, "t1")

	config := DefaultConfig()
	config.ServerURL = "nats://127.0.0.1:1"
	config.Bucket = e.bucket
	e.plugin.Reconfigure(context.Background(), config)

	assert.Equal(t, plugins.StateOK, e.state())
	e.assertValues(t, "/nats/kv/t1", map[string]string{"a": "old"})
	e.put(t, "t1.a", `"new"`)
	e.waitValue(t, "/nats/kv/t1/a", "new")
}

// Keys deleted between the old root watcher and the new one are removed.
func TestReconfigure_AppliesDeletesToTheRootTenant(t *testing.T) {
	e := newEnv(t)
	e.put(t, "root.a", `"old"`)
	e.start(t, map[string]any{"root_tenant": "root"})
	config, err := NewPluginFactory().Validate(e.manager, e.config(t, map[string]any{"root_tenant": "root"}))
	require.NoError(t, err)

	// Without the old watch, only the new load can see the delete.
	root := e.plugin.bucketDataManager.watcherManager.rootWatcher
	root.mu.Lock()
	require.NoError(t, root.watcher.Stop())
	root.mu.Unlock()
	require.NoError(t, e.kv.Delete("root.a"))
	e.plugin.Reconfigure(context.Background(), config)

	require.Eventually(t, func() bool {
		_, ok := e.read("/a")
		return !ok
	}, 15*time.Second, 10*time.Millisecond)
}

func TestStop_IsPromptDuringOutage(t *testing.T) {
	e := newEnv(t)
	e.start(t, nil)
	for _, tenant := range []string{"t1", "t2", "t3"} {
		e.put(t, tenant+".a", `"v"`)
		e.watch(t, tenant)
	}
	e.proxy.setDown(true)
	e.waitState(t, plugins.StateErr)

	start := time.Now()
	e.plugin.Stop(context.Background())
	assert.Less(t, time.Since(start), 3*time.Second)
}

func TestBuiltin_LogsAFailedLoad(t *testing.T) {
	e := newEnv(t)
	e.start(t, nil)
	require.NoError(t, e.js.DeleteKeyValue(e.bucket))

	_, err := e.plugin.factory.watchBucketBuiltin(
		rego.BuiltinContext{Context: context.Background()}, ast.StringTerm("t1"))

	require.Error(t, err)
	assert.NotEmpty(t, e.logger.atLevel(logging.Error))
}

// A key the old watch applied while the reload was reading is not "missing".
func TestApplySnapshot_DoesNotReportKeysAddedDuringTheRead(t *testing.T) {
	logger := &recordingLogger{}
	transformer, err := NewDataTransformer(logger)
	require.NoError(t, err)
	snapshot := &tenantSnapshot{values: map[string][]byte{}, expected: map[string]bool{}}

	loaded, err := transformer.applySnapshot(context.Background(), "t1", snapshot, inmem.New(), false,
		map[string]bool{"t1.new": true})

	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"t1.new": true}, loaded)
	assert.Empty(t, logger.atLevel(logging.Error))
}
