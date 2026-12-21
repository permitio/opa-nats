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
	"github.com/open-policy-agent/opa/v1/logging"
	"github.com/open-policy-agent/opa/v1/plugins"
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
		// Compact first: it leaves no trace of the delete for a watch to replay.
		require.NoError(t, e.kv.Delete(tenant+".compacted"))
		require.NoError(t, e.kv.PurgeDeletes(nats.DeleteMarkersOlderThan(-1)))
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
		for _, key := range []string{"deleted", "purged", "compacted"} {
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
	_, ok := e.read("/nats/kv/t1/a")
	assert.False(t, ok)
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
	_, ok := e.read("/nats/kv/t1/gone:1")
	assert.False(t, ok)
}

// A removal that can't be confirmed must leave the data as it was.
func TestApplySnapshot_KeepsDataWhenRemovalCannotBeConfirmed(t *testing.T) {
	e := newEnv(t)
	e.put(t, "t1.a", `"old"`)
	e.start(t, nil)
	w := e.watch(t, "t1")
	client := e.plugin.bucketDataManager.natsClient
	require.NoError(t, e.js.DeleteKeyValue(e.bucket))

	empty := &tenantSnapshot{values: map[string][]byte{}}
	_, err := w.dataTransformer.applySnapshot(context.Background(), "t1", empty, client,
		e.manager.Store, false, map[string]bool{"t1.a": true})

	require.Error(t, err)
	value, _ := e.read("/nats/kv/t1/a")
	assert.Equal(t, "old", value)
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
