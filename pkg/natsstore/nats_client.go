package natsstore

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/open-policy-agent/opa/v1/logging"
)

const (
	failFastAfter = 20 * time.Second // How long an outage lasts before reads fail at once.
	retryWait     = 5 * time.Second  // Pause between attempts to open a watch or find the bucket.
)

// NATSClient manages the connection to NATS and K/V operations.
//
// All tenants share a single muxed bucket (config.Bucket), keyed as
// "<tenant>.<key...>". The bucket handle is opened once and cached; per-tenant
// access is by filtering keys/watches on the "<tenant>." prefix.
type NATSClient struct {
	config    *Config
	conn      *nats.Conn
	js        nats.JetStreamContext
	bucket    nats.KeyValue // the single muxed bucket, lazily opened
	logger    logging.Logger
	mu        sync.RWMutex
	downSince atomic.Pointer[time.Time] // nil while connected
	reopening chan struct{}             // holds the one watcher that may open a new watch

	stateMu        sync.Mutex // Guards the fields below. Never held during a request.
	connected      bool
	endedWatches   int     // watches that ended and are not open again
	problem        string  // what plugin was last told
	plugin         *Plugin // nil until it has started and after it stops
	bucketCreated  time.Time
	bucketReplaced chan struct{} // closed when the bucket turns out to be a new one
}

// NewNATSClient creates a new NATS client with the given configuration.
func NewNATSClient(config *Config, logger logging.Logger) (*NATSClient, error) {
	client := &NATSClient{
		config: config,
		logger: logger,

		bucketReplaced: make(chan struct{}),
		reopening:      make(chan struct{}, 1),
	}

	if err := client.connect(); err != nil {
		return nil, fmt.Errorf("failed to connect to NATS: %w", err)
	}
	logger.Info("Successfully connected to NATS")
	return client, nil
}

// connect establishes connection to NATS and sets up K/V store.
func (nc *NATSClient) connect() error {
	opts := []nats.Option{
		nats.DisconnectErrHandler(func(_ *nats.Conn, _ error) {
			nc.setConnected(false)
		}),
		nats.ReconnectHandler(func(_ *nats.Conn) {
			// Drop the cached bucket handle so the next getBucket re-opens it;
			// the JetStream context/handle may have gone stale across the drop.
			nc.mu.Lock()
			nc.bucket = nil
			nc.mu.Unlock()
			nc.setConnected(true)
			go nc.checkBucket()
		}),
		nats.ClosedHandler(func(_ *nats.Conn) {
			nc.logger.Info("NATS connection closed")
			nc.setConnected(false)
		}),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			// Log only fixed texts. Others may hold private data or repeat during an outage.
			for _, known := range []error{nats.ErrSlowConsumer, nats.ErrPermissionViolation, nats.ErrStreamNotFound} {
				if errors.Is(err, known) {
					nc.logger.Warn("NATS client error: %v", known)
				}
			}
		}),
		// Never give up, and notice a silent link within 45 seconds.
		nats.MaxReconnects(-1),
		nats.IgnoreAuthErrorAbort(),
		nats.PingInterval(15 * time.Second),
		nats.MaxPingsOutstanding(2),
		nats.ReconnectWait(time.Duration(nc.config.ReconnectWait)),
	}

	// Add authentication options
	if nc.config.Credentials != "" {
		opts = append(opts, nats.UserCredentials(nc.config.Credentials))
	} else if nc.config.UserJwt != "" && nc.config.UserNkeySeed != "" {
		opts = append(opts, nats.UserJWTAndSeed(nc.config.UserJwt, nc.config.UserNkeySeed))
	} else if nc.config.Token != "" {
		opts = append(opts, nats.Token(nc.config.Token))
	} else if nc.config.Username != "" && nc.config.Password != "" {
		opts = append(opts, nats.UserInfo(nc.config.Username, nc.config.Password))
	}

	// Add TLS options
	if nc.config.TLSCert != "" || nc.config.TLSKey != "" {
		cert, err := tls.LoadX509KeyPair(nc.config.TLSCert, nc.config.TLSKey)
		if err != nil {
			return fmt.Errorf("failed to load TLS client certificate and key, check tls_cert and tls_key")
		}

		tlsConfig := &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
			// #nosec G402 -- Preserve the existing explicit mTLS opt-in. Verification defaults on.
			InsecureSkipVerify: nc.config.TLSInsecure,
		}

		opts = append(opts, nats.Secure(tlsConfig))
	}
	if nc.config.TLSCACert != "" {
		opts = append(opts, nats.RootCAs(nc.config.TLSCACert))
	}

	// Connect to NATS
	conn, err := nats.Connect(nc.config.ServerURL, opts...)
	if err != nil {
		// URL parse and authentication errors can echo embedded userinfo or credentials.
		return fmt.Errorf("check server_url, TLS settings and NATS credentials")
	}

	// Create JetStream context, scoped to the configured domain when set
	var jsOpts []nats.JSOpt
	if nc.config.Domain != "" {
		jsOpts = append(jsOpts, nats.Domain(nc.config.Domain))
	}
	js, err := conn.JetStream(jsOpts...)
	if err != nil {
		// Close the connection so a JetStream init failure doesn't leak it;
		// only mark the client connected once setup fully succeeds.
		conn.Close()
		return fmt.Errorf("failed to create JetStream context: %w", err)
	}

	nc.conn = conn
	nc.js = js
	nc.setConnected(true)

	return nil
}

// keyToPath converts a NATS K/V key back to a path slice.
func (nc *NATSClient) keyToPath(key string) []string {
	if key == "" {
		return []string{}
	}
	return strings.Split(key, ".")
}

// setConnected sets the connection status.
func (nc *NATSClient) setConnected(connected bool) {
	if now := time.Now(); connected {
		nc.downSince.Store(nil)
	} else {
		nc.downSince.CompareAndSwap(nil, &now)
	}
	nc.updateHealth(func() { nc.connected = connected })
}

// down reports whether the connection has been lost for at least the given time.
func (nc *NATSClient) down(atLeast time.Duration) bool {
	since := nc.downSince.Load()
	return since != nil && time.Since(*since) >= atLeast
}

// updateHealth applies change under stateMu, then logs and reports a new or solved problem.
func (nc *NATSClient) updateHealth(change func()) {
	nc.stateMu.Lock()
	defer nc.stateMu.Unlock()
	change()
	problem := ""
	if !nc.connected {
		problem = "disconnected from NATS"
	} else if nc.endedWatches > 0 {
		problem = "the watch of at least one tenant has ended"
	}
	if nc.plugin == nil || problem == nc.problem {
		return
	}
	nc.problem = problem
	if problem == "" {
		nc.logger.Info("NATS is connected and every watch is open")
	} else {
		nc.logger.Error("OPA keeps the last data it received: %s", problem)
	}
	nc.plugin.reportHealth(problem)
}

// checkBucket runs after each connect and finds out if the bucket was re-created.
// nats.go resumes a watch after the last sequence it saw. A new bucket counts from
// the start again, so that watch would skip its updates without an error.
func (nc *NATSClient) checkBucket() {
	for log := nc.logger.Warn; !nc.down(0); time.Sleep(retryWait) {
		info, err := nc.js.StreamInfo("KV_" + nc.config.Bucket)
		if err != nil {
			log("Failed to check if bucket %s was re-created, retrying", nc.config.Bucket)
			log = nc.logger.Debug // Warn once per outage.
			continue
		}
		nc.stateMu.Lock()
		defer nc.stateMu.Unlock()
		if !nc.bucketCreated.IsZero() && !nc.bucketCreated.Equal(info.Created) {
			close(nc.bucketReplaced)
			nc.bucketReplaced = make(chan struct{})
		}
		nc.bucketCreated = info.Created
		return
	}
}

// failFastBucket stops a load that a long outage interrupted. Every key left would
// otherwise wait for its own timeout, while the load holds a lock on OPA's store.
type failFastBucket struct {
	nats.KeyValue
	client *NATSClient
}

func (b failFastBucket) Get(key string) (nats.KeyValueEntry, error) {
	if b.client.down(failFastAfter) {
		return nil, nats.ErrDisconnected
	}
	return b.KeyValue.Get(key)
}

// getBucket opens (once) and returns the single muxed bucket handle.
func (nc *NATSClient) getBucket() (nats.KeyValue, error) {
	if nc.down(failFastAfter) {
		return nil, nats.ErrDisconnected
	}
	nc.mu.RLock()
	cached := nc.bucket
	nc.mu.RUnlock()
	if cached != nil {
		return cached, nil
	}

	nc.mu.Lock()
	defer nc.mu.Unlock()
	if nc.bucket != nil {
		return nc.bucket, nil
	}
	if nc.down(failFastAfter) { // It may have waited for the lock.
		return nil, nats.ErrDisconnected
	}
	kv, err := nc.js.KeyValue(nc.config.Bucket)
	if err != nil {
		return nil, fmt.Errorf("failed to get K/V bucket %s: %w", nc.config.Bucket, err)
	}
	nc.bucket = failFastBucket{KeyValue: kv, client: nc}
	return nc.bucket, nil
}

// validateTenant rejects tenant ids that are unsafe as a single NATS subject
// token. Real tenants are environment UUID hex (only [0-9a-f]); this fail-closed
// guard stops a dotted/wildcard/whitespace id from making the subject-token
// watch filter ("<tenant>.>") and the plain string-prefix read paths disagree,
// which could otherwise read another tenant's subtree or match every tenant.
func validateTenant(tenant string) error {
	if tenant == "" {
		return fmt.Errorf("empty tenant id")
	}
	if strings.ContainsAny(tenant, ".*> \t\r\n") {
		return fmt.Errorf(
			"invalid tenant id %q: must be a single NATS subject token "+
				"(no '.', '*', '>', or whitespace)", tenant)
	}
	return nil
}

// tenantKeys lists the current keys belonging to one tenant ("<tenant>.*")
// WITHOUT enumerating the whole muxed bucket. It uses a single-filter watch
// drained to the initial-values marker, so the work is O(tenant), not O(all
// tenants). The returned keys are full muxed keys ("<tenant>.<rest>").
//
// It binds the watch to ctx and selects on ctx.Done() so a stall cannot block a
// Rego query / plugin Start indefinitely. A channel close BEFORE the nil
// initial-values marker (e.g. a connection drop) is treated as an error rather
// than silently returning a truncated key set — partial tenant data in an authz
// plugin can flip allow/deny.
func (nc *NATSClient) tenantKeys(ctx context.Context, tenant string) ([]string, error) {
	if err := validateTenant(tenant); err != nil {
		return nil, err
	}
	kv, err := nc.getBucket()
	if err != nil {
		return nil, err
	}
	w, err := kv.Watch(tenant+".>", nats.IgnoreDeletes(), nats.MetaOnly(), nats.Context(ctx))
	if err != nil {
		return nil, fmt.Errorf("failed to list keys for tenant %s: %w", tenant, err)
	}
	defer func() { _ = w.Stop() }()

	var keys []string
	for {
		select {
		case entry, ok := <-w.Updates():
			if !ok {
				return nil, fmt.Errorf(
					"watch for tenant %s closed before initial values completed", tenant)
			}
			if entry == nil { // initial values delivered
				return keys, nil
			}
			keys = append(keys, entry.Key())
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}
