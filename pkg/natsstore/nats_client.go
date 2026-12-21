package natsstore

import (
	"context"
	"crypto/tls"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/open-policy-agent/opa/v1/logging"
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
	connected bool
	downSince time.Time // zero while connected
	closing   bool      // set by Close, so it isn't reported as an outage

	// events wakes the connection monitor. staleGen counts disconnects: a
	// tenant loaded before the latest one has to be reloaded.
	events   chan struct{}
	staleGen atomic.Uint64
}

// failFastAfter is how long requests are still buffered for a reconnect before
// reads that need the server fail immediately instead.
const failFastAfter = 20 * time.Second

// listTimeout bounds a key listing, which would otherwise wait forever on a
// caller without a deadline while the server is away. A variable for tests.
var listTimeout = 30 * time.Second

// NewNATSClient creates a new NATS client with the given configuration.
func NewNATSClient(config *Config, logger logging.Logger) (*NATSClient, error) {
	client := &NATSClient{
		config: config,
		logger: logger,
		events: make(chan struct{}, 1),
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
		nats.DisconnectErrHandler(func(c *nats.Conn, err error) {
			if nc.isClosing() || nc.replaced(c) {
				return
			}
			nc.logger.Error("NATS disconnected, data may be stale until it reconnects: %v", err)
			nc.setConnected(false)
			nc.staleGen.Add(1)
			nc.notify()
		}),
		nats.ReconnectHandler(func(c *nats.Conn) {
			if nc.replaced(c) {
				return
			}
			nc.logger.Info("NATS reconnected")
			// Drop the cached bucket handle so the next getBucket re-opens it;
			// the JetStream context/handle may have gone stale across the drop.
			nc.mu.Lock()
			nc.bucket = nil
			nc.mu.Unlock()
			nc.setConnected(true)
			nc.notify()
		}),
		nats.ClosedHandler(func(c *nats.Conn) {
			if nc.replaced(c) {
				return
			}
			nc.setConnected(false)
			if nc.isClosing() {
				nc.logger.Info("NATS connection closed")
				return
			}
			nc.logger.Error("NATS connection closed unexpectedly, dialing a new one")
			nc.staleGen.Add(1)
			nc.notify()
		}),
		// Never give up: max_reconnect_attempts is deliberately not used, and
		// repeated authentication errors must not close the connection either.
		nats.MaxReconnects(-1),
		nats.IgnoreAuthErrorAbort(),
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
	if nc.config.TLSCert != "" && nc.config.TLSKey != "" {
		cert, err := tls.LoadX509KeyPair(nc.config.TLSCert, nc.config.TLSKey)
		if err != nil {
			return fmt.Errorf("failed to load TLS certificate: %w", err)
		}

		tlsConfig := &tls.Config{
			Certificates:       []tls.Certificate{cert},
			InsecureSkipVerify: nc.config.TLSInsecure,
		}

		if nc.config.TLSCACert != "" {
			opts = append(opts, nats.RootCAs(nc.config.TLSCACert))
		}

		opts = append(opts, nats.Secure(tlsConfig))
	}

	// Connect to NATS
	conn, err := nats.Connect(nc.config.ServerURL, opts...)
	if err != nil {
		return fmt.Errorf("failed to connect to NATS server: %w", err)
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

	nc.mu.Lock()
	nc.conn = conn
	nc.js = js
	nc.bucket = nil
	nc.mu.Unlock()
	nc.setConnected(true)

	nc.logger.Info("Connected to NATS at %s", nc.config.ServerURL)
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
	nc.mu.Lock()
	defer nc.mu.Unlock()
	nc.connected = connected
	switch {
	case connected:
		nc.downSince = time.Time{}
	case nc.downSince.IsZero():
		nc.downSince = time.Now()
	}
}

// notify wakes the connection monitor without blocking.
func (nc *NATSClient) notify() {
	select {
	case nc.events <- struct{}{}:
	default:
	}
}

func (nc *NATSClient) isClosing() bool {
	nc.mu.RLock()
	defer nc.mu.RUnlock()
	return nc.closing
}

func (nc *NATSClient) connection() *nats.Conn {
	nc.mu.RLock()
	defer nc.mu.RUnlock()
	return nc.conn
}

// replaced reports whether c is a closed connection that has since been
// replaced; its late callbacks must not describe the current one.
func (nc *NATSClient) replaced(c *nats.Conn) bool {
	current := nc.connection()
	return current != nil && current != c
}

// longDisconnected reports whether the server has been away long enough that
// waiting for it is pointless.
func (nc *NATSClient) longDisconnected() bool {
	nc.mu.RLock()
	defer nc.mu.RUnlock()
	return !nc.downSince.IsZero() && time.Since(nc.downSince) > failFastAfter
}

// Close closes the connection for good.
func (nc *NATSClient) Close() {
	nc.mu.Lock()
	nc.closing = true
	conn := nc.conn
	nc.mu.Unlock()
	if conn != nil {
		conn.Close()
	}
}

// getBucket opens (once) and returns the single muxed bucket handle.
func (nc *NATSClient) getBucket() (nats.KeyValue, error) {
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
	kv, err := nc.js.KeyValue(nc.config.Bucket)
	if err != nil {
		return nil, fmt.Errorf("failed to get K/V bucket %s: %w", nc.config.Bucket, err)
	}
	nc.bucket = kv
	return kv, nil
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
	if nc.longDisconnected() {
		return nil, fmt.Errorf("failed to list keys for tenant %s: disconnected from NATS", tenant)
	}
	kv, err := nc.getBucket()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, listTimeout)
	defer cancel()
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
