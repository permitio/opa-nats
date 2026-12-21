package natsstore

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
)

// stallAfter is a little under the client's default request timeout, after
// which a watch that has received nothing reports its initial values as done.
const stallAfter = 4 * time.Second

// tenantSnapshot is a tenant's content at the time it was read, and the watch
// that read it, which goes on to deliver later changes.
type tenantSnapshot struct {
	watcher nats.KeyWatcher
	keys    []string          // live keys, full muxed form ("<tenant>.<rest>")
	values  map[string][]byte // their values
	deleted map[string]bool   // keys that have a delete or purge marker
}

// snapshot reads one tenant's slice of the bucket ("<tenant>.*") through a
// single-filter watch, so the work is O(tenant), not O(all tenants), and no
// request is made per key. The caller owns the returned watch.
//
// It fails rather than return part of a tenant: partial data in an authz plugin
// can flip allow/deny.
func (nc *NATSClient) snapshot(ctx context.Context, tenant string) (*tenantSnapshot, error) {
	if err := validateTenant(tenant); err != nil {
		return nil, err
	}
	if nc.longDisconnected() {
		return nil, fmt.Errorf("failed to read tenant %s: disconnected from NATS", tenant)
	}
	kv, err := nc.getBucket()
	if err != nil {
		return nil, err
	}
	gen := nc.staleGen.Load()
	// No nats.Context: the client would reuse it to recreate the consumer,
	// where a context without a deadline can block forever on a lost request.
	watcher, err := kv.Watch(tenant + ".>")
	if err != nil {
		return nil, fmt.Errorf("failed to watch tenant %s: %w", tenant, err)
	}
	started := time.Now()

	values := map[string][]byte{}
	deleted := map[string]bool{}
	var order []string
	var received, firstPending, lastPending uint64
	for done := false; !done; {
		select {
		case entry, ok := <-watcher.Updates():
			switch {
			case !ok:
				err = fmt.Errorf("watch for tenant %s closed before initial values completed", tenant)
				done = true
			case entry == nil: // initial values delivered
				done = true
			default:
				received++
				if received == 1 {
					firstPending = entry.Delta()
				}
				lastPending = entry.Delta()
				key := entry.Key()
				_, seen := values[key]
				if !seen && !deleted[key] {
					order = append(order, key)
				}
				if entry.Operation() == nats.KeyValuePut {
					values[key] = entry.Value()
					delete(deleted, key)
				} else {
					deleted[key] = true
					delete(values, key)
				}
			}
		case <-ctx.Done():
			err = ctx.Err()
			done = true
		}
	}

	// The client also sends the "done" marker when nothing arrives for a while,
	// so check that everything it announced really came.
	complete := lastPending == 0 || received > firstPending
	if received == 0 {
		complete = time.Since(started) < stallAfter
	}
	if err == nil && (!complete || gen != nc.staleGen.Load() || !nc.connection().IsConnected()) {
		err = fmt.Errorf("incomplete read of tenant %s", tenant)
	}
	if err != nil {
		_ = stopWatcher(watcher)
		return nil, err
	}

	snapshot := &tenantSnapshot{watcher: watcher, values: values, deleted: deleted}
	for _, key := range order {
		if _, live := values[key]; live {
			snapshot.keys = append(snapshot.keys, key)
		}
	}
	return snapshot, nil
}

// stopWatcher stops a watch and drains it: its delivery goroutine blocks on a
// full updates channel and would otherwise never exit.
func stopWatcher(watcher nats.KeyWatcher) error {
	err := watcher.Stop()
	if updates := watcher.Updates(); updates != nil {
		go func() {
			for range updates {
			}
		}()
	}
	return err
}
