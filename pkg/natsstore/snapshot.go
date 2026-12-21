package natsstore

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
)

// stallAfter is how long a read waits for the next key still to come, once the
// client has reported the initial values as done.
const stallAfter = 4 * time.Second

// tenantSnapshot is a tenant's content at the time it was read, and the watch
// that read it, which goes on to deliver later changes.
type tenantSnapshot struct {
	watcher nats.KeyWatcher
	keys    []string          // live keys, full muxed form ("<tenant>.<rest>")
	values  map[string][]byte // their values
	deleted map[string]bool   // keys that have a delete or purge marker
	// expected, on a reload, is the keys applied before the read began: only
	// those are worth reporting as missing. nil means all of previous.
	expected map[string]bool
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
	// The keys the stream holds now. The read is complete once the watch has
	// delivered each of them: counting messages isn't enough, because a key
	// written during the read moves to the back of the queue.
	missing, err := nc.tenantSubjects(tenant)
	if err != nil {
		_ = stopWatcher(watcher)
		return nil, fmt.Errorf("failed to list keys for tenant %s: %w", tenant, err)
	}

	values := map[string][]byte{}
	deleted := map[string]bool{}
	var order []string
	var idle <-chan time.Time // armed once the client reports initial values done
	for marked, done := false, false; !done; {
		select {
		case entry, ok := <-watcher.Updates():
			switch {
			case !ok:
				err = fmt.Errorf("watch for tenant %s closed before initial values completed", tenant)
				done = true
			case entry == nil: // initial values delivered
				marked = true
			default:
				key := entry.Key()
				delete(missing, key)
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
			if marked {
				done = done || len(missing) == 0
				idle = time.After(stallAfter)
			}
		case <-idle:
			done = true
		case <-ctx.Done():
			err = ctx.Err()
			done = true
		}
	}

	if err == nil && (len(missing) > 0 || gen != nc.staleGen.Load() || !nc.connection().IsConnected()) {
		err = fmt.Errorf("incomplete read of tenant %s, %d keys not delivered "+
			"(large tenants need publish permission on $JS.FC.>)", tenant, len(missing))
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

// tenantSubjects returns the tenant's keys that have a message in the stream,
// delete and purge markers included.
func (nc *NATSClient) tenantSubjects(tenant string) (map[string]bool, error) {
	nc.mu.RLock()
	js := nc.js
	nc.mu.RUnlock()
	// "*" stands for the bucket name, which differs on a mirrored bucket.
	info, err := js.StreamInfo("KV_"+nc.config.Bucket,
		&nats.StreamInfoRequest{SubjectsFilter: "$KV.*." + tenant + ".>"})
	if err != nil {
		return nil, err
	}
	keys := make(map[string]bool, len(info.State.Subjects))
	for subject := range info.State.Subjects {
		if parts := strings.SplitN(subject, ".", 3); len(parts) == 3 {
			keys[parts[2]] = true
		}
	}
	return keys, nil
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
