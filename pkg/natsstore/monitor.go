package natsstore

import (
	"context"
	"time"

	"github.com/open-policy-agent/opa/v1/plugins"
)

// monitor keeps the watched data current across outages and reports, through
// report, whether it may be stale. The status is OK only while the client is
// connected and every watched tenant has been reloaded since the last outage.
func (gdm *BucketDataManager) monitor(report func(*plugins.Status)) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	gdm.stopMonitor = func() {
		cancel()
		<-done
	}

	go func() {
		defer close(done)

		var last plugins.Status
		set := func(state plugins.State, message string) {
			if status := (plugins.Status{State: state, Message: message}); status != last {
				last = status
				report(&plugins.Status{State: state, Message: message})
			}
		}

		client := gdm.natsClient
		for {
			var retry <-chan time.Time
			wait := func() { retry = time.After(time.Duration(gdm.config.ReconnectWait)) }

			conn := client.connection()
			switch {
			case conn.IsClosed():
				set(plugins.StateErr, "disconnected from NATS, data may be stale")
				client.staleGen.Add(1) // whatever replaces it has to reload
				if err := client.connect(); err != nil {
					gdm.logger.Error("Failed to dial NATS again: %v", err)
					wait()
				} else {
					client.notify()
				}
			case !conn.IsConnected():
				set(plugins.StateErr, "disconnected from NATS, data may be stale")
			default:
				if root := gdm.config.RootTenant; root != "" && !gdm.watcherManager.hasRootWatcher() {
					set(plugins.StateErr, "root tenant not loaded")
					if _, err := gdm.watcherManager.CreateRootWatcher(gdm.store); err != nil {
						gdm.logger.Error("Failed to load root tenant, will retry: %v", err)
						wait()
						break
					}
				}
				gen := client.staleGen.Load()
				if gdm.watcherManager.stale(gen) {
					set(plugins.StateErr, "reloading data from NATS, it may be stale")
					if err := gdm.watcherManager.resync(ctx, gen); err != nil {
						gdm.logger.Error("Failed to reload data after an outage, will retry: %v", err)
						wait()
						break
					}
				}
				if gen == client.staleGen.Load() {
					set(plugins.StateOK, "")
				}
			}

			select {
			case <-ctx.Done():
				return
			case <-client.events:
			case <-retry:
			}
		}
	}()
}
