//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIntegration exercises the packaged OPA server and the example policy on a private stack.
func TestIntegration(t *testing.T) {
	project := "opa-nats-test-" + strings.ToLower(rand.Text()[:16])
	override, err := filepath.Abs("docker-compose.test.override.yaml")
	require.NoError(t, err)
	compose := func(ctx context.Context, args ...string) ([]byte, error) {
		flags := []string{"compose", "-p", project, "-f", "docker-compose.yaml", "-f", override}
		// #nosec G204 -- Fixed Docker executable, test-owned flags and a random project name.
		cmd := exec.CommandContext(ctx, "docker", append(flags, args...)...)
		cmd.Dir = filepath.Join("..", "..", "examples", "opa-nats")
		return cmd.CombinedOutput()
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Minute)
		defer cancel()
		output, err := compose(ctx, "down", "--volumes")
		assert.NoError(t, err, "removing test stack %s: %s", project, output)
	})

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	output, err := compose(ctx, "up", "--build", "-d", "opa")
	require.NoError(t, err, "starting OPA and JetStream: %s", output)
	output, err = compose(ctx, "port", "opa", "8181")
	require.NoError(t, err, "discovering OPA port: %s", output)
	addr, err := netip.ParseAddrPort(strings.TrimSpace(string(output)))
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1", addr.Addr().String())
	base := fmt.Sprintf("http://127.0.0.1:%d", addr.Port())
	client := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	defer client.CloseIdleConnections()

	require.Eventually(t, func() bool {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/health", nil)
		if err != nil {
			return false
		}
		resp, err := client.Do(req)
		if err != nil {
			return false
		}
		return resp.Body.Close() == nil && resp.StatusCode == http.StatusOK
	}, 30*time.Second, 200*time.Millisecond, "OPA health check failed")

	evaluate := func(t *testing.T, policy, tenant string) map[string]any {
		t.Helper()
		body, err := json.Marshal(map[string]any{"input": map[string]string{"bucket_id": tenant}})
		require.NoError(t, err)
		req, err := http.NewRequestWithContext(
			t.Context(), http.MethodPost, base+"/v1/data/"+policy, bytes.NewReader(body),
		)
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		require.NoError(t, err)
		defer func() { assert.NoError(t, resp.Body.Close()) }()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		var result struct {
			Result map[string]any `json:"result"`
		}
		require.NoError(t, json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&result))
		require.NotEmpty(t, result.Result)
		return result.Result
	}

	t.Run("root tenant mounts at data root", func(t *testing.T) {
		root := evaluate(t, "metadata", "")
		assert.Equal(t, "permit-groups-default", root["id"])
	})
	for _, tenant := range []string{
		"550e8400-e29b-41d4-a716-446655440000",
		"660e8400-e29b-41d4-a716-446655440001",
	} {
		t.Run(tenant, func(t *testing.T) {
			first := evaluate(t, "test", tenant)
			require.Equal(t, false, first["bucket_watched"])
			members, ok := first["x"].(map[string]any)
			require.True(t, ok)
			require.NotEmpty(t, members)

			// Registration runs asynchronously. Poll synchronously so any request failure
			// belongs to this test goroutine and cannot leak into the next tenant's case.
			deadline := time.Now().Add(30 * time.Second)
			for {
				next := evaluate(t, "test", tenant)
				if next["bucket_watched"] == true {
					checkWatched(t, next, members)
					break
				}
				require.True(t, time.Now().Before(deadline), "tenant watcher not ready")
				time.Sleep(200 * time.Millisecond)
			}
			checkWatched(t, evaluate(t, "test", tenant), members)
		})
	}
}

// The watched path returns the whole bucket. The initial path returns just its members.
func checkWatched(t *testing.T, result, members map[string]any) {
	t.Helper()
	require.Equal(t, true, result["bucket_watched"])
	bucket, ok := result["x"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, members, bucket["members"])
}
