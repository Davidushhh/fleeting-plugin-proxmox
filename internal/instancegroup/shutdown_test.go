package instancegroup

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/stretchr/testify/require"
	"gitlab.com/gitlab-org/fleeting/plugins/proxmox/internal/proxmoxclient"
)

func TestEnsureVMStoppedUsesGracefulShutdownWithFallback(t *testing.T) {
	for _, tc := range []struct {
		name                                                                              string
		initiallyStopped, shutdownFails, taskFails, staysRunning, hang, cancel, stopFails bool
		shortBudget                                                                       bool
		networkMode                                                                       string
		wantStops                                                                         int32
		wantError                                                                         string
	}{
		{name: "already stopped", initiallyStopped: true},
		{name: "graceful"},
		{name: "static skips graceful", networkMode: "static", wantStops: 1},
		{name: "shutdown API fails", shutdownFails: true, wantStops: 1},
		{name: "shutdown task fails", taskFails: true, staysRunning: true, wantStops: 1},
		{name: "task succeeds but still running", staysRunning: true, wantStops: 1},
		{name: "task failed but guest stopped", taskFails: true},
		{name: "15 second timeout", hang: true, staysRunning: true, wantStops: 1},
		{name: "caller canceled", cancel: true, wantError: "context canceled"},
		{name: "overall stop budget", hang: true, shortBudget: true, wantError: "context deadline exceeded"},
		{name: "forced stop fails", shutdownFails: true, stopFails: true, wantStops: 1, wantError: "status=500"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var stopped atomic.Bool
			stopped.Store(tc.initiallyStopped)
			var shutdowns, stops atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/status/current"):
					if stopped.Load() {
						_, _ = w.Write([]byte(`{"data":{"status":"stopped"}}`))
					} else {
						_, _ = w.Write([]byte(`{"data":{"status":"running"}}`))
					}
				case strings.HasSuffix(r.URL.Path, "/status/shutdown"):
					shutdowns.Add(1)
					require.Equal(t, http.MethodPost, r.Method)
					require.NoError(t, r.ParseForm())
					require.Equal(t, "15", r.PostForm.Get("timeout"))
					require.Equal(t, "0", r.PostForm.Get("forceStop"))
					if tc.cancel {
						cancel()
						return
					}
					if tc.hang {
						<-r.Context().Done()
						return
					}
					if tc.shutdownFails {
						w.WriteHeader(http.StatusInternalServerError)
						_, _ = w.Write([]byte(`{"data":null}`))
						return
					}
					_, _ = w.Write([]byte(`{"data":"UPID:shutdown"}`))
				case strings.HasSuffix(r.URL.Path, "/tasks/UPID:shutdown/status"):
					stopped.Store(!tc.staysRunning)
					if tc.taskFails {
						_, _ = w.Write([]byte(`{"data":{"status":"stopped","exitstatus":"shutdown failed"}}`))
					} else {
						_, _ = w.Write([]byte(`{"data":{"status":"stopped","exitstatus":"OK"}}`))
					}
				case strings.HasSuffix(r.URL.Path, "/status/stop"):
					stops.Add(1)
					if tc.stopFails {
						w.WriteHeader(http.StatusInternalServerError)
						_, _ = w.Write([]byte(`{"data":null}`))
						return
					}
					stopped.Store(true)
					_, _ = w.Write([]byte(`{"data":"UPID:stop"}`))
				case strings.HasSuffix(r.URL.Path, "/tasks/UPID:stop/status"):
					_, _ = w.Write([]byte(`{"data":{"status":"stopped","exitstatus":"OK"}}`))
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusInternalServerError)
				}
			}))
			defer server.Close()
			client, err := proxmoxclient.New(proxmoxclient.Config{BaseURL: server.URL})
			require.NoError(t, err)
			defer client.Close()
			g := &Group{client: client, log: hclog.NewNullLogger(), cfg: Config{ShutdownTimeout: time.Minute, TaskPollInterval: time.Millisecond}}
			g.cfg.NetworkMode = tc.networkMode
			if g.cfg.NetworkMode == "" {
				g.cfg.NetworkMode = "dhcp"
			}
			if tc.shortBudget {
				g.cfg.ShutdownTimeout = 50 * time.Millisecond
			}
			start := time.Now()
			err = g.ensureVMStopped(ctx, "node1", 1000)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
			} else {
				require.NoError(t, err)
				require.True(t, stopped.Load())
			}
			require.Equal(t, tc.wantStops, stops.Load())
			if tc.initiallyStopped || tc.networkMode == "static" {
				require.Zero(t, shutdowns.Load())
			} else {
				require.Equal(t, int32(1), shutdowns.Load())
			}
			if tc.hang && !tc.shortBudget {
				require.GreaterOrEqual(t, time.Since(start), gracefulShutdownTimeout)
				require.Less(t, time.Since(start), 25*time.Second)
			}
		})
	}
}
