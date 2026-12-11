package instancegroup

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/stretchr/testify/require"
	"gitlab.com/gitlab-org/fleeting/fleeting/provider"
	"gitlab.com/gitlab-org/fleeting/plugins/proxmox/internal/limiter"
	"gitlab.com/gitlab-org/fleeting/plugins/proxmox/internal/proxmoxclient"
)

func TestListCleansUpStoppedInstances(t *testing.T) {
	for _, tc := range []struct {
		name            string
		pending         bool
		transient       provider.State
		liveStatus      string
		failFirstDelete bool
	}{
		{name: "stopped", liveStatus: "stopped"},
		{name: "pending clone", pending: true, liveStatus: "stopped"},
		{name: "creating", transient: provider.StateCreating, liveStatus: "stopped"},
		{name: "deleting", transient: provider.StateDeleting, liveStatus: "stopped"},
		{name: "resuming", transient: provider.StateResuming, liveStatus: "stopped"},
		{name: "stale cluster snapshot", liveStatus: "running"},
		{name: "retry cleanup", liveStatus: "stopped", failFirstDelete: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var deletes, statusReads atomic.Int32
			var deleted atomic.Bool
			var g *Group
			resource := proxmoxclient.ClusterResource{Type: "qemu", Node: "node1", VMID: 1000, Name: "runner-1000", Pool: "ci", Status: "stopped"}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api2/json/cluster/resources":
					resources := []proxmoxclient.ClusterResource{resource}
					if deleted.Load() {
						resources = nil
					}
					require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": resources}))
				case "/api2/json/nodes/node1/qemu/1000/status/current":
					statusReads.Add(1)
					require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": map[string]string{"status": tc.liveStatus}}))
				case "/api2/json/nodes/node1/qemu/1000":
					require.Equal(t, http.MethodDelete, r.Method)
					g.mu.Lock()
					require.Empty(t, g.availableVMIDs(nil, 1), "VMID must remain reserved until cleanup completes")
					g.mu.Unlock()
					if deletes.Add(1) == 1 && tc.failFirstDelete {
						w.WriteHeader(http.StatusServiceUnavailable)
						_, _ = w.Write([]byte(`{"data":null}`))
						return
					}
					_, _ = w.Write([]byte(`{"data":"UPID:delete"}`))
				case "/api2/json/nodes/node1/tasks/UPID:delete/status":
					deleted.Store(true)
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
			g = New(client, hclog.NewNullLogger(), Config{Pool: "ci", NamePrefix: "runner", VMIDMin: 1000, VMIDMax: 1000, TaskPollInterval: time.Millisecond, ShutdownTimeout: time.Second}, nil, limiter.New(1), limiter.New(1), limiter.New(1), nil)
			defer g.cancelRun()
			if tc.pending {
				g.pendingVMIDs[1000] = struct{}{}
			}
			if tc.transient != "" {
				g.transient["node1/1000"] = tc.transient
			}
			instances, err := g.List(context.Background())
			if tc.failFirstDelete {
				require.ErrorContains(t, err, "cleanup stopped instance")
				require.Nil(t, instances, "failed cleanup must not report Deleted")
				require.Empty(t, g.transient)
				require.Empty(t, g.pendingVMIDs)
				instances, err = g.List(context.Background())
			}
			require.NoError(t, err)
			require.Len(t, instances, 1)
			if tc.pending || tc.transient != "" {
				require.Zero(t, statusReads.Load())
				require.Zero(t, deletes.Load())
				require.NotEqual(t, provider.StateDeleted, instances[0].State)
			} else if tc.liveStatus == "running" {
				require.Zero(t, deletes.Load(), "do not delete a restarted VM based on stale cluster data")
			} else {
				require.True(t, deleted.Load())
				require.Equal(t, provider.StateDeleted, instances[0].State)
				require.Empty(t, g.transient)
				require.Empty(t, g.pendingVMIDs)
				instances, err = g.List(context.Background())
				require.NoError(t, err)
				require.Empty(t, instances)
			}
		})
	}
}
