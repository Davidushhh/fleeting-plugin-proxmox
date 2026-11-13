package instancegroup

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/stretchr/testify/require"

	"gitlab.com/gitlab-org/fleeting/plugins/proxmox/internal/limiter"
	"gitlab.com/gitlab-org/fleeting/plugins/proxmox/internal/metrics"
	"gitlab.com/gitlab-org/fleeting/plugins/proxmox/internal/proxmoxclient"
	"gitlab.com/gitlab-org/fleeting/plugins/proxmox/internal/scheduler"
)

type refreshVM struct {
	Node, Name, Tags, Description, Device, Parent string
	Template                                      int
}

type refreshAPI struct {
	mu                             sync.Mutex
	vms                            map[int]refreshVM
	failConvert, failInventory     bool
	failConvertNode                string
	cloneEntered, cloneRelease     chan struct{}
	cloneFull                      map[int]string
	convertEntered, convertRelease chan struct{}
}

func (m *refreshAPI) handler(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	write := func(data any) { _ = json.NewEncoder(w).Encode(map[string]any{"data": data}) }
	if strings.HasSuffix(r.URL.Path, "/status") && strings.Contains(r.URL.Path, "/tasks/") {
		write(map[string]any{"status": "stopped", "exitstatus": "OK"})
		return
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if r.URL.Path == "/api2/json/version" || r.URL.Path == "/api2/json/pools/ci" {
		write(map[string]string{"release": "8.2"})
		return
	}
	if r.URL.Path == "/api2/json/storage/fast" {
		write(map[string]any{"storage": "fast", "nodes": []string{"node1", "node2", "node3"}})
		return
	}
	if r.URL.Path == "/api2/json/cluster/resources" {
		resources := []map[string]any{}
		for id, vm := range m.vms {
			resources = append(resources, map[string]any{
				"type": "qemu", "vmid": id, "node": vm.Node, "name": vm.Name, "template": vm.Template,
				"pool": "ci", "tags": vm.Tags, "status": "running", "maxmem": 2 * 1024 * 1024 * 1024, "maxcpu": 2, "maxdisk": 10 * 1024 * 1024 * 1024,
			})
		}
		for _, node := range []string{"node1", "node2", "node3"} {
			resources = append(resources, map[string]any{"type": "storage", "node": node, "storage": "fast", "plugintype": "rbd", "shared": 1, "disk": 0, "maxdisk": 500 * 1024 * 1024 * 1024})
		}
		write(resources)
		return
	}
	if strings.HasSuffix(r.URL.Path, "/content") {
		if m.failInventory {
			w.WriteHeader(http.StatusForbidden)
			write(nil)
			return
		}
		volumes := []map[string]any{}
		for id, vm := range m.vms {
			volumes = append(volumes, map[string]any{"vmid": id, "volid": fmt.Sprintf("fast:vm-%d-disk-0", id), "parent": vm.Parent})
		}
		write(volumes)
		return
	}
	if strings.HasSuffix(r.URL.Path, "/status") {
		write(map[string]any{"status": "online", "cpu": 0, "cpuinfo": map[string]int{"cpus": 32}, "memory": map[string]int64{"total": 64 * 1024 * 1024 * 1024, "used": 0}})
		return
	}
	if len(parts) < 6 || parts[4] != "qemu" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	id, _ := strconv.Atoi(parts[5])
	vm, ok := m.vms[id]
	if !ok || vm.Node != parts[3] {
		w.WriteHeader(http.StatusNotFound)
		write(nil)
		return
	}
	if r.Method == http.MethodDelete {
		delete(m.vms, id)
		write("UPID:delete")
		return
	}
	_ = r.ParseForm()
	switch parts[len(parts)-1] {
	case "clone":
		if m.cloneEntered != nil {
			entered, release := m.cloneEntered, m.cloneRelease
			m.cloneEntered = nil
			close(entered)
			m.mu.Unlock()
			select {
			case <-release:
			case <-r.Context().Done():
				m.mu.Lock()
				return
			}
			m.mu.Lock()
		}
		newID, _ := strconv.Atoi(r.PostForm.Get("newid"))
		m.cloneFull[newID] = r.PostForm.Get("full")
		vm.Name, vm.Node = r.PostForm.Get("name"), r.PostForm.Get("target")
		vm.Template = 0
		m.vms[newID] = vm
		write("UPID:clone")
	case "config":
		if r.Method == http.MethodGet {
			write(map[string]any{"name": vm.Name, "pool": "ci", "template": vm.Template, "tags": vm.Tags, "description": vm.Description, "bootdisk": vm.Device, vm.Device: fmt.Sprintf("fast:vm-%d-disk-0,size=10G", id)})
			return
		}
		vm.Tags, vm.Description = r.PostForm.Get("tags"), r.PostForm.Get("description")
		m.vms[id] = vm
		write("UPID:config")
	case "template":
		if m.convertEntered != nil {
			entered, release := m.convertEntered, m.convertRelease
			m.convertEntered = nil
			close(entered)
			m.mu.Unlock()
			select {
			case <-release:
			case <-r.Context().Done():
				m.mu.Lock()
				return
			}
			m.mu.Lock()
		}
		if m.failConvert || m.failConvertNode == vm.Node {
			w.WriteHeader(http.StatusInternalServerError)
			write(nil)
			return
		}
		vm.Template = 1
		m.vms[id] = vm
		write("UPID:template")
	case "current":
		write(map[string]string{"status": "stopped"})
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func newRefreshGroup(t *testing.T) (*Group, *refreshAPI) {
	t.Helper()
	api := &refreshAPI{cloneFull: make(map[int]string), vms: map[int]refreshVM{
		9000: {Node: "node1", Name: "gold", Device: "scsi0", Template: 1, Description: "template-version=1"},
		410000: {Node: "node2", Name: "runner-template-node2-9000", Device: "scsi0", Template: 1,
			Tags: "managed-by-fleeting-plugin-proxmox;managed-role-template-stage", Description: "source-template-version=1"},
	}}
	server := httptest.NewServer(http.HandlerFunc(api.handler))
	t.Cleanup(server.Close)
	client, err := proxmoxclient.New(proxmoxclient.Config{BaseURL: server.URL})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	g := New(client, hclog.NewNullLogger(), Config{
		Pool: "ci", Nodes: []string{"node2"}, TemplateVMIDs: []int{9000}, TemplateStageMode: "required",
		TemplateVMIDMin: 410000, TemplateVMIDMax: 410003, TemplateNamePrefix: "runner-template",
		NamePrefix: "runner", VMIDMin: 5000, VMIDMax: 5010, NetworkMode: "dhcp", CloneMode: "full",
		TaskPollInterval: time.Millisecond, CloneTimeout: time.Second, ShutdownTimeout: time.Second,
		ManagedTemplateTags: []string{"managed-by-fleeting-plugin-proxmox", "managed-role-template-stage"},
		Scheduler:           scheduler.New("balanced"), MemoryAllocationLimitPercent: 100, CPUAllocationLimitPercent: 100,
	}, nil, limiter.New(1), limiter.New(1), limiter.New(1), nil)
	t.Cleanup(func() { require.NoError(t, g.Shutdown(context.Background())) })
	require.NoError(t, g.Init(context.Background()))
	return g, api
}

func (m *refreshAPI) updateSource() {
	m.mu.Lock()
	defer m.mu.Unlock()
	vm := m.vms[9000]
	vm.Description, vm.Device = "template-version=2", "virtio0"
	m.vms[9000] = vm
}

func TestTemplateRefreshKeepsPlannedSourceUntilProvisioningFinishes(t *testing.T) {
	g, api := newRefreshGroup(t)
	plans, err := g.planIncrease(context.Background(), 1, "old")
	require.NoError(t, err)
	require.Equal(t, 410000, plans[0].TemplateVMID)
	api.updateSource()
	require.NoError(t, g.refreshTemplates(context.Background()))
	require.Equal(t, 410001, g.templatesByNode["node2"].Resource.VMID)
	require.Equal(t, "scsi0", plans[0].DiskDevice)
	api.mu.Lock()
	_, retained := api.vms[410000]
	api.mu.Unlock()
	require.True(t, retained)
	newPlans, err := g.planIncrease(context.Background(), 1, "new")
	require.NoError(t, err)
	require.Equal(t, 410001, newPlans[0].TemplateVMID)
	require.Equal(t, "virtio0", newPlans[0].DiskDevice)
	g.releasePendingPlan(plans[0])
	g.releasePendingPlan(newPlans[0])
	require.NoError(t, g.cleanupRetiredTemplates(context.Background(), nil))
	api.mu.Lock()
	defer api.mu.Unlock()
	require.NotContains(t, api.vms, 410000)
}

func TestPreparedTemplateTopologyRequiresExplicitActivation(t *testing.T) {
	g, api := newRefreshGroup(t)
	api.updateSource()
	topology, err := g.prepareTemplateTopology(context.Background())
	require.NoError(t, err)
	require.Equal(t, 410000, g.templatesByNode["node2"].Resource.VMID)
	require.Equal(t, 410001, topology.templates["node2"].Resource.VMID)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, g.activateTemplateTopology(ctx, topology, "template-stage"), context.Canceled)
	require.Equal(t, 410000, g.templatesByNode["node2"].Resource.VMID)
	require.NoError(t, g.activateTemplateTopology(context.Background(), topology, "template-stage"))
	require.Equal(t, 410001, g.templatesByNode["node2"].Resource.VMID)
}

func TestTemplateRefreshRetainsLinkedParentAndRetriesInventoryFailure(t *testing.T) {
	g, api := newRefreshGroup(t)
	api.mu.Lock()
	api.vms[5000] = refreshVM{Node: "node2", Name: "consumer", Device: "scsi0", Parent: "fast:vm-410000-disk-0"}
	api.mu.Unlock()
	api.updateSource()
	require.NoError(t, g.refreshTemplates(context.Background()))
	api.mu.Lock()
	_, retained := api.vms[410000]
	api.failInventory = true
	delete(api.vms, 5000)
	api.mu.Unlock()
	require.True(t, retained)
	require.Error(t, g.cleanupRetiredTemplates(context.Background(), nil))
	api.mu.Lock()
	_, retained = api.vms[410000]
	api.failInventory = false
	api.mu.Unlock()
	require.True(t, retained)
	require.NoError(t, g.refreshTemplates(context.Background()))
	api.mu.Lock()
	defer api.mu.Unlock()
	require.NotContains(t, api.vms, 410000)
}

func TestTemplateRefreshPreparationFailureKeepsOldGeneration(t *testing.T) {
	g, api := newRefreshGroup(t)
	api.updateSource()
	api.mu.Lock()
	api.failConvert = true
	api.mu.Unlock()
	require.Error(t, g.refreshTemplates(context.Background()))
	require.Equal(t, 410000, g.templatesByNode["node2"].Resource.VMID)
	api.mu.Lock()
	require.Contains(t, api.vms, 410000)
	require.NotContains(t, api.vms, 410001)
	api.failConvert = false
	api.mu.Unlock()
	require.NoError(t, g.refreshTemplates(context.Background()))
	require.Equal(t, 410001, g.templatesByNode["node2"].Resource.VMID)
}

func TestTemplateRefreshCapacityFailureKeepsOldGeneration(t *testing.T) {
	g, api := newRefreshGroup(t)
	g.cfg.TemplateVMIDMax = 410000
	api.updateSource()
	require.ErrorContains(t, g.refreshTemplates(context.Background()), "no free VMID")
	require.Equal(t, 410000, g.templatesByNode["node2"].Resource.VMID)
	api.mu.Lock()
	defer api.mu.Unlock()
	require.Contains(t, api.vms, 410000)
}

func TestTemplateRefreshPreparesWithoutBlockingPlanning(t *testing.T) {
	g, api := newRefreshGroup(t)
	api.updateSource()
	entered, release := make(chan struct{}), make(chan struct{})
	api.mu.Lock()
	api.cloneEntered, api.cloneRelease = entered, release
	api.mu.Unlock()
	defer close(release)
	done := make(chan error, 1)
	go func() { done <- g.refreshTemplates(g.runCtx) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("staging did not start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	plans, err := g.planIncrease(ctx, 1, "during-refresh")
	require.NoError(t, err)
	require.Equal(t, 410000, plans[0].TemplateVMID)
	// Cancellation must stop a refresh in progress and leave the old generation usable.
	g.cancelRun()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("refresh did not stop")
	}
	g.releasePendingPlan(plans[0])
	require.Equal(t, 410000, g.templatesByNode["node2"].Resource.VMID)
}

func TestTemplateRefreshRespectsDrain(t *testing.T) {
	g, api := newRefreshGroup(t)
	api.updateSource()
	g.placement.Enable()
	g.placement.Apply(metrics.DrainState{Nodes: []metrics.NodeRef{{Cluster: "", Node: "node2"}}}, "")
	require.ErrorIs(t, g.refreshTemplates(context.Background()), metrics.ErrPlacementPaused)
	require.Equal(t, 410000, g.templatesByNode["node2"].Resource.VMID)
}

func TestTemplateRefreshPublishesAllNodesTogetherAndReusesPreparedTemplates(t *testing.T) {
	g, api := newRefreshGroup(t)
	g.cfg.Nodes = []string{"node2", "node3"}
	g.cfg.TemplateVMIDMax = 410005
	require.NoError(t, g.refreshTemplates(context.Background()))
	oldNode3 := g.templatesByNode["node3"].Resource.VMID
	api.updateSource()
	api.mu.Lock()
	api.failConvertNode = "node3"
	api.mu.Unlock()
	require.Error(t, g.refreshTemplates(context.Background()))
	require.Equal(t, 410000, g.templatesByNode["node2"].Resource.VMID)
	require.Equal(t, oldNode3, g.templatesByNode["node3"].Resource.VMID)
	api.mu.Lock()
	prepared, ok := api.vms[410002]
	api.failConvertNode = ""
	api.mu.Unlock()
	require.True(t, ok)
	require.Equal(t, 1, prepared.Template)
	require.NoError(t, g.refreshTemplates(context.Background()))
	require.Equal(t, 410002, g.templatesByNode["node2"].Resource.VMID)
	require.NotEqual(t, oldNode3, g.templatesByNode["node3"].Resource.VMID)
	api.mu.Lock()
	defer api.mu.Unlock()
	require.NotContains(t, api.vms, 410000)
	require.NotContains(t, api.vms, oldNode3)
}

func TestTemplateRefreshRefusesSourceVersionChangedDuringStaging(t *testing.T) {
	g, api := newRefreshGroup(t)
	api.updateSource()
	entered, release := make(chan struct{}), make(chan struct{})
	api.mu.Lock()
	api.cloneEntered, api.cloneRelease = entered, release
	api.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- g.refreshTemplates(g.runCtx) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("staging did not start")
	}
	api.mu.Lock()
	vm := api.vms[9000]
	vm.Description = "template-version=3"
	api.vms[9000] = vm
	api.mu.Unlock()
	close(release)
	require.ErrorContains(t, <-done, "version changed while staging")
	require.Equal(t, 410000, g.templatesByNode["node2"].Resource.VMID)
	require.NoError(t, g.refreshTemplates(context.Background()))
	api.mu.Lock()
	defer api.mu.Unlock()
	active := api.vms[g.templatesByNode["node2"].Resource.VMID]
	require.Contains(t, active.Description, "source-template-version=3")
}

func TestTemplateRefreshBackgroundTickAndShutdown(t *testing.T) {
	g, api := newRefreshGroup(t)
	api.updateSource()
	ticks := make(chan time.Time)
	g.templateWg.Add(1)
	go func() {
		defer g.templateWg.Done()
		g.runTemplateRefresh(ticks)
	}()
	ticks <- time.Now()
	require.Eventually(t, func() bool {
		g.templateMu.RLock()
		defer g.templateMu.RUnlock()
		return g.templatesByNode["node2"].Resource.VMID != 410000
	}, time.Second, time.Millisecond)
	require.Eventually(t, func() bool {
		api.mu.Lock()
		defer api.mu.Unlock()
		_, exists := api.vms[410000]
		return !exists
	}, time.Second, time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, g.Shutdown(ctx))
	api.mu.Lock()
	defer api.mu.Unlock()
	require.NotContains(t, api.vms, 410000)
}

func TestTemplateRefreshReclaimsUnusedGenerationBeforeAllocating(t *testing.T) {
	g, api := newRefreshGroup(t)
	g.cfg.TemplateVMIDMax = 410001
	api.mu.Lock()
	api.vms[5000] = refreshVM{Node: "node2", Name: "consumer", Device: "scsi0", Parent: "fast:vm-410000-disk-0"}
	api.mu.Unlock()
	api.updateSource()
	require.NoError(t, g.refreshTemplates(context.Background()))
	require.Equal(t, 410001, g.templatesByNode["node2"].Resource.VMID)
	api.mu.Lock()
	delete(api.vms, 5000)
	vm := api.vms[9000]
	vm.Description = "template-version=3"
	api.vms[9000] = vm
	api.mu.Unlock()
	require.NoError(t, g.refreshTemplates(context.Background()))
	require.Equal(t, 410000, g.templatesByNode["node2"].Resource.VMID)
}

func TestTemplateRefreshRestartSelectsMatchingGeneration(t *testing.T) {
	g, api := newRefreshGroup(t)
	api.mu.Lock()
	api.vms[5000] = refreshVM{Node: "node2", Name: "consumer", Device: "scsi0", Parent: "fast:vm-410000-disk-0"}
	api.mu.Unlock()
	api.updateSource()
	require.NoError(t, g.refreshTemplates(context.Background()))
	require.NoError(t, g.Shutdown(context.Background()))
	restarted := New(g.client, g.log, g.cfg, nil, limiter.New(1), limiter.New(1), limiter.New(1), nil)
	t.Cleanup(func() { require.NoError(t, restarted.Shutdown(context.Background())) })
	require.NoError(t, restarted.Init(context.Background()))
	require.Equal(t, 410001, restarted.templatesByNode["node2"].Resource.VMID)
	api.mu.Lock()
	defer api.mu.Unlock()
	require.Contains(t, api.vms, 410000, "a linked clone must retain its base across a restart")
}

func TestTemplateRefreshStagesIndependentCopyOnSourceNode(t *testing.T) {
	g, api := newRefreshGroup(t)
	g.cfg.Nodes = []string{"node1", "node2"}
	g.cfg.TemplateVMIDMax = 410005
	require.NoError(t, g.refreshTemplates(context.Background()))
	local := g.templatesByNode["node1"].Resource.VMID
	require.NotEqual(t, 9000, local)
	api.mu.Lock()
	require.Equal(t, "1", api.cloneFull[local], "versioned staged templates must not depend on gold template disks")
	api.mu.Unlock()
	api.updateSource()
	require.NoError(t, g.refreshTemplates(context.Background()))
	require.NotEqual(t, local, g.templatesByNode["node1"].Resource.VMID)
	require.NotEqual(t, 9000, g.templatesByNode["node1"].Resource.VMID)
}

func TestTemplateRefreshDrainTracksStagingWithoutBlockingAcknowledgement(t *testing.T) {
	g, api := newRefreshGroup(t)
	g.placement.Enable()
	g.placement.Apply(metrics.DrainState{}, "")
	api.updateSource()
	entered, release := make(chan struct{}), make(chan struct{})
	releaseStage := sync.OnceFunc(func() { close(release) })
	defer releaseStage()
	api.mu.Lock()
	api.convertEntered, api.convertRelease = entered, release
	api.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- g.refreshTemplates(g.runCtx) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("staging did not reach conversion")
	}
	drained := make(chan struct{})
	go func() {
		g.placement.Apply(metrics.DrainState{Nodes: []metrics.NodeRef{{Node: "node2"}}}, "")
		close(drained)
	}()
	select {
	case <-drained:
	case <-time.After(time.Second):
		t.Fatal("staging blocked drain acknowledgement")
	}
	snapshot, err := g.MetricsSnapshot(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, snapshot.NodePending["node2"], "drain must not report EMPTY while staging is active")
	releaseStage()
	require.NoError(t, <-done)
	snapshot, err = g.MetricsSnapshot(context.Background())
	require.NoError(t, err)
	require.Zero(t, snapshot.NodePending["node2"])
}

type refreshProblemReporter struct {
	events chan metrics.ProblemEvent
}

func (r *refreshProblemReporter) ReportProblem(event metrics.ProblemEvent) {
	r.events <- event
}

func TestTemplateRefreshReportsFailureAndRecovery(t *testing.T) {
	g, api := newRefreshGroup(t)
	events := make(chan metrics.ProblemEvent, 2)
	g.problems = &refreshProblemReporter{events: events}
	api.updateSource()
	api.mu.Lock()
	api.failConvert = true
	api.mu.Unlock()
	ticks := make(chan time.Time)
	g.templateWg.Add(1)
	go func() {
		defer g.templateWg.Done()
		g.runTemplateRefresh(ticks)
	}()
	ticks <- time.Now()
	select {
	case event := <-events:
		require.Equal(t, "template_refresh_failed", event.Code)
		require.Equal(t, metrics.ProblemActive, event.State)
	case <-time.After(time.Second):
		t.Fatal("refresh failure was not reported")
	}
	api.mu.Lock()
	api.failConvert = false
	api.mu.Unlock()
	ticks <- time.Now()
	select {
	case event := <-events:
		require.Equal(t, metrics.ProblemResolved, event.State)
	case <-time.After(time.Second):
		t.Fatal("refresh recovery was not reported")
	}
}
