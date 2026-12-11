package proxmox

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/stretchr/testify/require"

	"gitlab.com/gitlab-org/fleeting/fleeting/provider"
	"gitlab.com/gitlab-org/fleeting/plugins/proxmox/internal/metrics"
	"gitlab.com/gitlab-org/fleeting/plugins/proxmox/internal/state"
)

type mockVM struct {
	Node        string
	VMID        int
	Name        string
	Pool        string
	Storage     string
	Tags        string
	Description string
	Status      string
	Template    int
	IPConfig    string
	Net0        string
	DHCPIP      string
	BootDisk    string
	DiskDef     string
	MemoryMB    int64
	MinMemoryMB int64
	CPUCores    int
	DiskMB      int64
}

type mockProxmox struct {
	mu                       sync.Mutex
	template                 mockVM
	vms                      map[int]mockVM
	taskNode                 map[string]string
	cloneDelay               time.Duration
	failClone                bool
	cloneCollisionVMIDs      map[int]bool
	cloneAttempts            map[int]int
	failMigrate              bool
	failConvert              bool
	failLinkedCloneOnStorage map[string]bool
	downNodes                map[string]bool
	rootFSUsed               int64
	rootFSTotal              int64
	storages                 []map[string]any
	storageCfgs              map[string]map[string]any
}

func (m *mockProxmox) snapshotVMs() map[int]mockVM {
	m.mu.Lock()
	defer m.mu.Unlock()
	return maps.Clone(m.vms)
}

func newMockProxmox() *mockProxmox {
	return &mockProxmox{
		template: mockVM{
			Node:     "node1",
			VMID:     9000,
			Name:     "runner-template",
			Status:   "stopped",
			BootDisk: "scsi0",
			DiskDef:  "ceph-vm:vm-9000-disk-0,size=10G",
			MemoryMB: 2048,
			CPUCores: 2,
			DiskMB:   10 * 1024,
		},
		vms:                      map[int]mockVM{},
		taskNode:                 map[string]string{},
		cloneCollisionVMIDs:      map[int]bool{},
		cloneAttempts:            map[int]int{},
		failLinkedCloneOnStorage: map[string]bool{},
		downNodes:                map[string]bool{},
		rootFSUsed:               int64(50 * 1024 * 1024 * 1024),
		rootFSTotal:              int64(500 * 1024 * 1024 * 1024),
		storages: []map[string]any{
			{
				"type":       "storage",
				"node":       "node1",
				"storage":    "local-lvm",
				"plugintype": "lvm",
				"disk":       int64(300 * 1024 * 1024 * 1024),
				"maxdisk":    int64(500 * 1024 * 1024 * 1024),
				"shared":     0,
			},
			{
				"type":       "storage",
				"node":       "node1",
				"storage":    "ceph-vm",
				"plugintype": "rbd",
				"disk":       int64(100 * 1024 * 1024 * 1024),
				"maxdisk":    int64(500 * 1024 * 1024 * 1024),
				"shared":     1,
			},
		},
		storageCfgs: map[string]map[string]any{
			"local-lvm": {
				"storage": "local-lvm",
				"nodes":   []string{"node1"},
			},
			"ceph-vm": {
				"storage": "ceph-vm",
				"nodes":   []string{"node1"},
			},
		},
	}
}

func TestIncreaseIgnoresNonPositiveDelta(t *testing.T) {
	t.Parallel()

	group := &InstanceGroup{}

	count, err := group.Increase(context.Background(), 0)
	require.NoError(t, err)
	require.Zero(t, count)

	count, err = group.Increase(context.Background(), -1)
	require.NoError(t, err)
	require.Zero(t, count)
}

func TestCanceledInitDoesNotReportProblem(t *testing.T) {
	t.Parallel()
	socketPath := filepath.Join(t.TempDir(), "metrics.sock")
	listener, err := net.Listen("unix", socketPath)
	require.NoError(t, err)
	defer listener.Close()
	group := &InstanceGroup{metricsReporter: metrics.NewReporter(metrics.ReporterConfig{SocketPath: socketPath, Identity: metrics.Identity{Cluster: "lab", Pool: "ci", Group: "runner"}})}
	canceled := fmt.Errorf("verify pool: %w", &url.Error{Op: "Get", URL: "https://pve.example:8006/api2/json/pools/ci", Err: context.Canceled})
	_, err = group.failInit(canceled)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, group.metricsReporter)
	require.NoError(t, listener.(*net.UnixListener).SetDeadline(time.Now().Add(50*time.Millisecond)))
	conn, err := listener.Accept()
	if conn != nil {
		_ = conn.Close()
	}
	require.Error(t, err, "canceled initialization must not publish init_failed or reporter_offline")
}

func TestConfigValidationFailureReportsInitProblem(t *testing.T) {
	t.Parallel()

	socketPath := filepath.Join(t.TempDir(), "metrics.sock")
	listener, err := net.Listen("unix", socketPath)
	require.NoError(t, err)
	defer listener.Close()

	group := &InstanceGroup{}
	group.APIURL = "https://pve.example:8006"
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node1"}
	group.NetworkMode = "dhcp"
	group.Scheduler = "invalid"
	group.MetricsSocket = socketPath

	_, err = group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.ErrorContains(t, err, "invalid scheduler")

	require.NoError(t, listener.(*net.UnixListener).SetDeadline(time.Now().Add(time.Second)))
	conn, err := listener.Accept()
	require.NoError(t, err)
	defer conn.Close()

	var snapshot metrics.Snapshot
	require.NoError(t, json.NewDecoder(conn).Decode(&snapshot))
	require.False(t, snapshot.Up)
	require.Len(t, snapshot.ProblemEvents, 1)
	require.Equal(t, "init_failed", snapshot.ProblemEvents[0].Code)
	require.Equal(t, metrics.ProblemActive, snapshot.ProblemEvents[0].State)
	require.Contains(t, snapshot.ProblemEvents[0].Message, "invalid scheduler")
}

func (m *mockProxmox) handler(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		write := func(data any) {
			require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": data}))
		}

		m.mu.Lock()
		defer m.mu.Unlock()

		switch {
		case r.URL.Path == "/api2/json/cluster/nextid":
			vmid, err := strconv.Atoi(r.URL.Query().Get("vmid"))
			require.NoError(t, err)
			if _, exists := m.vms[vmid]; exists || vmid == m.template.VMID {
				w.WriteHeader(http.StatusBadRequest)
				require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": nil, "errors": map[string]string{"vmid": fmt.Sprintf("VM %d already exists", vmid)}}))
			} else {
				write(strconv.Itoa(vmid))
			}
			return
		case r.URL.Path == "/api2/json/version":
			write(map[string]any{"release": "8.2"})
			return
		case r.URL.Path == "/api2/json/pools/ci":
			write(map[string]any{"poolid": "ci"})
			return
		case strings.Contains(r.URL.Path, "/storage/") && strings.HasSuffix(r.URL.Path, "/content"):
			volumes := []map[string]any{}
			for _, vm := range m.vms {
				volumes = append(volumes, map[string]any{"vmid": vm.VMID, "volid": strings.Split(vm.DiskDef, ",")[0]})
			}
			write(volumes)
			return
		case strings.HasPrefix(r.URL.Path, "/api2/json/storage/"):
			storage := path.Base(r.URL.Path)
			cfg, ok := m.storageCfgs[storage]
			require.True(t, ok, "unexpected storage config request for %s", storage)
			write(cfg)
			return
		case r.URL.Path == "/api2/json/cluster/resources":
			var out []map[string]any
			out = append(out, map[string]any{
				"type":     "qemu",
				"node":     m.template.Node,
				"vmid":     m.template.VMID,
				"name":     m.template.Name,
				"template": 1,
				"status":   m.template.Status,
				"maxmem":   m.template.MemoryMB * 1024 * 1024,
				"maxdisk":  m.template.DiskMB * 1024 * 1024,
				"maxcpu":   m.template.CPUCores,
			})
			out = append(out, m.storages...)
			for _, vm := range m.vms {
				out = append(out, map[string]any{
					"type":     "qemu",
					"node":     vm.Node,
					"vmid":     vm.VMID,
					"name":     vm.Name,
					"pool":     vm.Pool,
					"tags":     vm.Tags,
					"template": vm.Template,
					"status":   vm.Status,
					"maxmem":   vm.MemoryMB * 1024 * 1024,
					"maxdisk":  vm.DiskMB * 1024 * 1024,
					"maxcpu":   vm.CPUCores,
				})
			}
			write(out)
			return
		case r.URL.Path == "/api2/json/nodes/node1/status" || r.URL.Path == "/api2/json/nodes/node2/status":
			node := path.Base(path.Dir(r.URL.Path))
			if m.downNodes[node] {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"data":null,"message":"node unavailable"}`))
				return
			}
			write(map[string]any{
				"cpu": 0.1,
				"cpuinfo": map[string]any{
					"cpus": 16,
				},
				"memory": map[string]any{
					"used":  int64(4 * 1024 * 1024 * 1024),
					"total": int64(32 * 1024 * 1024 * 1024),
				},
				"rootfs": map[string]any{
					"used":  m.rootFSUsed,
					"total": m.rootFSTotal,
				},
			})
			return
		case r.Method == http.MethodPost && r.URL.Path == "/api2/json/nodes/node1/qemu/9000/clone":
			if m.cloneDelay > 0 {
				time.Sleep(m.cloneDelay)
			}
			require.NoError(t, r.ParseForm())
			vmid, err := strconv.Atoi(r.PostForm.Get("newid"))
			require.NoError(t, err)
			m.cloneAttempts[vmid]++
			if m.cloneCollisionVMIDs[vmid] {
				w.WriteHeader(http.StatusInternalServerError)
				write(fmt.Sprintf("clone failed: disk image '/mnt/pve/ceph-vm/images/%d/vm-%d-cloudinit.raw' already exists", vmid, vmid))
				return
			}
			if m.failClone {
				w.WriteHeader(http.StatusInternalServerError)
				write("clone failed")
				return
			}
			if m.failLinkedCloneOnStorage[r.PostForm.Get("storage")] && r.PostForm.Get("full") == "0" {
				w.WriteHeader(http.StatusInternalServerError)
				write("Linked clone feature is not supported")
				return
			}
			m.vms[vmid] = mockVM{
				Node:        r.PostForm.Get("target"),
				VMID:        vmid,
				Name:        r.PostForm.Get("name"),
				Pool:        r.PostForm.Get("pool"),
				Storage:     r.PostForm.Get("storage"),
				Status:      "stopped",
				DHCPIP:      fmt.Sprintf("10.10.30.%d", 100+(vmid%50)),
				BootDisk:    m.template.BootDisk,
				DiskDef:     m.template.DiskDef,
				MemoryMB:    m.template.MemoryMB,
				MinMemoryMB: m.template.MinMemoryMB,
				CPUCores:    m.template.CPUCores,
				DiskMB:      m.template.DiskMB,
				Net0:        m.template.Net0,
			}
			m.taskNode["UPID:clone"] = "node1"
			write("UPID:clone")
			return
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/api2/json/nodes/") && strings.Contains(r.URL.Path, "/qemu/") && strings.HasSuffix(r.URL.Path, "/migrate"):
			require.NoError(t, r.ParseForm())
			if m.failMigrate {
				w.WriteHeader(http.StatusInternalServerError)
				write("migrate failed")
				return
			}
			vmid := extractVMID(r.URL.Path)
			vm := m.vms[vmid]
			vm.Node = r.PostForm.Get("target")
			if storage := r.PostForm.Get("targetstorage"); storage != "" {
				vm.Storage = storage
				vm.DiskDef = fmt.Sprintf("%s:vm-%d-disk-0,size=%dM", storage, vmid, vm.DiskMB)
			}
			m.vms[vmid] = vm
			m.taskNode["UPID:migrate"] = path.Base(path.Dir(path.Dir(path.Dir(r.URL.Path))))
			write("UPID:migrate")
			return
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/api2/json/nodes/") && strings.Contains(r.URL.Path, "/qemu/") && strings.HasSuffix(r.URL.Path, "/config"):
			require.NoError(t, r.ParseForm())
			vmid := extractVMID(r.URL.Path)
			vm := m.vms[vmid]
			if value := r.PostForm.Get("pool"); value != "" {
				vm.Pool = value
			}
			vm.Tags = r.PostForm.Get("tags")
			vm.Description = r.PostForm.Get("description")
			vm.IPConfig = r.PostForm.Get("ipconfig0")
			if value := r.PostForm.Get("net0"); value != "" {
				vm.Net0 = value
			}
			if value := r.PostForm.Get("memory"); value != "" {
				parsed, parseErr := strconv.ParseInt(value, 10, 64)
				require.NoError(t, parseErr)
				vm.MemoryMB = parsed
			}
			if value := r.PostForm.Get("balloon"); value != "" {
				parsed, parseErr := strconv.ParseInt(value, 10, 64)
				require.NoError(t, parseErr)
				vm.MinMemoryMB = parsed
			}
			if value := r.PostForm.Get("cores"); value != "" {
				parsed, parseErr := strconv.Atoi(value)
				require.NoError(t, parseErr)
				vm.CPUCores = parsed
			}
			m.vms[vmid] = vm
			m.taskNode["UPID:config"] = "node1"
			write("UPID:config")
			return
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/api2/json/nodes/") && strings.Contains(r.URL.Path, "/qemu/") && strings.HasSuffix(r.URL.Path, "/resize"):
			require.NoError(t, r.ParseForm())
			vmid := extractVMID(r.URL.Path)
			vm := m.vms[vmid]
			require.Equal(t, vm.BootDisk, r.PostForm.Get("disk"))
			sizeValue := strings.TrimSuffix(r.PostForm.Get("size"), "M")
			parsed, parseErr := strconv.ParseInt(sizeValue, 10, 64)
			require.NoError(t, parseErr)
			vm.DiskMB = parsed
			vm.DiskDef = fmt.Sprintf("%s:vm-%d-disk-0,size=%dM", vm.Storage, vmid, vm.DiskMB)
			m.vms[vmid] = vm
			m.taskNode["UPID:resize"] = "node1"
			write("UPID:resize")
			return
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/api2/json/nodes/") && strings.Contains(r.URL.Path, "/qemu/") && strings.HasSuffix(r.URL.Path, "/status/start"):
			vmid := extractVMID(r.URL.Path)
			vm := m.vms[vmid]
			vm.Status = "running"
			m.vms[vmid] = vm
			m.taskNode["UPID:start"] = "node1"
			write("UPID:start")
			return
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/api2/json/nodes/") && strings.Contains(r.URL.Path, "/qemu/") && (strings.HasSuffix(r.URL.Path, "/status/stop") || strings.HasSuffix(r.URL.Path, "/status/shutdown")):
			vmid := extractVMID(r.URL.Path)
			operation := path.Base(r.URL.Path)
			if operation == "shutdown" {
				require.NoError(t, r.ParseForm())
				require.Equal(t, "15", r.PostForm.Get("timeout"))
				require.Equal(t, "0", r.PostForm.Get("forceStop"))
			}
			vm := m.vms[vmid]
			vm.Status = "stopped"
			m.vms[vmid] = vm
			m.taskNode["UPID:"+operation] = "node1"
			write("UPID:" + operation)
			return
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/api2/json/nodes/") && strings.Contains(r.URL.Path, "/qemu/") && strings.HasSuffix(r.URL.Path, "/template"):
			if m.failConvert {
				w.WriteHeader(http.StatusInternalServerError)
				write("convert failed")
				return
			}
			vmid := extractVMID(r.URL.Path)
			vm := m.vms[vmid]
			vm.Template = 1
			vm.Status = "stopped"
			m.vms[vmid] = vm
			m.taskNode["UPID:template"] = "node1"
			write("UPID:template")
			return
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api2/json/nodes/") && strings.Contains(r.URL.Path, "/qemu/"):
			vmid := extractVMID(r.URL.Path)
			delete(m.vms, vmid)
			m.taskNode["UPID:delete"] = "node1"
			write("UPID:delete")
			return
		case strings.HasPrefix(r.URL.Path, "/api2/json/nodes/") && strings.Contains(r.URL.Path, "/tasks/") && strings.HasSuffix(r.URL.Path, "/status"):
			write(map[string]any{"status": "stopped", "exitstatus": "OK"})
			return
		case strings.HasPrefix(r.URL.Path, "/api2/json/nodes/") && strings.Contains(r.URL.Path, "/qemu/") && strings.HasSuffix(r.URL.Path, "/config"):
			vmid := extractVMID(r.URL.Path)
			if vmid == m.template.VMID {
				write(map[string]any{
					"name":        m.template.Name,
					"pool":        m.template.Pool,
					"tags":        m.template.Tags,
					"description": m.template.Description,
					"bootdisk":    m.template.BootDisk,
					"scsi0":       m.template.DiskDef,
					"ipconfig0":   m.template.IPConfig,
					"template":    1,
				})
				return
			}
			vm := m.vms[vmid]
			write(map[string]any{
				"name":        vm.Name,
				"pool":        vm.Pool,
				"tags":        vm.Tags,
				"description": vm.Description,
				"ipconfig0":   vm.IPConfig,
				"net0":        vm.Net0,
				"bootdisk":    vm.BootDisk,
				"scsi0":       vm.DiskDef,
				"template":    vm.Template,
			})
			return
		case strings.HasPrefix(r.URL.Path, "/api2/json/nodes/") && strings.Contains(r.URL.Path, "/qemu/") && strings.HasSuffix(r.URL.Path, "/status/current"):
			vmid := extractVMID(r.URL.Path)
			vm := m.vms[vmid]
			write(map[string]any{"status": vm.Status, "qmpstatus": vm.Status})
			return
		case strings.HasPrefix(r.URL.Path, "/api2/json/nodes/") && strings.Contains(r.URL.Path, "/qemu/") && strings.HasSuffix(r.URL.Path, "/agent/network-get-interfaces"):
			vmid := extractVMID(r.URL.Path)
			vm := m.vms[vmid]
			ip := vm.DHCPIP
			if strings.HasPrefix(vm.IPConfig, "ip=") && vm.IPConfig != "ip=dhcp" {
				ip = strings.Split(strings.TrimPrefix(strings.Split(vm.IPConfig, ",")[0], "ip="), "/")[0]
			}
			write(map[string]any{
				"result": []map[string]any{
					{
						"name": "eth0",
						"ip-addresses": []map[string]any{
							{"ip-address": ip, "ip-address-type": "ipv4"},
						},
					},
				},
			})
			return
		}

		t.Fatalf("unexpected request %s %s", r.Method, r.URL.Path)
	})
}

func TestProviderLifecycle(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name            string
		networkMode     string
		wantIP          string
		minMemoryMB     *int64
		wantMinMemoryMB int64
		networkBridge   string
		stopVM          bool
	}{
		{name: "static", networkMode: "static", wantIP: "10.10.20.100", wantMinMemoryMB: 1024},
		{name: "dhcp", networkMode: "dhcp", wantIP: "10.10.30.100", wantMinMemoryMB: 1024},
		{name: "balloon minimum", networkMode: "dhcp", wantIP: "10.10.30.100", minMemoryMB: int64Ptr(2048), wantMinMemoryMB: 2048},
		{name: "balloon disabled", networkMode: "dhcp", wantIP: "10.10.30.100", minMemoryMB: int64Ptr(0), wantMinMemoryMB: 0},
		{name: "static bridge", networkMode: "static", wantIP: "10.10.20.100", wantMinMemoryMB: 1024, networkBridge: "vmbr1"},
		{name: "dhcp bridge", networkMode: "dhcp", wantIP: "10.10.30.100", wantMinMemoryMB: 1024, networkBridge: "vmbr1"},
		{name: "replace stopped static VM", networkMode: "static", wantIP: "10.10.20.100", wantMinMemoryMB: 1024, stopVM: true},
		{name: "replace stopped DHCP VM", networkMode: "dhcp", wantIP: "10.10.30.100", wantMinMemoryMB: 1024, stopVM: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mock := newMockProxmox()
			mock.template.MinMemoryMB = 1024
			mock.template.Net0 = "virtio=02:00:00:00:00:01,bridge=vmbr0,tag=42,firewall=1"
			server := httptest.NewServer(mock.handler(t))
			defer server.Close()

			group := &InstanceGroup{}
			group.APIURL = server.URL
			group.TokenID = "root@pam!runner"
			group.TokenSecret = "secret"
			group.ClusterName = "lab"
			group.Pool = "ci"
			group.TemplateVMIDs = []int{9000}
			group.TemplateStageMode = "off"
			group.NamePrefix = "runner"
			group.VMIDRange = "5000-5005"
			group.Nodes = LaxStringList{"node1"}
			group.NetworkMode = tc.networkMode
			group.NetworkBridge = tc.networkBridge
			group.StateFile = filepath.Join(t.TempDir(), "state.json")
			group.CIUser = "ubuntu"
			group.CloneMode = "full"
			group.TargetStorages = LaxStringList{"local-lvm", "ceph-vm"}
			group.VMMemoryMB = 4096
			group.VMMinMemoryMB = tc.minMemoryMB
			group.VMCPUCores = 4
			group.VMDiskMB = 20 * 1024
			if tc.networkMode == "static" {
				group.IPPoolNetwork = "10.10.20.0/24"
				group.IPPoolGateway = "10.10.20.1"
				group.IPPoolRanges = LaxStringList{"10.10.20.100-10.10.20.101"}
			}

			info, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
			require.NoError(t, err)
			require.Equal(t, "proxmox/lab/ci/runner", info.ID)
			defer func() {
				require.NoError(t, group.Shutdown(context.Background()))
			}()

			count, err := group.Increase(context.Background(), 1)
			require.NoError(t, err)
			require.Equal(t, 1, count)

			var ids []string
			require.Eventually(t, func() bool {
				ids = nil
				err = group.Update(context.Background(), func(instance string, state provider.State) {
					if state == provider.StateRunning {
						ids = append(ids, instance)
					}
				})
				require.NoError(t, err)
				return len(ids) == 1
			}, 2*time.Second, 25*time.Millisecond)

			connectInfo, err := group.ConnectInfo(context.Background(), ids[0])
			require.NoError(t, err)
			require.Equal(t, tc.wantIP, connectInfo.InternalAddr)
			require.Equal(t, "ubuntu", connectInfo.Username)
			vm := mock.snapshotVMs()[5000]
			require.Equal(t, "ceph-vm", vm.Storage)
			require.Equal(t, int64(4096), vm.MemoryMB)
			require.Equal(t, tc.wantMinMemoryMB, vm.MinMemoryMB)
			wantNet0 := mock.template.Net0
			if tc.networkBridge != "" {
				wantNet0 = strings.Replace(wantNet0, "bridge=vmbr0", "bridge="+tc.networkBridge, 1)
			}
			require.Equal(t, wantNet0, vm.Net0)
			require.Equal(t, 4, vm.CPUCores)
			require.Equal(t, int64(20*1024), vm.DiskMB)

			if tc.stopVM {
				mock.mu.Lock()
				stopped := mock.vms[5000]
				stopped.Status = "stopped"
				mock.vms[5000] = stopped
				mock.mu.Unlock()
				var removed []string
				require.NoError(t, group.Update(context.Background(), func(id string, state provider.State) {
					if state == provider.StateDeleted {
						removed = append(removed, id)
					}
				}))
				require.Equal(t, ids, removed)
				require.Empty(t, mock.snapshotVMs())
				count, err = group.Increase(context.Background(), 1)
				require.NoError(t, err)
				require.Equal(t, 1, count)
				require.Eventually(t, func() bool {
					ready := false
					err := group.Update(context.Background(), func(id string, state provider.State) {
						if id == ids[0] && state == provider.StateRunning {
							ready = true
						}
					})
					return err == nil && ready
				}, 2*time.Second, 25*time.Millisecond)
				replacement, err := group.ConnectInfo(context.Background(), ids[0])
				require.NoError(t, err)
				require.Equal(t, tc.wantIP, replacement.InternalAddr)
			}

			deleted, err := group.Decrease(context.Background(), ids)
			require.NoError(t, err)
			require.Equal(t, ids, deleted)
		})
	}
}

func TestCloneRollbackDoesNotDeleteForeignVM(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.failClone = true
	mock.vms[5000] = mockVM{
		Node:    "node1",
		VMID:    5000,
		Name:    "foreign-vm",
		Pool:    "foreign-pool",
		Status:  "running",
		DHCPIP:  "10.99.0.10",
		Storage: "ceph-vm",
	}

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "off"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node1"}
	group.NetworkMode = "dhcp"
	group.StateFile = filepath.Join(t.TempDir(), "state.json")

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, group.Shutdown(context.Background()))
	}()

	count, err := group.Increase(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, 1, count)

	require.Eventually(t, func() bool {
		_, exists := mock.snapshotVMs()[5001]
		return !exists
	}, 500*time.Millisecond, 25*time.Millisecond)

	foreign, ok := mock.snapshotVMs()[5000]
	require.True(t, ok)
	require.Equal(t, "foreign-vm", foreign.Name)
	require.Equal(t, "foreign-pool", foreign.Pool)
}

func TestInitDeletesPreexistingStoppedManagedInstances(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.vms[5000] = mockVM{
		Node:     "node1",
		VMID:     5000,
		Name:     "runner-5000",
		Pool:     "ci",
		Tags:     "managed-by-fleeting-plugin-proxmox;fleeting-group-runner",
		Status:   "stopped",
		Storage:  "ceph-vm",
		BootDisk: mock.template.BootDisk,
		DiskDef:  mock.template.DiskDef,
		MemoryMB: mock.template.MemoryMB,
		CPUCores: mock.template.CPUCores,
		DiskMB:   mock.template.DiskMB,
	}

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "off"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node1"}
	group.NetworkMode = "static"
	group.IPPoolNetwork = "10.10.20.0/24"
	group.IPPoolGateway = "10.10.20.1"
	group.IPPoolRanges = LaxStringList{"10.10.20.100-10.10.20.101"}
	group.StateFile = filepath.Join(t.TempDir(), "state.json")

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.NoError(t, err)
	require.Empty(t, mock.snapshotVMs())
	require.NoError(t, group.Shutdown(context.Background()))
}

func TestInitDeletesManagedInstancesOutsideStaticIPPool(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.vms[5000] = mockVM{
		Node:     "node1",
		VMID:     5000,
		Name:     "runner-5000",
		Pool:     "ci",
		Tags:     "managed-by-fleeting-plugin-proxmox;fleeting-group-runner",
		Status:   "running",
		Storage:  "ceph-vm",
		IPConfig: "ip=10.10.20.50/24,gw=10.10.20.1",
		BootDisk: mock.template.BootDisk,
		DiskDef:  mock.template.DiskDef,
		MemoryMB: mock.template.MemoryMB,
		CPUCores: mock.template.CPUCores,
		DiskMB:   mock.template.DiskMB,
	}
	mock.vms[5001] = mockVM{
		Node:     "node1",
		VMID:     5001,
		Name:     "runner-5001",
		Pool:     "ci",
		Tags:     "managed-by-fleeting-plugin-proxmox;fleeting-group-runner",
		Status:   "running",
		Storage:  "ceph-vm",
		IPConfig: "ip=10.10.20.100/24,gw=10.10.20.1",
		BootDisk: mock.template.BootDisk,
		DiskDef:  mock.template.DiskDef,
		MemoryMB: mock.template.MemoryMB,
		CPUCores: mock.template.CPUCores,
		DiskMB:   mock.template.DiskMB,
	}

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	stateFile := filepath.Join(t.TempDir(), "state.json")
	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "off"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node1"}
	group.NetworkMode = "static"
	group.IPPoolNetwork = "10.10.20.0/24"
	group.IPPoolGateway = "10.10.20.1"
	group.IPPoolRanges = LaxStringList{"10.10.20.100-10.10.20.101"}
	group.StateFile = stateFile

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.NoError(t, err)

	vms := mock.snapshotVMs()
	_, exists := vms[5000]
	require.False(t, exists)
	remaining, exists := vms[5001]
	require.True(t, exists)
	require.Equal(t, "running", remaining.Status)

	snapshot, err := state.NewFileStore(stateFile).Read(context.Background())
	require.NoError(t, err)
	require.NotContains(t, snapshot.Leases, "10.10.20.50")
	require.Equal(t, "node1/5001", snapshot.Leases["10.10.20.100"].Key)
	require.NoError(t, group.Shutdown(context.Background()))
}

func TestIncreaseReturnsAfterRequestsAreAccepted(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.cloneDelay = 300 * time.Millisecond

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "off"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node1"}
	group.NetworkMode = "dhcp"
	group.CloneMode = "full"
	group.TargetStorages = LaxStringList{"ceph-vm"}
	group.StateFile = filepath.Join(t.TempDir(), "state.json")

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, group.Shutdown(context.Background()))
	}()

	start := time.Now()
	count, err := group.Increase(context.Background(), 1)
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	require.Less(t, elapsed, 150*time.Millisecond)
}

func TestFailedAsyncProvisioningReportsDeletedAfterCreating(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.failClone = true

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "off"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node1"}
	group.NetworkMode = "dhcp"
	group.CloneMode = "full"
	group.TargetStorages = LaxStringList{"ceph-vm"}

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, group.Shutdown(context.Background()))
	}()

	count, err := group.Increase(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, 1, count)

	states := map[string]provider.State{}
	require.NoError(t, group.Update(context.Background(), func(instance string, state provider.State) {
		states[instance] = state
	}))
	require.Equal(t, provider.StateCreating, states["node1/5000"])

	require.Eventually(t, func() bool {
		states = map[string]provider.State{}
		err = group.Update(context.Background(), func(instance string, state provider.State) {
			states[instance] = state
		})
		require.NoError(t, err)
		return states["node1/5000"] == provider.StateDeleted
	}, 500*time.Millisecond, 25*time.Millisecond)
}

func TestCloneStorageCollisionQuarantinesPlacementAndUsesNextVMID(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.cloneCollisionVMIDs[5000] = true
	metricsSocket := filepath.Join(t.TempDir(), "metrics.sock")
	metricsListener, err := net.Listen("unix", metricsSocket)
	require.NoError(t, err)

	problemEvents := make(chan metrics.ProblemEvent, 10)
	controlReady := make(chan struct{}, 1)
	var metricsWorkers sync.WaitGroup
	metricsDone := make(chan struct{})
	go func() {
		defer close(metricsDone)
		for {
			conn, acceptErr := metricsListener.Accept()
			if acceptErr != nil {
				return
			}
			metricsWorkers.Add(1)
			go func() {
				defer metricsWorkers.Done()
				defer conn.Close()
				decoder := json.NewDecoder(conn)
				for {
					var snapshot metrics.Snapshot
					if err := decoder.Decode(&snapshot); err != nil {
						return
					}
					if snapshot.Type == "hello" {
						if err := json.NewEncoder(conn).Encode(map[string]any{"type": "state", "state": metrics.DrainState{Epoch: "test"}}); err != nil {
							return
						}
					}
					if snapshot.Type == "ack" {
						select {
						case controlReady <- struct{}{}:
						default:
						}
					}
					for _, event := range snapshot.ProblemEvents {
						select {
						case problemEvents <- event:
						default:
						}
					}
				}
			}()
		}
	}()
	defer func() {
		_ = metricsListener.Close()
		<-metricsDone
		metricsWorkers.Wait()
	}()

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "off"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node1"}
	group.NetworkMode = "dhcp"
	group.CloneMode = "full"
	group.TargetStorages = LaxStringList{"ceph-vm"}
	group.MetricsSocket = metricsSocket
	group.MetricsInterval = "10ms"

	_, err = group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, group.Shutdown(context.Background()))
	}()
	select {
	case <-controlReady:
	case <-time.After(time.Second):
		t.Fatal("control was not synchronized")
	}

	count, err := group.Increase(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, 1, count)

	require.Eventually(t, func() bool {
		states := map[string]provider.State{}
		err = group.Update(context.Background(), func(instance string, state provider.State) {
			states[instance] = state
		})
		require.NoError(t, err)
		return states["node1/5000"] == provider.StateDeleted
	}, 500*time.Millisecond, 25*time.Millisecond)

	count, err = group.Increase(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, 1, count)

	require.Eventually(t, func() bool {
		vm, ok := mock.snapshotVMs()[5001]
		return ok && vm.Status == "running"
	}, 2*time.Second, 25*time.Millisecond)

	mock.mu.Lock()
	require.Equal(t, 1, mock.cloneAttempts[5000])
	require.Equal(t, 1, mock.cloneAttempts[5001])
	mock.mu.Unlock()

	require.Eventually(t, func() bool {
		select {
		case event := <-problemEvents:
			return event.Code == "clone_volume_collision" &&
				event.State == metrics.ProblemActive &&
				event.Node == "node1" &&
				event.Storage == "ceph-vm"
		default:
			return false
		}
	}, time.Second, 10*time.Millisecond)
}

func TestTargetStoragePlacementIgnoresNodeRootFS(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.rootFSUsed = int64(499 * 1024 * 1024 * 1024)
	mock.rootFSTotal = int64(500 * 1024 * 1024 * 1024)

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "off"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node1"}
	group.NetworkMode = "dhcp"
	group.CloneMode = "full"
	group.TargetStorages = LaxStringList{"ceph-vm"}
	group.StateFile = filepath.Join(t.TempDir(), "state.json")

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, group.Shutdown(context.Background()))
	}()

	count, err := group.Increase(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	require.Eventually(t, func() bool {
		return mock.snapshotVMs()[5000].Storage == "ceph-vm"
	}, 500*time.Millisecond, 25*time.Millisecond)
}

func TestTargetStorageMustExistOnSelectedNode(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.storages = []map[string]any{
		{
			"type":    "storage",
			"node":    "node2",
			"storage": "ceph-vm",
			"disk":    int64(100 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  1,
		},
	}

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "off"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node1"}
	group.NetworkMode = "dhcp"
	group.CloneMode = "full"
	group.TargetStorages = LaxStringList{"ceph-vm"}
	group.StateFile = filepath.Join(t.TempDir(), "state.json")

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.NoError(t, err)

	_, err = group.Increase(context.Background(), 1)
	require.Error(t, err)
	require.Contains(t, err.Error(), "no eligible nodes satisfy configured placement constraints")
}

func TestInitFailsWhenNodeHasNoLocalTemplateAndNoSharedTargetStorage(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.template.DiskDef = "fast-local:vm-9000-disk-0,size=10G"
	mock.storages = []map[string]any{
		{
			"type":    "storage",
			"node":    "node1",
			"storage": "fast-local",
			"disk":    int64(50 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  0,
		},
		{
			"type":    "storage",
			"node":    "node2",
			"storage": "fast-local",
			"disk":    int64(50 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  0,
		},
	}
	mock.storageCfgs["fast-local"] = map[string]any{
		"storage": "fast-local",
		"nodes":   []string{"node1", "node2"},
	}

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "off"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node2"}
	group.NetworkMode = "dhcp"
	group.CloneMode = "full"
	group.TargetStorages = LaxStringList{"fast-local"}
	group.StateFile = filepath.Join(t.TempDir(), "state.json")

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "node node2 has no usable template")
}

func TestManagedTemplateStagingMigratesNonSharedCrossNodeSource(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.template.DiskDef = "fast-local:vm-9000-disk-0,size=10G"
	mock.storages = []map[string]any{
		{
			"type":    "storage",
			"node":    "node1",
			"storage": "fast-local",
			"disk":    int64(50 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  0,
		},
		{
			"type":    "storage",
			"node":    "node2",
			"storage": "fast-local",
			"disk":    int64(50 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  0,
		},
	}
	mock.storageCfgs["fast-local"] = map[string]any{
		"storage": "fast-local",
		"nodes":   []string{"node1", "node2"},
	}

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "required"
	group.TemplateVMIDRange = "510000-510010"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node2"}
	group.NetworkMode = "dhcp"
	group.CloneMode = "full"
	group.TargetStorages = LaxStringList{"fast-local"}
	group.StateFile = filepath.Join(t.TempDir(), "state.json")

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, group.Shutdown(context.Background()))
	}()

	vm, ok := mock.snapshotVMs()[510000]
	require.True(t, ok)
	require.Equal(t, "node2", vm.Node)
	require.Equal(t, "fast-local", vm.Storage)
	require.Equal(t, 1, vm.Template)
	require.Equal(t, "runner-template-node2-9000", vm.Name)
	require.Equal(t, "managed-by-fleeting-plugin-proxmox;managed-role-template-stage", vm.Tags)
	require.Equal(t, "Managed staged template for node node2 from source template 9000", vm.Description)
}

func TestManagedTemplateStagingCleansMigratedPartialOnConvertFailure(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.failConvert = true
	mock.template.DiskDef = "fast-local:vm-9000-disk-0,size=10G"
	mock.storages = []map[string]any{
		{
			"type":    "storage",
			"node":    "node1",
			"storage": "fast-local",
			"disk":    int64(50 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  0,
		},
		{
			"type":    "storage",
			"node":    "node2",
			"storage": "fast-local",
			"disk":    int64(50 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  0,
		},
	}
	mock.storageCfgs["fast-local"] = map[string]any{
		"storage": "fast-local",
		"nodes":   []string{"node1", "node2"},
	}

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "required"
	group.TemplateVMIDRange = "510000-510010"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node2"}
	group.NetworkMode = "dhcp"
	group.CloneMode = "full"
	group.TargetStorages = LaxStringList{"fast-local"}
	group.StateFile = filepath.Join(t.TempDir(), "state.json")

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "convert staged template node2/510000")
	require.NotContains(t, mock.snapshotVMs(), 510000)
}

func TestManagedTemplateStagingDeletesPreexistingPartialBeforeReuse(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.template.DiskDef = "fast-local:vm-9000-disk-0,size=10G"
	mock.storages = []map[string]any{
		{
			"type":    "storage",
			"node":    "node1",
			"storage": "fast-local",
			"disk":    int64(50 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  0,
		},
		{
			"type":    "storage",
			"node":    "node2",
			"storage": "fast-local",
			"disk":    int64(50 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  0,
		},
	}
	mock.storageCfgs["fast-local"] = map[string]any{
		"storage": "fast-local",
		"nodes":   []string{"node1", "node2"},
	}
	mock.vms[510000] = mockVM{
		Node:     "node1",
		VMID:     510000,
		Name:     "runner-template-node2-9000",
		Pool:     "ci",
		Storage:  "fast-local",
		Status:   "stopped",
		Template: 0,
		BootDisk: mock.template.BootDisk,
		DiskDef:  "fast-local:vm-510000-disk-0,size=10G",
		MemoryMB: mock.template.MemoryMB,
		CPUCores: mock.template.CPUCores,
		DiskMB:   mock.template.DiskMB,
	}

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "required"
	group.TemplateVMIDRange = "510000-510000"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node2"}
	group.NetworkMode = "dhcp"
	group.CloneMode = "full"
	group.TargetStorages = LaxStringList{"fast-local"}
	group.StateFile = filepath.Join(t.TempDir(), "state.json")

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, group.Shutdown(context.Background()))
	}()

	vm := mock.snapshotVMs()[510000]
	require.Equal(t, "node2", vm.Node)
	require.Equal(t, 1, vm.Template)
	require.Equal(t, "managed-by-fleeting-plugin-proxmox;managed-role-template-stage", vm.Tags)
}

func TestManagedTemplateStagingRejectsNonSharedSourceWithoutMatchingTargetStorage(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.template.DiskDef = "fast-local:vm-9000-disk-0,size=10G"
	mock.storages = []map[string]any{
		{
			"type":    "storage",
			"node":    "node1",
			"storage": "fast-local",
			"disk":    int64(50 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  0,
		},
		{
			"type":    "storage",
			"node":    "node2",
			"storage": "other-local",
			"disk":    int64(50 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  0,
		},
	}
	mock.storageCfgs["fast-local"] = map[string]any{
		"storage": "fast-local",
		"nodes":   []string{"node1"},
	}
	mock.storageCfgs["other-local"] = map[string]any{
		"storage": "other-local",
		"nodes":   []string{"node2"},
	}

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "required"
	group.TemplateVMIDRange = "510000-510010"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node2"}
	group.NetworkMode = "dhcp"
	group.CloneMode = "full"
	group.TargetStorages = LaxStringList{"other-local"}
	group.StateFile = filepath.Join(t.TempDir(), "state.json")

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "node node2 has no stageable template source")
	require.Contains(t, err.Error(), "cross-node staging requires shared template storage or matching target storage")
}

func TestSharedTemplateFallbackUsesFullCloneOnSharedTemplateStorage(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.storages = []map[string]any{
		{
			"type":    "storage",
			"node":    "node1",
			"storage": "ceph-vm",
			"disk":    int64(100 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  1,
		},
		{
			"type":    "storage",
			"node":    "node2",
			"storage": "ceph-vm",
			"disk":    int64(100 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  1,
		},
	}

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "off"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node2"}
	group.NetworkMode = "dhcp"
	group.CloneMode = "full"
	group.TargetStorages = LaxStringList{"ceph-vm"}
	group.StateFile = filepath.Join(t.TempDir(), "state.json")

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, group.Shutdown(context.Background()))
	}()

	count, err := group.Increase(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	require.Eventually(t, func() bool {
		vm, ok := mock.snapshotVMs()[5000]
		return ok && vm.Node == "node2" && vm.Storage == "ceph-vm"
	}, 500*time.Millisecond, 25*time.Millisecond)
}

func TestLinkedCloneModeFailsInitWithoutLocalTemplate(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.storages = []map[string]any{
		{
			"type":    "storage",
			"node":    "node1",
			"storage": "ceph-vm",
			"disk":    int64(100 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  1,
		},
		{
			"type":    "storage",
			"node":    "node2",
			"storage": "ceph-vm",
			"disk":    int64(100 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  1,
		},
	}

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "off"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node2"}
	group.NetworkMode = "dhcp"
	group.CloneMode = "linked"
	group.TargetStorages = LaxStringList{"ceph-vm"}
	group.StateFile = filepath.Join(t.TempDir(), "state.json")

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "clone_mode=linked requires a local template")
}

func TestManagedTemplateReplacementUsesNewVMID(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.template.Description = "template-version=2"
	mock.storages = []map[string]any{
		{
			"type":       "storage",
			"node":       "node1",
			"storage":    "ceph-vm",
			"plugintype": "rbd",
			"disk":       int64(100 * 1024 * 1024 * 1024),
			"maxdisk":    int64(500 * 1024 * 1024 * 1024),
			"shared":     1,
		},
		{
			"type":       "storage",
			"node":       "node2",
			"storage":    "ceph-vm",
			"plugintype": "rbd",
			"disk":       int64(100 * 1024 * 1024 * 1024),
			"maxdisk":    int64(500 * 1024 * 1024 * 1024),
			"shared":     1,
		},
	}
	mock.vms[510000] = mockVM{
		Node:        "node2",
		VMID:        510000,
		Name:        "runner-template-node2-9000",
		Pool:        "ci",
		Storage:     "ceph-vm",
		Tags:        "managed-by-fleeting-plugin-proxmox;managed-role-template-stage",
		Description: "source-template-version=1",
		Status:      "stopped",
		Template:    1,
		BootDisk:    mock.template.BootDisk,
		DiskDef:     "ceph-vm:vm-510000-disk-0,size=10G",
		MemoryMB:    mock.template.MemoryMB,
		CPUCores:    mock.template.CPUCores,
		DiskMB:      mock.template.DiskMB,
	}

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "required"
	group.TemplateVMIDRange = "510000-510001"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node2"}
	group.NetworkMode = "dhcp"
	group.CloneMode = "full"
	group.TargetStorages = LaxStringList{"ceph-vm"}

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, group.Shutdown(context.Background()))
	}()

	replacement := mock.snapshotVMs()[510001]
	require.NotContains(t, mock.snapshotVMs(), 510000)
	require.Equal(t, "runner-template-node2-9000", replacement.Name)
	require.Equal(t, 1, replacement.Template)
	require.Equal(t, "Managed staged template for node node2 from source template 9000\nsource-template-version=2", replacement.Description)
}

func TestAutoCloneModeFallsBackToFullForUnsupportedStoragePluginType(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.template = mockVM{
		Node:     "node1",
		VMID:     9000,
		Name:     "runner-template",
		Status:   "stopped",
		BootDisk: "virtio0",
		DiskDef:  "local-lvm:vm-9000-disk-0,size=10G",
		MemoryMB: 2048,
		CPUCores: 2,
		DiskMB:   10 * 1024,
	}
	mock.failLinkedCloneOnStorage["local-lvm"] = true

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000}
	group.TemplateStageMode = "off"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node1"}
	group.NetworkMode = "dhcp"
	group.CloneMode = "auto"
	group.TargetStorages = LaxStringList{"local-lvm"}
	group.StateFile = filepath.Join(t.TempDir(), "state.json")

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, group.Shutdown(context.Background()))
	}()

	count, err := group.Increase(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	require.Eventually(t, func() bool {
		return mock.snapshotVMs()[5000].Storage == "local-lvm"
	}, 500*time.Millisecond, 25*time.Millisecond)
}

func TestIncreaseSkipsUnavailableNodeAfterInit(t *testing.T) {
	t.Parallel()

	mock := newMockProxmox()
	mock.storages = []map[string]any{
		{
			"type":    "storage",
			"node":    "node1",
			"storage": "local-lvm",
			"disk":    int64(300 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  0,
		},
		{
			"type":    "storage",
			"node":    "node2",
			"storage": "local-lvm",
			"disk":    int64(300 * 1024 * 1024 * 1024),
			"maxdisk": int64(500 * 1024 * 1024 * 1024),
			"shared":  0,
		},
	}

	server := httptest.NewServer(mock.handler(t))
	defer server.Close()

	group := &InstanceGroup{}
	group.APIURL = server.URL
	group.TokenID = "root@pam!runner"
	group.TokenSecret = "secret"
	group.ClusterName = "lab"
	group.Pool = "ci"
	group.TemplateVMIDs = []int{9000, 9001}
	group.TemplateStageMode = "off"
	group.NamePrefix = "runner"
	group.VMIDRange = "5000-5005"
	group.Nodes = LaxStringList{"node1", "node2"}
	group.NetworkMode = "dhcp"
	group.CloneMode = "full"
	group.TargetStorages = LaxStringList{"local-lvm"}
	group.StateFile = filepath.Join(t.TempDir(), "state.json")

	mock.template = mockVM{
		Node:     "node1",
		VMID:     9000,
		Name:     "runner-template-node1",
		Status:   "stopped",
		BootDisk: "scsi0",
		DiskDef:  "local-lvm:vm-9000-disk-0,size=10G",
		MemoryMB: 2048,
		CPUCores: 2,
		DiskMB:   10 * 1024,
	}

	server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api2/json/cluster/resources" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{
						"type":     "qemu",
						"node":     "node1",
						"vmid":     9000,
						"name":     "runner-template-node1",
						"template": 1,
						"status":   "stopped",
						"maxmem":   int64(2048 * 1024 * 1024),
						"maxdisk":  int64(10 * 1024 * 1024 * 1024),
						"maxcpu":   2,
					},
					{
						"type":     "qemu",
						"node":     "node2",
						"vmid":     9001,
						"name":     "runner-template-node2",
						"template": 1,
						"status":   "stopped",
						"maxmem":   int64(2048 * 1024 * 1024),
						"maxdisk":  int64(10 * 1024 * 1024 * 1024),
						"maxcpu":   2,
					},
					{
						"type":    "storage",
						"node":    "node1",
						"storage": "local-lvm",
						"disk":    int64(300 * 1024 * 1024 * 1024),
						"maxdisk": int64(500 * 1024 * 1024 * 1024),
						"shared":  0,
					},
					{
						"type":    "storage",
						"node":    "node2",
						"storage": "local-lvm",
						"disk":    int64(300 * 1024 * 1024 * 1024),
						"maxdisk": int64(500 * 1024 * 1024 * 1024),
						"shared":  0,
					},
				},
			})
			return
		}
		if r.URL.Path == "/api2/json/nodes/node2/qemu/9001/config" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"name":      "runner-template-node2",
					"bootdisk":  "scsi0",
					"scsi0":     "local-lvm:vm-9001-disk-0,size=10G",
					"ipconfig0": "",
				},
			})
			return
		}
		mock.handler(t).ServeHTTP(w, r)
	})

	_, err := group.Init(context.Background(), hclog.NewNullLogger(), provider.Settings{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, group.Shutdown(context.Background()))
	}()

	mock.mu.Lock()
	mock.downNodes["node2"] = true
	mock.mu.Unlock()

	count, err := group.Increase(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	require.Eventually(t, func() bool {
		return mock.snapshotVMs()[5000].Node == "node1"
	}, 500*time.Millisecond, 25*time.Millisecond)
}

func extractVMID(path string) int {
	parts := strings.Split(path, "/")
	for i, part := range parts {
		if part != "qemu" || i+1 >= len(parts) {
			continue
		}
		vmid, err := strconv.Atoi(parts[i+1])
		if err == nil {
			return vmid
		}
	}
	panic(fmt.Sprintf("vmid not found in path %s", path))
}

func TestPrepareWinRMCredentialsUsesConfiguredPassword(t *testing.T) {
	group := &InstanceGroup{}
	group.settings.Password = "Configured.0aZ"

	password, err := group.prepareWinRMCredentials()

	require.NoError(t, err)
	require.Equal(t, "Configured.0aZ", password)
	require.Equal(t, "Configured.0aZ", group.settings.Password)
}

func TestPrepareWinRMCredentialsGeneratesPasswordWhenUnset(t *testing.T) {
	group := &InstanceGroup{}

	password, err := group.prepareWinRMCredentials()

	require.NoError(t, err)
	require.NotEmpty(t, password)
	require.Equal(t, password, group.settings.Password, "ConnectInfo must hand out the password set on the guest")
}
