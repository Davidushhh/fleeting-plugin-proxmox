package instancegroup

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gitlab.com/gitlab-org/fleeting/plugins/proxmox/internal/proxmoxclient"
)

func TestDiscoverIPAddressIgnoresContainerInterfaces(t *testing.T) {
	for _, name := range []string{"docker0", "br-a123456789bc", "veth123abc"} {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				require.Equal(t, "/api2/json/nodes/node1/qemu/1000/agent/network-get-interfaces", r.URL.Path)
				interfaces := []proxmoxclient.AgentInterface{
					{Name: name, IPAddresses: []proxmoxclient.AgentIPAddress{{IPType: "ipv4", IPAddress: "172.17.0.1"}}},
					{Name: "eth0", IPAddresses: []proxmoxclient.AgentIPAddress{{IPType: "ipv6", IPAddress: "fe80::1"}}},
				}
				if calls.Add(1) >= 2 {
					interfaces[1].IPAddresses = append(interfaces[1].IPAddresses, proxmoxclient.AgentIPAddress{IPType: "ipv4", IPAddress: "172.20.1.10"})
				}
				require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"result": interfaces}}))
			}))
			defer server.Close()
			g := rollbackTestGroup(t, server.URL)
			defer g.client.Close()
			ip, err := g.discoverIPAddress(context.Background(), "node1", 1000, netip.Addr{}, time.Second)
			require.NoError(t, err)
			require.Equal(t, netip.MustParseAddr("172.20.1.10"), ip)
			require.GreaterOrEqual(t, calls.Load(), int32(2), "wait for DHCP instead of accepting the container IP")
		})
	}
}

func TestDiscoverIPAddressWithOnlyContainerAddressesTimesOut(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":{"result":[{"name":"docker0","ip-addresses":[{"ip-address-type":"ipv4","ip-address":"172.17.0.1"}]}]}}`))
	}))
	defer server.Close()
	g := rollbackTestGroup(t, server.URL)
	defer g.client.Close()
	ip, err := g.discoverIPAddress(context.Background(), "node1", 1000, netip.Addr{}, 30*time.Millisecond)
	require.Error(t, err)
	require.False(t, ip.IsValid())
}

func TestContainerInterfacePatternDoesNotExcludeNormalInterfaces(t *testing.T) {
	for _, name := range []string{"eth0", "ens18", "Ethernet", "br-lan", "br0", "docker-uplink"} {
		require.False(t, containerInterfacePattern.MatchString(name), name)
	}
}
