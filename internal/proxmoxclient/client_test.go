package proxmoxclient

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestClientAcceptsCertificateForAllowedServerName(t *testing.T) {
	cert, caFile := newTestServerCertificate(t, "pve01.example.test")
	server := newTestTLSServer(t, cert)
	defer server.Close()

	client, err := New(Config{
		BaseURL:            server.URL,
		TokenID:            "user@pam!token",
		TokenSecret:        "secret",
		TLSCAFile:          caFile,
		AllowedServerNames: []string{"pve01.example.test"},
	})
	require.NoError(t, err)

	version, err := client.GetVersion(context.Background())
	require.NoError(t, err)
	require.Equal(t, "8.2", version.Release)
}

func TestClientStillRequiresTrustedCertificateForAllowedServerName(t *testing.T) {
	cert, _ := newTestServerCertificate(t, "pve01.example.test")
	server := newTestTLSServer(t, cert)
	defer server.Close()

	client, err := New(Config{
		BaseURL:            server.URL,
		TokenID:            "user@pam!token",
		TokenSecret:        "secret",
		AllowedServerNames: []string{"pve01.example.test"},
	})
	require.NoError(t, err)

	_, err = client.GetVersion(context.Background())
	require.ErrorContains(t, err, "certificate signed by unknown authority")
}

func TestClientRejectsCertificateOutsideAPIHostAndAllowedServerNames(t *testing.T) {
	cert, caFile := newTestServerCertificate(t, "pve01.example.test")
	server := newTestTLSServer(t, cert)
	defer server.Close()

	client, err := New(Config{
		BaseURL:            server.URL,
		TokenID:            "user@pam!token",
		TokenSecret:        "secret",
		TLSCAFile:          caFile,
		AllowedServerNames: []string{"pve02.example.test"},
	})
	require.NoError(t, err)

	_, err = client.GetVersion(context.Background())
	require.ErrorContains(t, err, "certificate is not valid for api_url host or configured server names")
}

func TestClientWithoutAllowedServerNamesRejectsOtherHost(t *testing.T) {
	cert, caFile := newTestServerCertificate(t, "pve01.example.test")
	server := newTestTLSServer(t, cert)
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, TLSCAFile: caFile})
	require.NoError(t, err)
	_, err = client.GetVersion(context.Background())
	require.ErrorContains(t, err, "certificate")
	require.ErrorContains(t, err, "127.0.0.1")
}

func TestTLSAllowedServerNamesIncludeAPIHost(t *testing.T) {
	require.Equal(t, []string{"api.example.test", "pve01"}, tlsAllowedServerNames(
		"api.example.test", []string{" pve01 ", "", "api.example.test", "pve01"},
	))
}

func TestSetVMConfigBalloon(t *testing.T) {
	minimum := int64(2048)
	for _, tc := range []struct {
		name string
		min  *int64
		want string
	}{
		{"omitted", nil, ""},
		{"disabled", new(int64), "0"},
		{"minimum", &minimum, "2048"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				require.NoError(t, r.ParseForm())
				require.Equal(t, tc.min != nil, r.PostForm.Has("balloon"))
				require.Equal(t, tc.want, r.PostForm.Get("balloon"))
				require.Equal(t, "4096", r.PostForm.Get("memory"))
				_, _ = w.Write([]byte(`{"data":"UPID:config"}`))
			}))
			defer server.Close()
			client, err := New(Config{BaseURL: server.URL})
			require.NoError(t, err)
			defer client.Close()
			_, err = client.SetVMConfig(context.Background(), "node1", 100, SetConfigRequest{MemoryMB: 4096, MinMemoryMB: tc.min})
			require.NoError(t, err)
		})
	}
}

func TestSetVMConfigNetworkBridge(t *testing.T) {
	for _, tc := range []struct {
		name, bridge, net0, want, wantError string
		getStatus                           int
	}{
		{name: "omitted", net0: "virtio=02:00:00:00:00:01,bridge=vmbr0"},
		{name: "replace", bridge: "vmbr1", net0: "virtio=02:00:00:00:00:01,bridge=vmbr0,tag=42,firewall=1,queues=4,rate=10,link_down=0", want: "virtio=02:00:00:00:00:01,bridge=vmbr1,tag=42,firewall=1,queues=4,rate=10,link_down=0"},
		{name: "append", bridge: "vnet1", net0: "e1000=02:00:00:00:00:02,firewall=1", want: "e1000=02:00:00:00:00:02,firewall=1,bridge=vnet1"},
		{name: "missing device", bridge: "vmbr1", wantError: "has no net0 device"},
		{name: "read failure", bridge: "vmbr1", getStatus: 503, wantError: "read net0 of node1/100"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gets, posts int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				require.Equal(t, "/api2/json/nodes/node1/qemu/100/config", r.URL.Path)
				if r.Method == http.MethodGet {
					gets++
					if tc.getStatus != 0 {
						w.WriteHeader(tc.getStatus)
					}
					require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": map[string]string{"net0": tc.net0}}))
					return
				}
				require.Equal(t, http.MethodPost, r.Method)
				posts++
				require.NoError(t, r.ParseForm())
				require.Equal(t, tc.bridge != "", r.PostForm.Has("net0"))
				require.Equal(t, tc.want, r.PostForm.Get("net0"))
				require.False(t, r.PostForm.Has("net1"))
				_, _ = w.Write([]byte(`{"data":"UPID:config"}`))
			}))
			defer server.Close()
			client, err := New(Config{BaseURL: server.URL})
			require.NoError(t, err)
			defer client.Close()
			_, err = client.SetVMConfig(context.Background(), "node1", 100, SetConfigRequest{NetworkBridge: tc.bridge})
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.Zero(t, posts)
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, posts)
			}
			if tc.bridge == "" {
				require.Zero(t, gets, "default behavior must not add a config read")
			} else {
				require.Equal(t, 1, gets)
			}
		})
	}
}

func TestListStorageVolumesIncludesLinkedParent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/api2/json/nodes/node1/storage/fast/content", r.URL.Path)
		require.Equal(t, "images", r.URL.Query().Get("content"))
		_, _ = w.Write([]byte(`{"data":[{"volid":"fast:base-100-disk-0","vmid":100},{"volid":"fast:vm-101-disk-0","vmid":101,"parent":"fast:base-100-disk-0"}]}`))
	}))
	defer server.Close()
	client, err := New(Config{BaseURL: server.URL})
	require.NoError(t, err)
	defer client.Close()
	volumes, err := client.ListStorageVolumes(context.Background(), "node1", "fast")
	require.NoError(t, err)
	require.Len(t, volumes, 2)
	require.Equal(t, 100, volumes[0].VMID)
	require.Equal(t, volumes[0].VolID, volumes[1].Parent)
}

func TestDecodeResponseIncludesProxmoxStatusMessage(t *testing.T) {
	resp := &http.Response{
		StatusCode: http.StatusInternalServerError,
		Status:     "500 storage 'ceph-vm' does not support linked clones",
		Body:       io.NopCloser(strings.NewReader(`{"data":null}`)),
	}

	err := decodeResponse(resp, nil)
	require.ErrorContains(t, err, "status=500")
	require.ErrorContains(t, err, `status_message="storage 'ceph-vm' does not support linked clones"`)
	require.ErrorContains(t, err, `body={"data":null}`)
}

func TestDeleteVMDestroysUnreferencedDisks(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, http.MethodDelete, r.Method)
		require.Equal(t, "/api2/json/nodes/node1/qemu/5000", r.URL.Path)
		require.Equal(t, "1", r.URL.Query().Get("purge"))
		require.Equal(t, "1", r.URL.Query().Get("destroy-unreferenced-disks"))
		w.Header().Set("Content-Type", "application/json")
		_, err := w.Write([]byte(`{"data":"UPID:delete"}`))
		require.NoError(t, err)
	}))
	defer server.Close()

	client, err := New(Config{
		BaseURL:     server.URL,
		TokenID:     "user@pam!token",
		TokenSecret: "secret",
	})
	require.NoError(t, err)

	upid, err := client.DeleteVM(context.Background(), "node1", 5000)
	require.NoError(t, err)
	require.Equal(t, "UPID:delete", upid)
}

func TestClusterResourceAcceptsQuotedNumbers(t *testing.T) {
	var resource ClusterResource
	err := json.Unmarshal([]byte(`{
		"id": "qemu/5000",
		"type": "qemu",
		"node": "pve01",
		"vmid": "5000",
		"template": "1",
		"shared": "0",
		"disk": "1073741824",
		"maxmem": "4294967296",
		"maxdisk": "21474836480",
		"maxcpu": "2",
		"cpu": "0.125"
	}`), &resource)
	require.NoError(t, err)

	require.Equal(t, 5000, resource.VMID)
	require.Equal(t, 1, resource.Template)
	require.Equal(t, 0, resource.Shared)
	require.Equal(t, int64(1073741824), resource.Disk)
	require.Equal(t, int64(4294967296), resource.MaxMem)
	require.Equal(t, int64(21474836480), resource.MaxDisk)
	require.Equal(t, 2.0, resource.MaxCPU)
	require.Equal(t, 0.125, resource.CPU)
}

func TestVMConfigCapturesNumberedDiskDevices(t *testing.T) {
	var config VMConfig
	err := json.Unmarshal([]byte(`{
		"bootdisk": "scsi0",
		"scsi0": "nvme2:vm-21001-cloudinit,media=cdrom",
		"scsi1": "nvme2:vm-21001-disk-0,size=64G",
		"virtio0": "nvme2:vm-21001-disk-1,size=32G"
	}`), &config)
	require.NoError(t, err)

	require.Equal(t, "nvme2:vm-21001-disk-0,size=64G", config.DiskValue("scsi1"))
	require.Equal(t, []string{"scsi0", "scsi1", "virtio0"}, config.DiskDeviceNames())
}

func newTestTLSServer(t *testing.T, cert tls.Certificate) *httptest.Server {
	t.Helper()

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/api2/json/version", r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		_, err := w.Write([]byte(`{"data":{"release":"8.2"}}`))
		require.NoError(t, err)
	}))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	server.StartTLS()
	return server
}

func newTestServerCertificate(t *testing.T, dnsName string) (tls.Certificate, string) {
	t.Helper()

	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	require.NoError(t, err)

	template := x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName: dnsName,
		},
		DNSNames:              []string{dnsName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}

	certDER, err := x509.CreateCertificate(rand.Reader, &template, &template, &privateKey.PublicKey, privateKey)
	require.NoError(t, err)

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(privateKey)})

	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)

	caFile := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caFile, certPEM, 0o600))

	return cert, caFile
}
