package k8s

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/rest"
)

//"192.168.0.174:6443"

// func Test_findAddressFromRemoteCert(t *testing.T) {
// 	type args struct {
// 		address string
// 	}
// 	tests := []struct {
// 		name    string
// 		args    args
// 		want    []net.IP
// 		wantErr bool
// 	}{
// 		{
// 			name:    "test server",
// 			args:    args{address: "192.168.0.174:6443"},
// 			want:    []net.IP{net.IPv4(10, 96, 0, 1), net.IPv4(192, 168, 0, 174)},
// 			wantErr: false,
// 		},
// 	}
// 	for _, tt := range tests {
// 		t.Run(tt.name, func(t *testing.T) {
// 			got, err := findAddressFromRemoteCert(tt.args.address)
// 			if (err != nil) != tt.wantErr {
// 				t.Errorf("findAddressFromRemoteCert() error = %v, wantErr %v", err, tt.wantErr)
// 				return
// 			}
// 			if !reflect.DeepEqual(got, tt.want) {
// 				t.Errorf("findAddressFromRemoteCert() = %v, want %v", got, tt.want)
// 			}
// 		})
// 	}
// }

// //findAddressFromRemoteCert() =
// //[10.96.0.1 192.168.0.174]
// //[10.96.0.1 192.168.0.174]

// func Test_findWorkingKubernetesAddress(t *testing.T) {
// 	type args struct {
// 		configPath string
// 		inCluster  bool
// 	}
// 	tests := []struct {
// 		name    string
// 		args    args
// 		want    *kubernetes.Clientset
// 		wantErr bool
// 	}{
// 		{
// 			name: "test",
// 			args: args{
// 				configPath: "/home/dan/super-admin.conf",
// 				inCluster:  false,
// 			},
// 			wantErr: false,
// 		},
// 	}
// 	for _, tt := range tests {
// 		t.Run(tt.name, func(t *testing.T) {
// 			_, err := FindWorkingKubernetesAddress(tt.args.configPath, tt.args.inCluster)
// 			if (err != nil) != tt.wantErr {
// 				t.Errorf("findWorkingKubernetesAddress() error = %v, wantErr %v", err, tt.wantErr)
// 				return
// 			}

// 		})
// 	}
// }

func TestFindWorkingKubernetesAddressReturnsConfigError(t *testing.T) {
	// client-go replaces an empty kubeconfig with the in-cluster config when
	// the test runs in a pod (for example in CI), which hides the kubeconfig
	// error. Clear the service host so that fallback is not possible.
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")

	// The test server's certificate lists 127.0.0.1 and ::1.
	server := httptest.NewTLSServer(http.NotFoundHandler())
	defer server.Close()

	// An empty kubeconfig cannot be turned into a REST config.
	configPath := filepath.Join(t.TempDir(), "admin.conf")
	if err := os.WriteFile(configPath, nil, 0600); err != nil {
		t.Fatal(err)
	}

	var config *rest.Config
	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("findWorkingKubernetesAddress panicked: %v", r)
			}
		}()
		config, err = findWorkingKubernetesAddress(server.Listener.Addr().String(), configPath, false)
	}()
	if err == nil || config != nil {
		t.Fatalf("findWorkingKubernetesAddress() = %v, %v, want an error", config, err)
	}
	// One kubeconfig error is recorded for every address in the certificate.
	want := len(server.Certificate().IPAddresses)
	if got := strings.Count(err.Error(), "failed to build config from file '"+configPath+"'"); got != want {
		t.Fatalf("error %q includes the kubeconfig error %d times, want %d", err, got, want)
	}
}

func TestRestConfigUsesExplicitKubeconfig(t *testing.T) {
	path := writeTestKubeconfig(t)
	timeout := 2 * time.Second

	config, err := restConfig(path, false, timeout)
	if err != nil {
		t.Fatalf("restConfig() error = %v", err)
	}
	if config.Host != "https://127.0.0.1:6443" {
		t.Errorf("restConfig() host = %q, want kubeconfig server", config.Host)
	}
	if config.QPS != 100 {
		t.Errorf("restConfig() QPS = %v, want 100", config.QPS)
	}
	if config.Burst != 250 {
		t.Errorf("restConfig() burst = %d, want 250", config.Burst)
	}
	if config.Timeout != timeout {
		t.Errorf("restConfig() timeout = %v, want %v", config.Timeout, timeout)
	}
}

func TestNewRestConfigHostnameOverride(t *testing.T) {
	path := writeTestKubeconfig(t)
	override := "https://api.example.test:6443"

	config, err := NewRestConfig(path, false, override)
	if err != nil {
		t.Fatalf("NewRestConfig() error = %v", err)
	}
	if config.Host != override {
		t.Errorf("NewRestConfig() host = %q, want %q", config.Host, override)
	}
}

func TestRestConfigPathFallbacks(t *testing.T) {
	validPath := writeTestKubeconfig(t)
	missingPath := filepath.Join(t.TempDir(), "missing-kubeconfig")

	tests := []struct {
		name       string
		path       string
		inCluster  bool
		wantErr    bool
		errContain string
	}{
		{name: "explicit temporary file", path: validPath},
		{name: "missing explicit file", path: missingPath, wantErr: true, errContain: "failed to build config from file"},
		{name: "no path outside cluster", wantErr: true, errContain: "path to KubeConfig not specified"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := restConfig(tt.path, tt.inCluster, time.Second)
			if (err != nil) != tt.wantErr {
				t.Fatalf("restConfig() error = %v, wantErr %v", err, tt.wantErr)
			}
			if err != nil && tt.errContain != "" && !strings.Contains(err.Error(), tt.errContain) {
				t.Errorf("restConfig() error = %q, want substring %q", err, tt.errContain)
			}
		})
	}
}

func writeTestKubeconfig(t *testing.T) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "config")
	data := []byte(`apiVersion: v1
kind: Config
clusters:
- name: test
  cluster:
    server: https://127.0.0.1:6443
users:
- name: test
  user:
    token: test-token
contexts:
- name: test
  context:
    cluster: test
    user: test
current-context: test
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("writing temporary kubeconfig: %v", err)
	}
	return path
}
