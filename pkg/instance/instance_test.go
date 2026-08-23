package instance

import (
	"context"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/kube-vip/kube-vip/pkg/arp"
	"github.com/kube-vip/kube-vip/pkg/kubevip"
	"github.com/kube-vip/kube-vip/pkg/networkinterface"
	"github.com/kube-vip/kube-vip/pkg/route"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestUIDUsesImmutableServiceUID(t *testing.T) {
	serviceUID := types.UID("original-service")
	instance := &Instance{
		ServiceUID: serviceUID,
		ServiceSnapshot: &v1.Service{ObjectMeta: metav1.ObjectMeta{
			UID: types.UID("replacement-service"),
		}},
	}

	if got := instance.UID(); got != serviceUID {
		t.Fatalf("UID() = %q, want %q", got, serviceUID)
	}

	instance.ServiceUID = ""
	if got := instance.UID(); got != "" {
		t.Fatalf("UID() without ServiceUID = %q, want empty UID", got)
	}
}

func TestCleanupStateIsImmutable(t *testing.T) {
	original := &v1.Service{ObjectMeta: metav1.ObjectMeta{
		Name: "service", Namespace: "default", Annotations: map[string]string{kubevip.ServiceLease: "shared"},
	}, Spec: v1.ServiceSpec{LoadBalancerIP: "192.0.2.10", ExternalTrafficPolicy: v1.ServiceExternalTrafficPolicyTypeCluster}}
	immutableInfo := serviceCleanupInfo(original)
	instance := &Instance{
		ServiceSnapshot:  original,
		ServiceAddresses: []string{"192.0.2.10"},
		cleanupInfo:      &immutableInfo,
	}
	instance.ServiceSnapshot = &v1.Service{ObjectMeta: metav1.ObjectMeta{Name: "changed"}}

	cleanupInfo, ok := instance.CleanupInfo()
	if !ok || cleanupInfo.Namespace != "default" || cleanupInfo.Name != "service" || cleanupInfo.Lease != "shared" ||
		cleanupInfo.ExternalTrafficPolicy != v1.ServiceExternalTrafficPolicyTypeCluster {
		t.Fatalf("CleanupInfo() = %+v, %t, want creation-time Service policy", cleanupInfo, ok)
	}
}

func TestTransferLinkAttachmentOwnershipConcurrent(t *testing.T) {
	target := &Instance{IsVLAN: true, VLANInterface: "eth0.42"}
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			if !transferLinkAttachmentOwnership("eth0.42", []*Instance{target}, true) {
				t.Error("transferLinkAttachmentOwnership() did not find target")
			}
		})
	}
	wg.Wait()
	if !target.vlanOwned.Load() {
		t.Fatal("target did not receive VLAN ownership")
	}
}

func TestFetchServiceAddresses_PrecedenceAndOrdering(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		annotations map[string]string
		status      []v1.LoadBalancerIngress
		specIP      string
		wantIPs     []string
		wantHosts   []string
	}{
		{
			name: "annotation wins and preserves dual-stack IP order",
			annotations: map[string]string{
				kubevip.LoadbalancerIPAnnotation: " 192.0.2.10, 2001:0db8::10, vip.example",
			},
			status: []v1.LoadBalancerIngress{
				{IP: "192.0.2.20"},
			},
			specIP:    "192.0.2.30",
			wantIPs:   []string{"192.0.2.10", "2001:db8::10"},
			wantHosts: []string{"vip.example"},
		},
		{
			name: "status hostname takes precedence over legacy spec address",
			status: []v1.LoadBalancerIngress{
				{Hostname: "status.example"},
			},
			specIP:    "192.0.2.30",
			wantIPs:   []string{},
			wantHosts: []string{"status.example"},
		},
		{
			name: "status preserves dual-stack ingress ordering",
			status: []v1.LoadBalancerIngress{
				{IP: "192.0.2.20"},
				{IP: "2001:db8::20"},
				{Hostname: "status.example"},
			},
			wantIPs:   []string{"192.0.2.20", "2001:db8::20"},
			wantHosts: []string{"status.example"},
		},
		{
			name:      "legacy spec address is the final fallback",
			specIP:    "192.0.2.30",
			wantIPs:   []string{"192.0.2.30"},
			wantHosts: []string{},
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			svc := &v1.Service{
				ObjectMeta: metav1.ObjectMeta{Annotations: tc.annotations},
				Spec: v1.ServiceSpec{
					LoadBalancerIP: tc.specIP,
				},
				Status: v1.ServiceStatus{
					LoadBalancer: v1.LoadBalancerStatus{Ingress: tc.status},
				},
			}

			gotIPs, gotHosts := FetchServiceAddresses(svc)
			if !reflect.DeepEqual(gotIPs, tc.wantIPs) {
				t.Fatalf("addresses = %#v, want %#v", gotIPs, tc.wantIPs)
			}
			if !reflect.DeepEqual(gotHosts, tc.wantHosts) {
				t.Fatalf("hostnames = %#v, want %#v", gotHosts, tc.wantHosts)
			}
		})
	}
}

func TestNewInstance_SetsDualStackFlagsFromServiceSpec(t *testing.T) {
	requireLinuxNetlink(t)

	tests := []struct {
		name            string
		families        []v1.IPFamily
		policy          v1.IPFamilyPolicy
		wantDualStack   bool
		wantRequireDual bool
	}{
		{
			name:            "require dual stack",
			families:        []v1.IPFamily{v1.IPv4Protocol, v1.IPv6Protocol},
			policy:          v1.IPFamilyPolicyRequireDualStack,
			wantDualStack:   true,
			wantRequireDual: true,
		},
		{
			name:            "prefer dual stack",
			families:        []v1.IPFamily{v1.IPv4Protocol, v1.IPv6Protocol},
			policy:          v1.IPFamilyPolicyPreferDualStack,
			wantDualStack:   true,
			wantRequireDual: false,
		},
		{
			name:            "single stack",
			families:        []v1.IPFamily{v1.IPv4Protocol},
			policy:          v1.IPFamilyPolicySingleStack,
			wantDualStack:   false,
			wantRequireDual: false,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			policy := tc.policy
			svc := &v1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						kubevip.LoadbalancerIPAnnotation: "192.0.2.10",
					},
				},
				Spec: v1.ServiceSpec{
					IPFamilies:     tc.families,
					IPFamilyPolicy: &policy,
				},
			}
			cfg := &kubevip.Config{Interface: "lo"}

			got, err := NewInstance(context.Background(), svc, cfg, networkinterface.NewManager(), nil, nil, nil, &sync.WaitGroup{})
			if err != nil {
				t.Fatalf("NewInstance: %v", err)
			}
			if len(got.VIPConfigs) != 1 {
				t.Fatalf("VIP config count = %d, want 1", len(got.VIPConfigs))
			}
			if got.VIPConfigs[0].IsDualStack != tc.wantDualStack {
				t.Errorf("IsDualStack = %t, want %t", got.VIPConfigs[0].IsDualStack, tc.wantDualStack)
			}
			if got.VIPConfigs[0].RequireDualStack != tc.wantRequireDual {
				t.Errorf("RequireDualStack = %t, want %t", got.VIPConfigs[0].RequireDualStack, tc.wantRequireDual)
			}
		})
	}
}

func TestNewInstance_RejectsDHCPWithMoreThanTwoAddresses(t *testing.T) {
	requireLinuxNetlink(t)

	svc := &v1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Annotations: map[string]string{
				kubevip.LoadbalancerIPAnnotation: "0.0.0.0, ::, 192.0.2.10",
			},
		},
	}
	_, err := NewInstance(context.Background(), svc, &kubevip.Config{Interface: "lo"},
		networkinterface.NewManager(), nil, nil, nil, &sync.WaitGroup{})
	if err == nil {
		t.Fatal("expected DHCP address-count constraint error")
	}
	if !strings.Contains(err.Error(), "DHCP cannot be used if more than 2 addresses") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestAutoFindInterfaceAndSubnet_RequiresNetlinkFixture(t *testing.T) {
	t.Skip("autoFindInterface and autoFindSubnet call package-global netlink APIs; deterministic fixtures require an injectable netlink seam and belong in Linux integration/e2e coverage")
}

func requireLinuxNetlink(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("NewInstance reaches package-global netlink APIs; these tests require Linux netlink state")
	}
}

func TestNewInstanceDHCPVendorClass(t *testing.T) {
	for _, test := range []struct {
		name        string
		vendorClass string
		wantErr     bool
	}{
		{name: "not annotated"},
		{name: "annotated", vendorClass: "kube-vip"},
		{name: "longest vendor class", vendorClass: strings.Repeat("a", 255)},
		{name: "vendor class too long", vendorClass: strings.Repeat("a", 256), wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := &kubevip.Config{Interface: "lo", VIPSubnet: "32", EnableBGP: true}
			annotations := map[string]string{kubevip.LoadbalancerIPAnnotation: "192.0.2.10"}
			if test.vendorClass != "" {
				annotations[kubevip.DHCPVendorClass] = test.vendorClass
			}
			svc := &v1.Service{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "default", Annotations: annotations}}

			instance, err := NewInstance(context.Background(), svc, config,
				networkinterface.NewManager(), arp.NewManager(config), route.NewManager(), nil, &sync.WaitGroup{})
			if test.wantErr {
				if err == nil || !strings.Contains(err.Error(), kubevip.DHCPVendorClass) {
					t.Fatalf("NewInstance() error = %v, want an error about %q", err, kubevip.DHCPVendorClass)
				}
				return
			}
			if err != nil {
				t.Fatalf("NewInstance() error = %v", err)
			}
			if instance.dhcpVendorClass != test.vendorClass {
				t.Fatalf("dhcpVendorClass = %q, want %q", instance.dhcpVendorClass, test.vendorClass)
			}
		})
	}
}

func TestNewInstanceDHCPVendorClassEnterpriseNumber(t *testing.T) {
	for _, test := range []struct {
		name             string
		vendorClass      string
		enterpriseNumber string
		want             uint32
		wantErr          bool
	}{
		{name: "not annotated", vendorClass: "kube-vip"},
		{name: "annotated", vendorClass: "kube-vip", enterpriseNumber: "32473", want: 32473},
		{name: "largest enterprise number", vendorClass: "kube-vip", enterpriseNumber: "4294967295", want: 4294967295},
		{name: "reserved enterprise number", vendorClass: "kube-vip", enterpriseNumber: "0", wantErr: true},
		{name: "enterprise number too large", vendorClass: "kube-vip", enterpriseNumber: "4294967296", wantErr: true},
		{name: "enterprise number not a number", vendorClass: "kube-vip", enterpriseNumber: "kube-vip", wantErr: true},
		{name: "enterprise number without vendor class", enterpriseNumber: "32473", wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := &kubevip.Config{Interface: "lo", VIPSubnet: "32", EnableBGP: true}
			annotations := map[string]string{kubevip.LoadbalancerIPAnnotation: "192.0.2.10"}
			if test.vendorClass != "" {
				annotations[kubevip.DHCPVendorClass] = test.vendorClass
			}
			if test.enterpriseNumber != "" {
				annotations[kubevip.DHCPVendorClassEnterpriseNumber] = test.enterpriseNumber
			}
			svc := &v1.Service{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "default", Annotations: annotations}}

			instance, err := NewInstance(context.Background(), svc, config,
				networkinterface.NewManager(), arp.NewManager(config), route.NewManager(), nil, &sync.WaitGroup{})
			if test.wantErr {
				if err == nil || !strings.Contains(err.Error(), kubevip.DHCPVendorClassEnterpriseNumber) {
					t.Fatalf("NewInstance() error = %v, want an error about %q", err, kubevip.DHCPVendorClassEnterpriseNumber)
				}
				return
			}
			if err != nil {
				t.Fatalf("NewInstance() error = %v", err)
			}
			if instance.dhcpEnterpriseNum != test.want {
				t.Fatalf("dhcpEnterpriseNum = %d, want %d", instance.dhcpEnterpriseNum, test.want)
			}
		})
	}
}

func TestFetchServiceAddressesSkipsEmptyAnnotationEntries(t *testing.T) {
	tests := []struct {
		name          string
		annotation    string
		wantAddresses []string
		wantHostnames []string
	}{
		{
			name:          "trailing comma",
			annotation:    "192.168.1.10,",
			wantAddresses: []string{"192.168.1.10"},
		},
		{
			name:          "empty entry between addresses",
			annotation:    "192.168.1.10, ,fd00::10",
			wantAddresses: []string{"192.168.1.10", "fd00::10"},
		},
		{
			name:          "hostname with trailing comma",
			annotation:    "vip.example.com,",
			wantHostnames: []string{"vip.example.com"},
		},
		{
			name:       "empty annotation",
			annotation: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := &v1.Service{ObjectMeta: metav1.ObjectMeta{
				Annotations: map[string]string{kubevip.LoadbalancerIPAnnotation: tt.annotation},
			}}

			addresses, hostnames := FetchServiceAddresses(svc)
			if !slices.Equal(addresses, tt.wantAddresses) {
				t.Errorf("addresses = %q, want %q", addresses, tt.wantAddresses)
			}
			if !slices.Equal(hostnames, tt.wantHostnames) {
				t.Errorf("hostnames = %q, want %q", hostnames, tt.wantHostnames)
			}
		})
	}
}
