// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package initializer_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/gardener/etcd-backup-restore/pkg/initializer"
	"github.com/gardener/etcd-backup-restore/pkg/initializer/validator"
	brtypes "github.com/gardener/etcd-backup-restore/pkg/types"
	"github.com/gardener/etcd-backup-restore/test/utils"

	"github.com/sirupsen/logrus"
	"go.etcd.io/etcd/server/v3/embed"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Initializing a member of a multi-node etcd cluster", func() {
	const (
		podNamespace   = "test-podnamespace"
		initialCluster = "etcd-test-0=http://etcd-test-0:2380,etcd-test-1=http://etcd-test-1:2380,etcd-test-2=http://etcd-test-2:2380"
	)

	var (
		logger  = logrus.New()
		created = time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	)

	newLease := func(name string, creationTime time.Time, holderIdentity *string) *coordinationv1.Lease {
		return &coordinationv1.Lease{
			TypeMeta:   metav1.TypeMeta{APIVersion: "coordination.k8s.io/v1", Kind: "Lease"},
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: podNamespace, CreationTimestamp: metav1.NewTime(creationTime)},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: holderIdentity},
		}
	}

	// startKubernetesAPI serves the given member leases and, for each of them, the pod of the member, which is not ready.
	startKubernetesAPI := func(leases ...*coordinationv1.Lease) {
		responses := map[string]any{
			"/api": metav1.APIVersions{Versions: []string{"v1"}},
			"/apis": metav1.APIGroupList{Groups: []metav1.APIGroup{{
				Name:     "coordination.k8s.io",
				Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "coordination.k8s.io/v1", Version: "v1"}},
			}}},
			"/api/v1": metav1.APIResourceList{
				GroupVersion: "v1",
				APIResources: []metav1.APIResource{{Name: "pods", SingularName: "pod", Kind: "Pod", Namespaced: true}},
			},
			"/apis/coordination.k8s.io/v1": metav1.APIResourceList{
				GroupVersion: "coordination.k8s.io/v1",
				APIResources: []metav1.APIResource{{Name: "leases", SingularName: "lease", Kind: "Lease", Namespaced: true}},
			},
		}
		for _, lease := range leases {
			pod := corev1.Pod{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
				ObjectMeta: metav1.ObjectMeta{Name: lease.Name, Namespace: podNamespace, CreationTimestamp: lease.CreationTimestamp},
				Status: corev1.PodStatus{Conditions: []corev1.PodCondition{
					{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(lease.CreationTimestamp.Add(2 * time.Second))},
					{Type: corev1.PodReady, Status: corev1.ConditionFalse},
				}},
			}
			responses["/api/v1/namespaces/"+podNamespace+"/pods/"+pod.Name] = pod
			responses["/apis/coordination.k8s.io/v1/namespaces/"+podNamespace+"/leases/"+lease.Name] = lease
		}

		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			response, ok := responses[req.URL.Path]
			if !ok {
				http.NotFound(rw, req)
				return
			}
			rw.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(rw).Encode(response)
		}))
		DeferCleanup(server.Close)

		kubeconfig := filepath.Join(GinkgoT().TempDir(), "kubeconfig")
		Expect(os.WriteFile(kubeconfig, []byte(`apiVersion: v1
kind: Config
clusters:
- name: test
  cluster:
    server: `+server.URL+`
contexts:
- name: test
  context:
    cluster: test
current-context: test
`), 0600)).To(Succeed())
		GinkgoT().Setenv("KUBECONFIG", kubeconfig)
	}

	startEtcd := func(name string) *embed.Etcd {
		etcd, err := utils.StartEmbeddedEtcd(context.Background(), GinkgoT().TempDir(), logger.WithField("suite", "initializer"), name, "")
		Expect(err).ShouldNot(HaveOccurred())
		DeferCleanup(func() {
			etcd.Server.Stop()
			etcd.Close()
		})
		return etcd
	}

	learnerPeerURLs := func(etcd *embed.Etcd) []string {
		var peerURLs []string
		for _, m := range etcd.Server.Cluster().Members() {
			if m.IsLearner {
				peerURLs = append(peerURLs, m.PeerURLs...)
			}
		}
		return peerURLs
	}

	initialize := func(dir, memberName, initialCluster string, serviceEndpoints ...string) error {
		configFile := filepath.Join(dir, "etcd.conf.yaml")
		Expect(os.WriteFile(configFile, []byte(`initial-cluster: `+initialCluster+`
initial-advertise-peer-urls:
  `+memberName+`:
  - http://`+memberName+`:2380
`), 0600)).To(Succeed())
		GinkgoT().Setenv("ETCD_CONF", configFile)
		GinkgoT().Setenv("POD_NAME", memberName)
		GinkgoT().Setenv("POD_NAMESPACE", podNamespace)

		restoreOptions := &brtypes.RestoreOptions{Config: brtypes.NewRestorationConfig()}
		restoreOptions.Config.DataDir = filepath.Join(dir, "new.etcd")
		etcdConnectionConfig := brtypes.NewEtcdConnectionConfig()
		etcdConnectionConfig.ServiceEndpoints = serviceEndpoints

		etcdInitializer, err := initializer.NewInitializer(restoreOptions, nil, etcdConnectionConfig, logger)
		Expect(err).ShouldNot(HaveOccurred())
		return etcdInitializer.Initialize(validator.Sanity)
	}

	It("should add a member to a running cluster as a learner when no member is ready", func() {
		etcd := startEtcd("etcd-test-0")
		startKubernetesAPI(
			newLease("etcd-test-0", created.Add(-time.Hour), ptr.To("abcdef:c1c1:Leader")),
			newLease("etcd-test-1", created, nil),
			newLease("etcd-test-2", created, nil),
		)

		Expect(initialize(GinkgoT().TempDir(), "etcd-test-1", initialCluster, "http://"+etcd.Clients[0].Addr().String())).To(Succeed())
		Expect(learnerPeerURLs(etcd)).To(ConsistOf("http://etcd-test-1:2380"))
	})

	It("should add a member without data back to a running cluster as a learner when its lease has a holder and no member is ready", func() {
		etcd := startEtcd("etcd-test-0")
		startKubernetesAPI(
			newLease("etcd-test-0", created.Add(-time.Hour), ptr.To("abcdef:c1c1:Leader")),
			newLease("etcd-test-1", created, ptr.To("abcdef:c1c1:Member")),
			newLease("etcd-test-2", created, nil),
		)

		Expect(initialize(GinkgoT().TempDir(), "etcd-test-1", initialCluster, "http://"+etcd.Clients[0].Addr().String())).To(Succeed())
		Expect(learnerPeerURLs(etcd)).To(ConsistOf("http://etcd-test-1:2380"))
	})

	It("should add a member that joins an existing cluster as a learner when no member of its own cluster is ready", func() {
		sourceEtcd := startEtcd("source-0")
		startKubernetesAPI(
			newLease("etcd-test-0", created, nil),
			newLease("etcd-test-1", created, nil),
			newLease("etcd-test-2", created, nil),
		)
		clientService := httptest.NewServer(http.NotFoundHandler())
		clientService.Close()

		Expect(initialize(GinkgoT().TempDir(), "etcd-test-0", initialCluster+",source-0=http://source-0:2380",
			clientService.URL, "http://"+sourceEtcd.Clients[0].Addr().String())).To(Succeed())
		Expect(learnerPeerURLs(sourceEtcd)).To(ConsistOf("http://etcd-test-0:2380"))
	})

	It("should validate the data directory without connecting to the cluster when its members are started for the first time", func() {
		startKubernetesAPI(
			newLease("etcd-test-0", created, nil),
			newLease("etcd-test-1", created, nil),
			newLease("etcd-test-2", created, nil),
		)
		var connections atomic.Int32
		clientService := httptest.NewUnstartedServer(http.NotFoundHandler())
		clientService.Config.ConnState = func(_ net.Conn, state http.ConnState) {
			if state == http.StateNew {
				connections.Add(1)
			}
		}
		clientService.Start()
		DeferCleanup(clientService.Close)

		for _, memberName := range []string{"etcd-test-0", "etcd-test-1", "etcd-test-2"} {
			dir := GinkgoT().TempDir()
			Expect(initialize(dir, memberName, initialCluster, clientService.URL)).To(Succeed())
			Expect(filepath.Join(dir, "safe_guard")).To(BeAnExistingFile())
		}
		Expect(connections.Load()).To(BeZero())
	})
})
