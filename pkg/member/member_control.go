// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package member

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	utilError "github.com/gardener/etcd-backup-restore/pkg/errors"
	"github.com/gardener/etcd-backup-restore/pkg/etcdutil"
	etcdClient "github.com/gardener/etcd-backup-restore/pkg/etcdutil/client"
	"github.com/gardener/etcd-backup-restore/pkg/metrics"
	"github.com/gardener/etcd-backup-restore/pkg/miscellaneous"
	brtypes "github.com/gardener/etcd-backup-restore/pkg/types"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"go.etcd.io/etcd/client/pkg/v3/types"
	clientv3 "go.etcd.io/etcd/client/v3"
	v1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// RetryPeriod is the peroid after which an operation is retried
	RetryPeriod = 2 * time.Second

	// RetrySteps is the no. of steps for exponential backoff.
	RetrySteps = 4

	// EtcdTimeout is timeout for etcd operations
	EtcdTimeout = 5 * time.Second

	// kubernetesTimeout is timeout for all Kubernetes reads of one check on the etcd members
	kubernetesTimeout = 5 * time.Second

	// maxMemberLeaseCreationGap is the longest time that may lie between the creation of the first and the last member lease of a bootstrapping etcd cluster.
	// etcd-druid creates these leases together, and the lease of a member that is added by a scale-up only later.
	// Creation timestamps have whole seconds, so even leases that are created together can be one second apart.
	maxMemberLeaseCreationGap = time.Second
)

var (
	// ErrMissingMember is a sentient error to describe a case of a member being missing from the member list
	ErrMissingMember = errors.New("member missing from member list")
)

// Control interface defines the functionalities needed to manipulate a member in the etcd cluster
type Control interface {
	// AddMemberAsLearner add a new member as a learner to the etcd cluster
	AddMemberAsLearner(context.Context) error

	// IsClusterScaledUp determines whether a etcd cluster is getting scale-up or not.
	IsClusterScaledUp(context.Context) (bool, error)

	// IsMemberInCluster checks is the current members peer URL is already part of the etcd cluster.
	IsMemberInCluster(context.Context) (bool, error)

	// WasMemberInCluster checks whether current members was part of the etcd cluster or not.
	WasMemberInCluster(context.Context, client.Client) bool

	// IsClusterBootstrapping checks whether the etcd cluster is bootstrapping, i.e. its members were created together and none of them is ready or has sent a heartbeat.
	IsClusterBootstrapping(context.Context, client.Client) bool

	// WasPermanentlyRemoved reports whether this member was explicitly removed
	// from the cluster during a prior scale-in. Returns ErrMembershipCheckFailed
	// if the check cannot be completed (fails closed).
	WasPermanentlyRemoved(ctx context.Context, dataDir string, k8sClient client.Client) (bool, error)

	// PromoteMember promotes an etcd member from a learner to a voting member of the cluster.
	// This will succeed if and only if learner is in a healthy state and the learner is in sync with leader.
	PromoteMember(context.Context) error

	// UpdateMemberPeerURL updates the peer address of a specified etcd cluster member.
	UpdateMemberPeerURL(context.Context, etcdClient.ClusterCloser) error

	// RemoveMember removes the member from the etcd cluster.
	RemoveMember(context.Context) error

	// IsLearnerPresent checks for the learner(non-voting) member in a cluster.
	IsLearnerPresent(context.Context) (bool, error)

	// GetPeerURLs returns the list of current peer URLs of the etcd cluster member.
	GetPeerURLs(context.Context, etcdClient.ClusterCloser) ([]string, error)

	// ListMembers returns the current member list of the etcd cluster.
	ListMembers(context.Context) ([]*etcdserverpb.Member, error)
}

// memberControl holds the configuration for the mechanism of adding a new member to the cluster.
type memberControl struct {
	clientFactory etcdClient.Factory
	logger        logrus.Entry
	podName       string
	memberName    string
	namePrefix    string
	configFile    string
	podNamespace  string
}

// NewMemberControl returns new ExponentialBackoff.
func NewMemberControl(etcdConnConfig *brtypes.EtcdConnectionConfig) Control {
	var configFile string
	logger := logrus.New().WithField("actor", "member-add")
	etcdConn := *etcdConnConfig

	// We want to use the service endpoint since we're only supposed to connect to ready etcd members.
	clientFactory := etcdutil.NewFactory(etcdConn, etcdClient.UseServiceEndpoints(true))
	podName, err := miscellaneous.GetEnvVarOrError("POD_NAME")
	if err != nil {
		logger.Fatalf("Error reading POD_NAME env var : %v", err)
	}

	podNamespace, err := miscellaneous.GetEnvVarOrError("POD_NAMESPACE")
	if err != nil {
		logger.Fatalf("Error reading POD_NAMESPACE env var : %v", err)
	}

	//TODO: Refactor needed
	configFile = miscellaneous.GetConfigFilePath()

	memberNamePrefix, err := miscellaneous.GetMemberNamePrefix(configFile)
	if err != nil {
		logger.Fatalf("failed to read member-name-prefix: %v", err)
	}
	memberName := miscellaneous.ComputeMemberName(memberNamePrefix, podName)

	return &memberControl{
		clientFactory: clientFactory,
		logger:        *logger,
		memberName:    memberName,
		namePrefix:    memberNamePrefix,
		configFile:    configFile,
		podNamespace:  podNamespace,
	}
}

// AddMemberAsLearner add a member as a learner to the etcd cluster
func (m *memberControl) AddMemberAsLearner(ctx context.Context) error {
	//Add member as learner to cluster
	memberPeerURLs, err := miscellaneous.GetMemberPeerURLs(m.configFile)
	if err != nil {
		m.logger.Fatalf("Error fetching etcd member URL : %v", err)
	}

	cli, err := m.clientFactory.NewCluster()
	if err != nil {
		return fmt.Errorf("failed to build etcd cluster client : %v", err)
	}
	defer cli.Close()

	memAddCtx, cancel := context.WithTimeout(ctx, EtcdTimeout)
	defer cancel()
	start := time.Now()
	response, err := cli.MemberAddAsLearner(memAddCtx, memberPeerURLs)
	if err != nil {
		if errors.Is(err, rpctypes.Error(rpctypes.ErrGRPCPeerURLExist)) || errors.Is(err, rpctypes.Error(rpctypes.ErrGRPCMemberExist)) {
			m.logger.Infof("Member %s with peer urls %v already part of etcd cluster", m.memberName, memberPeerURLs)
			return nil
		} else if errors.Is(err, rpctypes.Error(rpctypes.ErrGRPCTooManyLearners)) {
			m.logger.Infof("Unable to add member %s as a learner because the cluster already has a learner", m.memberName)
			return rpctypes.Error(rpctypes.ErrGRPCTooManyLearners)
		}
		metrics.IsLearnerCountTotal.With(prometheus.Labels{metrics.LabelSucceeded: metrics.ValueSucceededFalse}).Inc()
		metrics.AddLearnerDurationSeconds.With(prometheus.Labels{metrics.LabelSucceeded: metrics.ValueSucceededFalse}).Observe(time.Since(start).Seconds())
		return fmt.Errorf("error while adding member as a learner: %v", err)
	}

	metrics.IsLearnerCountTotal.With(prometheus.Labels{metrics.LabelSucceeded: metrics.ValueSucceededTrue}).Inc()
	metrics.IsLearner.With(prometheus.Labels{}).Set(1)
	metrics.AddLearnerDurationSeconds.With(prometheus.Labels{metrics.LabelSucceeded: metrics.ValueSucceededTrue}).Observe(time.Since(start).Seconds())
	m.logger.Infof("Added member %v to cluster as a learner", strconv.FormatUint(response.Member.GetID(), 16))
	return nil
}

// IsMemberInCluster checks is the current members peer URL is already part of the etcd cluster
func (m *memberControl) IsMemberInCluster(_ context.Context) (_ bool, err error) {
	m.logger.Infof("Checking if member %s is part of a running cluster", m.memberName)
	// Check if an etcd is already available

	backoff := miscellaneous.CreateBackoff(RetryPeriod, RetrySteps)
	err = retry.OnError(backoff, func(err error) bool {
		return err != nil
	}, func() error {
		etcdProbeCtx, cancel := context.WithTimeout(context.Background(), EtcdTimeout)
		defer cancel()
		return miscellaneous.ProbeEtcd(etcdProbeCtx, m.clientFactory, &m.logger)
	})
	if err != nil {
		return false, err
	}

	cli, err := m.clientFactory.NewCluster()
	if err != nil {
		m.logger.Errorf("failed to build etcd cluster client")
		return false, fmt.Errorf("failed to probe etcd cluster: %w", err)
	}
	defer cli.Close()

	// List members in cluster
	var etcdMemberList *clientv3.MemberListResponse
	err = retry.OnError(backoff, func(err error) bool {
		return err != nil
	}, func() error {
		memListCtx, cancel := context.WithTimeout(context.Background(), EtcdTimeout)
		defer cancel()
		etcdMemberList, err = cli.MemberList(memListCtx)
		return err
	})
	if err != nil {
		return false, fmt.Errorf("could not list any etcd members %w", err)
	}

	for _, member := range etcdMemberList.Members {
		if member.GetName() == m.memberName {
			m.logger.Infof("Member %s part of running cluster", m.memberName)
			return true, nil
		}
	}

	m.logger.Infof("Member %v not part of any running cluster", m.memberName)
	m.logger.Infof("Could not find member %v in the list", m.memberName)
	return false, nil
}

// doUpdateMemberPeerAddress updated the peer address of a specified etcd member
func (m *memberControl) doUpdateMemberPeerAddress(ctx context.Context, cli etcdClient.ClusterCloser, id uint64) error {
	// Already existing clusters or cluster after restoration have `http://localhost:2380` as the peer address. This needs to explicitly updated to the correct peer address.
	m.logger.Infof("Updating member peer URL for %s", m.memberName)
	memberPeerURLs, err := miscellaneous.GetMemberPeerURLs(m.configFile)
	if err != nil {
		return fmt.Errorf("could not fetch member URL : %v", err)
	}

	memberUpdateCtx, cancel := context.WithTimeout(ctx, EtcdTimeout)
	defer cancel()

	if _, err = cli.MemberUpdate(memberUpdateCtx, id, memberPeerURLs); err == nil {
		m.logger.Info("Successfully updated the member peer URL")
		return nil
	}
	return err
}

// PromoteMember promotes an etcd member from a learner to a voting member of the cluster. This will succeed only if its logs are caught up with the leader
func (m *memberControl) PromoteMember(ctx context.Context) error {
	m.logger.Infof("Attempting to promote member %s", m.memberName)
	cli, err := m.clientFactory.NewCluster()
	if err != nil {
		return fmt.Errorf("failed to build etcd cluster client : %v", err)
	}
	defer cli.Close()

	//List all members in the etcd cluster
	//Member URL will appear in the memberlist call response as soon as the member has been added to the cluster as a learner
	//However, the name of the member will appear only if the member has started running
	memListCtx, memListCtxCancel := context.WithTimeout(ctx, brtypes.DefaultEtcdConnectionTimeout)
	etcdList, err := cli.MemberList(memListCtx)
	defer memListCtxCancel()

	if err != nil {
		return fmt.Errorf("error listing members: %v", err)
	}

	foundMember := findMember(etcdList.Members, m.memberName)
	if foundMember == nil {
		return ErrMissingMember
	}

	return miscellaneous.DoPromoteMember(ctx, foundMember, cli, &m.logger)
}

func findMember(existingMembers []*etcdserverpb.Member, memberName string) *etcdserverpb.Member {
	for _, member := range existingMembers {
		if member.GetName() == memberName {
			return member
		}
	}
	return nil
}

// UpdateMemberPeerURL updates the peer address of a specified etcd cluster member.
func (m *memberControl) UpdateMemberPeerURL(ctx context.Context, cli etcdClient.ClusterCloser) error {
	m.logger.Infof("Attempting to update the member Info: %v", m.memberName)
	ctx, cancel := context.WithTimeout(ctx, brtypes.DefaultEtcdConnectionTimeout)
	defer cancel()

	membersInfo, err := cli.MemberList(ctx)
	if err != nil {
		return fmt.Errorf("error listing members: %v", err)
	}

	return m.doUpdateMemberPeerAddress(ctx, cli, membersInfo.Header.GetMemberId())
}

// RemoveMember removes the member from the etcd cluster.
func (m *memberControl) RemoveMember(ctx context.Context) error {
	m.logger.Infof("Removing the %s member from cluster", m.memberName)

	cli, err := m.clientFactory.NewCluster()
	if err != nil {
		return fmt.Errorf("failed to build etcd cluster client : %v", err)
	}
	defer cli.Close()

	memRemoveCtx, memRemoveCtxCancel := context.WithTimeout(ctx, brtypes.DefaultEtcdConnectionTimeout)
	defer memRemoveCtxCancel()

	memberInfo, err := cli.MemberList(memRemoveCtx)
	if err != nil {
		return fmt.Errorf("error listing members: %v", err)
	}

	foundMember := findMember(memberInfo.Members, m.memberName)
	if foundMember == nil {
		return nil
	}

	return miscellaneous.RemoveMemberFromCluster(memRemoveCtx, cli, foundMember.GetID(), &m.logger)
}

// IsLearnerPresent checks for the learner(non-voting) member in a cluster.
func (m *memberControl) IsLearnerPresent(ctx context.Context) (bool, error) {
	m.logger.Infof("checking the presence of a learner in the cluster...")

	cli, err := m.clientFactory.NewCluster()
	if err != nil {
		return false, fmt.Errorf("failed to build etcd cluster client : %v", err)
	}
	defer cli.Close()

	learnerCtx, learnerCtxCancel := context.WithTimeout(ctx, brtypes.DefaultEtcdConnectionTimeout)
	defer learnerCtxCancel()

	return miscellaneous.CheckIfLearnerPresent(learnerCtx, cli)
}

// IsClusterScaledUp determines whether a etcd cluster is getting scale-up or not and returns a boolean
func (m *memberControl) IsClusterScaledUp(ctx context.Context) (bool, error) {
	m.logger.Info("Checking whether etcd cluster is marked for scale-up")

	// Determine scale-up by checking member presence. If member is not present in cluster, it's a scale-up.

	var (
		isEtcdMemberPresent bool
		err                 error
	)
	if isEtcdMemberPresent, err = m.IsMemberInCluster(ctx); err == nil {
		return !isEtcdMemberPresent, nil
	}
	m.logger.Errorf("unable to check presence of member in cluster: %v", err)

	return false, nil
}

// GetPeerURLs returns the list of current peer URLs of the etcd cluster member.
func (m *memberControl) GetPeerURLs(ctx context.Context, closer etcdClient.ClusterCloser) ([]string, error) {
	var (
		etcdMemberList *clientv3.MemberListResponse
		err            error
	)
	backoff := miscellaneous.CreateBackoff(RetryPeriod, RetrySteps)

	// List all members in etcd cluster
	if err = retry.OnError(backoff, func(err error) bool {
		return err != nil
	}, func() error {
		memListCtx, cancel := context.WithTimeout(ctx, EtcdTimeout)
		defer cancel()
		etcdMemberList, err = closer.MemberList(memListCtx)
		return err
	}); err != nil {
		return nil, fmt.Errorf("could not list any etcd members %w", err)
	}
	for _, member := range etcdMemberList.Members {
		if member.GetName() == m.memberName {
			return member.GetPeerURLs(), nil
		}
	}
	return []string{}, nil
}

// ListMembers returns the current member list of the etcd cluster.
func (m *memberControl) ListMembers(ctx context.Context) ([]*etcdserverpb.Member, error) {
	cli, err := m.clientFactory.NewCluster()
	if err != nil {
		return nil, fmt.Errorf("failed to build etcd cluster client: %v", err)
	}
	defer cli.Close()

	var memList *clientv3.MemberListResponse
	backoff := miscellaneous.CreateBackoff(RetryPeriod, RetrySteps)
	if err = retry.OnError(backoff, func(err error) bool {
		return err != nil
	}, func() error {
		listCtx, cancel := context.WithTimeout(ctx, EtcdTimeout)
		defer cancel()
		memList, err = cli.MemberList(listCtx)
		return err
	}); err != nil {
		return nil, fmt.Errorf("MemberList failed: %w", err)
	}
	return memList.Members, nil
}

// WasMemberInCluster checks whether etcd member was part of etcd cluster.
func (m *memberControl) WasMemberInCluster(ctx context.Context, clientSet client.Client) bool {
	if m.wasMemberInStoppedCluster(ctx, clientSet) {
		return true
	}

	etcdMemberPresent, err := m.IsMemberInCluster(ctx)
	if err == nil {
		return etcdMemberPresent
	}
	m.logger.Errorf("unable to check member presence via api call: %v", err)

	m.logger.Info("fetching the member lease associated with etcd member")
	memberLease := &v1.Lease{}
	if err := clientSet.Get(ctx, client.ObjectKey{
		Namespace: m.podNamespace,
		Name:      m.memberName,
	}, memberLease); err != nil {
		m.logger.Errorf("couldn't fetch member lease while checking if the member was part of the cluster: %v", err)
		return false
	}

	return memberLease.Spec.HolderIdentity != nil
}

// wasMemberInStoppedCluster checks whether etcd member was part of etcd cluster while no member is ready, apart from terminating ones.
// The holder of the member's lease decides then. Without this check it decides as well, once the probes of the etcd cluster have timed out,
// unless a member answers them in the meantime.
func (m *memberControl) wasMemberInStoppedCluster(ctx context.Context, clientSet client.Client) bool {
	ctx, cancel := context.WithTimeout(ctx, kubernetesTimeout)
	defer cancel()

	members, err := m.getInitialClusterMembers()
	if err != nil {
		m.logger.Warnf("unable to determine the members of the etcd cluster: %v", err)
		return false
	}

	memberLease := &v1.Lease{}
	if err := m.getObject(ctx, clientSet, m.memberName, memberLease); err != nil {
		m.logger.Errorf("couldn't fetch member lease while checking if the etcd cluster is stopped: %v", err)
		return false
	}
	if memberLease.Spec.HolderIdentity == nil {
		m.logger.Infof("lease of member %s has no holder", m.memberName)
		return false
	}

	for memberName := range members {
		pod, err := m.getMemberPod(ctx, clientSet, memberName)
		if err != nil {
			m.logger.Errorf("couldn't fetch the pod of member %s while checking if the etcd cluster is stopped: %v", memberName, err)
			return false
		}
		// a ready pod that is terminating does not count: it may be gone before it answers the probes.
		if isPodReady(pod) && pod.DeletionTimestamp == nil {
			m.logger.Infof("member %s is ready, the etcd cluster can be asked for its members", memberName)
			return false
		}
	}

	m.logger.Infof("lease of member %s has a holder and no member of the etcd cluster is ready, apart from terminating ones", m.memberName)
	return true
}

// IsClusterBootstrapping checks whether the etcd cluster is bootstrapping, i.e. its members were created together and none of them is ready or has sent a heartbeat.
// It returns false on every doubt: members that take an existing etcd cluster for a new one can start a second cluster beside it.
func (m *memberControl) IsClusterBootstrapping(ctx context.Context, clientSet client.Client) bool {
	m.logger.Info("Checking whether etcd cluster is bootstrapping")

	ctx, cancel := context.WithTimeout(ctx, kubernetesTimeout)
	defer cancel()

	members, err := m.getInitialClusterMembers()
	if err != nil {
		m.logger.Warnf("unable to determine the members of the etcd cluster: %v", err)
		return false
	}

	var (
		oldestLease, newestLease *v1.Lease
		newestPod                *corev1.Pod
		firstScheduled           *metav1.Time
	)
	for memberName := range members {
		memberLease := &v1.Lease{}
		if err := m.getObject(ctx, clientSet, memberName, memberLease); err != nil {
			m.logger.Errorf("couldn't fetch the lease of member %s while checking if the etcd cluster is bootstrapping: %v", memberName, err)
			return false
		}
		if memberLease.Spec.HolderIdentity != nil {
			m.logger.Infof("lease of member %s has a holder, the member has been started before", memberName)
			return false
		}
		if oldestLease == nil || memberLease.CreationTimestamp.Before(&oldestLease.CreationTimestamp) {
			oldestLease = memberLease
		}
		if newestLease == nil || newestLease.CreationTimestamp.Before(&memberLease.CreationTimestamp) {
			newestLease = memberLease
		}

		pod, err := m.getMemberPod(ctx, clientSet, memberName)
		if err != nil {
			m.logger.Errorf("couldn't fetch the pod of member %s while checking if the etcd cluster is bootstrapping: %v", memberName, err)
			return false
		}
		// the lease gets its holder only some time after the member has become ready.
		// a ready pod that is terminating counts as well, since its member has been started too.
		if isPodReady(pod) {
			m.logger.Infof("member %s is ready, so it has been started before", memberName)
			return false
		}
		if newestPod == nil || newestPod.CreationTimestamp.Before(&pod.CreationTimestamp) {
			newestPod = pod
		}
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodScheduled && condition.Status == corev1.ConditionTrue &&
				(firstScheduled == nil || condition.LastTransitionTime.Before(firstScheduled)) {
				firstScheduled = &condition.LastTransitionTime
			}
		}
	}

	if gap := newestLease.CreationTimestamp.Sub(oldestLease.CreationTimestamp.Time); gap > maxMemberLeaseCreationGap {
		m.logger.Infof("lease of member %s was created %s after the lease of member %s, the etcd cluster may have been scaled up", newestLease.Name, gap, oldestLease.Name)
		return false
	}

	// a pod reads the etcd config only once it is on a node, and with etcd-druid the last pod is created only after the config names all members.
	// so a pod that was scheduled before the last pod was created, or in the same second, may have read a config with fewer members.
	if !newestPod.CreationTimestamp.Before(firstScheduled) {
		m.logger.Infof("pod %s was not created before the first pod was scheduled, the etcd cluster may have been scaled up", newestPod.Name)
		return false
	}

	m.logger.Info("The etcd cluster is bootstrapping, i.e. its members were created together and none of them is ready or has sent a heartbeat")
	return true
}

// getInitialClusterMembers returns the members of the etcd cluster that `initial-cluster` in the etcd config file names.
func (m *memberControl) getInitialClusterMembers() (types.URLsMap, error) {
	if miscellaneous.EndpointsFileConfigured() {
		return nil, errors.New("the endpoints file lists the members, not the etcd config file")
	}

	config, err := miscellaneous.ReadConfigFileAsMap(m.configFile)
	if err != nil {
		return nil, err
	}
	members, err := types.NewURLsMap(fmt.Sprint(config["initial-cluster"]))
	if err != nil {
		return nil, fmt.Errorf("failed to parse initial-cluster in etcd config file %q: %w", m.configFile, err)
	}
	if _, ok := members[m.memberName]; !ok {
		return nil, fmt.Errorf("initial-cluster in etcd config file %q does not name member %s", m.configFile, m.memberName)
	}
	return members, nil
}

// getMemberPod fetches the pod of the etcd member with the given name.
func (m *memberControl) getMemberPod(ctx context.Context, clientSet client.Client, memberName string) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	podName := strings.TrimPrefix(memberName, miscellaneous.ComputeMemberName(m.namePrefix, ""))
	if err := m.getObject(ctx, clientSet, podName, pod); err != nil {
		return nil, err
	}
	return pod, nil
}

// getObject fetches an object from the namespace of the pod and gives up when the context is done.
// It does not wait for the client itself, whose first call discovers the API without regard to the context.
func (m *memberControl) getObject(ctx context.Context, clientSet client.Client, name string, obj client.Object) error {
	errCh := make(chan error, 1)
	go func() {
		errCh <- clientSet.Get(ctx, client.ObjectKey{Namespace: m.podNamespace, Name: name}, obj)
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// isPodReady checks whether the condition `Ready` of the pod is true.
func isPodReady(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.Conditions, func(condition corev1.PodCondition) bool {
		return condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue
	})
}

// WasPermanentlyRemoved checks whether this member was permanently removed from
// the etcd cluster during a prior scale-in by inspecting the boltdb
// "members_removed" tombstone bucket. It resolves the local member ID from the
// k8s lease first, falling back to the on-disk member-id file.
func (m *memberControl) WasPermanentlyRemoved(ctx context.Context, dataDir string, k8sClient client.Client) (bool, error) {
	logger := m.logger.WithField("actor", "anti-rejoin")
	memberID, ok, err := ResolveLocalMemberID(ctx, logger, dataDir, k8sClient, m.podNamespace, m.memberName)
	if err != nil {
		return false, fmt.Errorf("%w: unable to determine local member ID: %w", ErrMembershipCheckFailed, err)
	}
	if !ok {
		return false, nil
	}

	dbPath := etcdutil.BackendDBPath(dataDir)
	if _, err := os.Stat(dbPath); err != nil {
		if os.IsNotExist(err) {
			// WAL directories exist (hasData was true) but the db file is gone —
			// partial PVC deletion. We have a resolved memberID so we cannot safely
			// treat this as a fresh member; fail closed.
			return false, fmt.Errorf("%w: member ID %s resolved but boltdb backend %q does not exist — possible partial deletion; failing closed",
				ErrMembershipCheckFailed, strconv.FormatUint(memberID, 16), dbPath)
		}
		return false, fmt.Errorf("%w: unable to stat boltdb backend %q: %w", ErrMembershipCheckFailed, dbPath, err)
	}

	removed, err := IsMemberRemoved(dbPath, memberID)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrMembershipCheckFailed, err)
	}
	if removed {
		logger.Infof("member %s was permanently removed from the etcd cluster", strconv.FormatUint(memberID, 16))
	}
	return removed, nil
}

// AddLearnerWithRetry add a new member as a learner with exponential backoff.
func AddLearnerWithRetry(ctx context.Context, m Control, retrySteps int, dataDir string) error {
	backoff := miscellaneous.CreateBackoff(RetryPeriod, retrySteps)

	return retry.OnError(backoff, utilError.IsErrNotNil, func() error {
		// Remove data-dir(if exist) before adding a learner as a additional safety check.
		if err := miscellaneous.RemoveDir(dataDir); err != nil {
			return err
		}
		if err := m.AddMemberAsLearner(ctx); err != nil {
			if errors.Is(err, rpctypes.Error(rpctypes.ErrGRPCTooManyLearners)) {
				if err1 := miscellaneous.SleepWithContext(ctx, EtcdTimeout); err1 != nil {
					return errors.Join(err, err1)
				}
			}
			return err
		}
		return nil
	})
}
