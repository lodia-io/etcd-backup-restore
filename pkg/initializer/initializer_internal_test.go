// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package initializer

import (
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/gardener/etcd-backup-restore/pkg/snapstore"
	brtypes "github.com/gardener/etcd-backup-restore/pkg/types"

	"github.com/sirupsen/logrus"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = DescribeTable("restoreCorruptData, with an invalid snapshot in the bucket",
	func(clusterSize int, expectedError string) {
		dir := GinkgoT().TempDir()
		configFile := filepath.Join(dir, "etcd.conf.yaml")
		Expect(os.WriteFile(configFile, []byte("name: etcd-test-0"), 0600)).To(Succeed())
		GinkgoT().Setenv("ETCD_CONF", configFile)
		GinkgoT().Setenv("POD_NAME", "etcd-test-0")
		GinkgoT().Setenv("POD_NAMESPACE", "test-podnamespace")
		GinkgoT().Setenv("HOME", dir)

		snapstoreConfig := &brtypes.SnapstoreConfig{Provider: brtypes.SnapstoreProviderLocal, Container: "bucket"}
		store, err := snapstore.GetSnapstore(snapstoreConfig)
		Expect(err).ShouldNot(HaveOccurred())
		snapshot := snapstore.NewSnapshot(brtypes.SnapshotKindFull, 0, 1, "", false)
		Expect(store.Save(*snapshot, io.NopCloser(strings.NewReader("invalid")))).To(Succeed())

		restoreOptions := &brtypes.RestoreOptions{Config: brtypes.NewRestorationConfig(), OriginalClusterSize: clusterSize}
		restoreOptions.Config.DataDir = filepath.Join(dir, "new.etcd")
		restoreOptions.Config.TempSnapshotsDir = filepath.Join(dir, "restoration.temp")
		dataFile := filepath.Join(restoreOptions.Config.DataDir, "data")
		Expect(os.Mkdir(restoreOptions.Config.DataDir, 0700)).To(Succeed())
		Expect(os.WriteFile(dataFile, []byte("data"), 0600)).To(Succeed())

		etcdInitializer, err := NewInitializer(restoreOptions, snapstoreConfig, brtypes.NewEtcdConnectionConfig(), logrus.New())
		Expect(err).ShouldNot(HaveOccurred())
		restored, err := etcdInitializer.restoreCorruptData()
		Expect(restored).To(BeFalse())
		Expect(err).To(MatchError(HavePrefix(expectedError)))
		Expect(os.ReadFile(dataFile)).To(BeEquivalentTo("data"))
	},
	Entry("should not start the restore with three members", 3, "won't restore a member of a multi-node etcd cluster"),
	Entry("should start the restore with one member", 1, "failed to restore snapshot"),
)
