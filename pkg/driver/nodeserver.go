/*
Copyright 2021 Synology Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package driver

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/container-storage-interface/spec/lib/go/csi"
	log "github.com/sirupsen/logrus"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/mount-utils"

	"github.com/SynologyOpenSource/synology-csi/pkg/dsm/webapi"
	"github.com/SynologyOpenSource/synology-csi/pkg/interfaces"
	"github.com/SynologyOpenSource/synology-csi/pkg/models"
	"github.com/SynologyOpenSource/synology-csi/pkg/utils"
)

type nodeServer struct {
	Driver     *Driver
	Mounter    *mount.SafeFormatAndMount
	dsmService interfaces.IDsmService
	Initiator  *initiatorDriver
	Client     clientset.Interface
	tools      tools

	// stageRecords holds what NodeUnstageVolume needs to tear down a volume DSM
	// no longer knows about.
	stageRecords stageRecords
	// volumeLocks keeps stage, unstage, publish and unpublish of a volume from
	// running at the same time.
	volumeLocks volumeLocks
}

// vars so tests need not wait out the real timings.
var (
	devicePathPollInterval = 1 * time.Second
	devicePathTimeout      = 20 * time.Second
)

func waitForDevicePathToExist(path string) error {
	ticker := time.NewTicker(devicePathPollInterval)
	defer ticker.Stop()
	timer := time.NewTimer(devicePathTimeout)
	defer timer.Stop()

	for {
		select {
		case <-ticker.C:
			exists, err := mount.PathExists(path)
			if err != nil {
				return err
			}
			if exists == true {
				return nil
			}
			log.Warnf("Device path [%s] doesn't exists yet, retrying in 1 second", path)
		case <-timer.C:
			return os.ErrNotExist
		}
	}
}

// for unstage, resize volume
func (t *tools) getExistedVolumeMountPath(targetIqn string, mappingIndex int) (string, error) {
	paths := []string{}

	sessions, err := t.listSessionsByIqn(targetIqn)
	if err != nil {
		return "", err
	}
	for _, session := range sessions {
		paths = append(paths, fmt.Sprintf("%sip-%s-iscsi-%s-lun-%d", "/dev/disk/by-path/", session.Portal, targetIqn, mappingIndex))
	}

	return getVolumeMountPath(paths), nil
}

func getExistedNvmeDevPath(subsysNqn string, uuid string) string {
	deadline := time.Now().Add(10 * time.Second)

	var list []Namespace
	for {
		tmp, err := listNamespacesFromSysfs(subsysNqn)
		if err == nil && len(tmp) > 0 {
			list = tmp
			break
		}
		if time.Now().After(deadline) {
			log.Errorf("Timed out waiting for namespace for subsystem %s.", subsysNqn)
			return ""
		}
		time.Sleep(500 * time.Millisecond)
	}

	for _, l := range list {
		if l.Uuid == uuid {
			path := l.DevPath
			if err := waitForDevicePathToExist(path); err != nil {
				log.Errorf("Can't find device path [%s]: %v", path, err)
				return ""
			}
			return path
		}
	}

	return ""
}

// for publish, stage volume
func getVolumeMountPath(iscsiDevPaths []string) string {
	var path string

	if len(iscsiDevPaths) > 1 { // check multipath exist
		devices, err := lsblk(iscsiDevPaths, true)
		if err != nil {
			log.Errorf("Failed to lsblk for iscsi devices: %v", err)
			return ""
		}

		multipathDevice, err := GetMultipathDevice(devices)
		if err != nil {
			log.Error(err)
			return ""
		}
		path = filepath.Join("/dev/mapper", multipathDevice.Name)
	} else if len(iscsiDevPaths) == 1 {
		path = iscsiDevPaths[0]
	} else {
		return ""
	}

	if err := waitForDevicePathToExist(path); err != nil {
		log.Errorf("Can't find device path [%s],: %v", path, err)
		return ""
	}

	return path
}

func createTargetMountPathNFS(mounter mount.Interface, mountPath string, mountPermissionsUint uint64) (bool, error) {
	notMount, err := mounter.IsLikelyNotMountPoint(mountPath)
	if err != nil {
		if os.IsNotExist(err) {
			if err := os.MkdirAll(mountPath, os.FileMode(mountPermissionsUint)); err != nil {
				return notMount, err
			}
			notMount = true
		} else {
			return false, err
		}
	}
	return notMount, nil
}

func createTargetMountPath(mounter mount.Interface, mountPath string, isBlock bool) (bool, error) {
	notMount, err := mount.IsNotMountPoint(mounter, mountPath)
	if err != nil {
		if os.IsNotExist(err) {
			if isBlock {
				pathFile, err := os.OpenFile(mountPath, os.O_CREATE|os.O_RDWR, 0750)
				if err != nil {
					log.Errorf("Failed to create mountPath:%s with error: %v", mountPath, err)
					return notMount, err
				}
				if err = pathFile.Close(); err != nil {
					log.Errorf("Failed to close mountPath:%s with error: %v", mountPath, err)
					return notMount, err
				}
			} else {
				err = os.MkdirAll(mountPath, 0750)
				if err != nil {
					return notMount, err
				}
			}
			notMount = true
		} else {
			return false, err
		}
	}
	return notMount, nil
}

// resolveDataAddr turns a host from client-info into the address to connect
// to. Haven't supported IPv6 yet.
func resolveDataAddr(host string) string {
	ips, err := utils.LookupIPv4(host)
	if err != nil {
		log.Error(err)
		return host
	}
	return ips[0] //get the first ip
}

func (ns *nodeServer) getPortals(dsmIp string) []string {
	portals := []string{}

	dsm, err := ns.dsmService.GetDsm(dsmIp)
	if err != nil {
		log.Errorf("Failed to get DSM[%s]", dsmIp)
		return portals
	}

	if len(dsm.DataHosts) > 0 {
		// The data addresses were listed explicitly, so use exactly those and
		// do not go looking for the other controller's address.
		hosts := dsm.DataHosts
		if len(hosts) > 1 && !ns.tools.IsMultipathEnabled() {
			// Logging in through several portals without multipath gives one
			// disk per portal for the same LUN, with nothing to tie them together.
			log.Warnf("[%s] multipath is not in use, only the first of dataHosts %v will be used", dsmIp, hosts)
			hosts = hosts[:1]
		}
		for _, host := range hosts {
			// Two entries can turn out to be the same address, a name and the
			// IP it resolves to, say.
			portal := fmt.Sprintf("%s:%d", resolveDataAddr(host), ISCSIPort)
			if !utils.SliceContains(portals, portal) {
				portals = append(portals, portal)
			}
		}
		return reachablePortals(portals)
	}

	portals = append(portals, fmt.Sprintf("%s:%d", resolveDataAddr(dsmIp), ISCSIPort))

	if dsm.IsUC() && ns.tools.IsMultipathEnabled() {
		dsm2, err := dsm.GetAnotherController()
		if err != nil {
			log.Errorf("[%s] UC failed to get another controller: %v", dsmIp, err)
		} else {
			portals = append(portals, fmt.Sprintf("%s:%d", dsm2.Ip, ISCSIPort))
		}
	}
	return portals
}

// portalReachable is a var so tests need no network.
var portalReachable = func(portal string) bool {
	host, port, err := net.SplitHostPort(portal)
	if err != nil {
		return true
	}
	p, _ := strconv.Atoi(port)
	return webapi.CheckIpReachable(host, p)
}

// reachablePortals leaves out the portals that do not answer, as long as one
// does. Several portals are there so that losing one is survivable; a login
// that fails on the first dead one would turn that into no volume at all. The
// other controller of a dual controller model is picked the same way. With
// nothing reachable the list is returned as it is, and the login reports why.
func reachablePortals(portals []string) []string {
	if len(portals) < 2 {
		return portals
	}

	reachable := []string{}
	for _, portal := range portals {
		if portalReachable(portal) {
			reachable = append(reachable, portal)
		} else {
			log.Warnf("Portal [%s] is not reachable, leaving it out", portal)
		}
	}
	if len(reachable) == 0 {
		return portals
	}
	return reachable
}

// getNVMeTargetAddr returns the address to reach the DSM's NVMe/TCP service at.
// Only one path is connected, so only the first of dataHosts is used.
func (ns *nodeServer) getNVMeTargetAddr(dsmIp string) string {
	if dsm, err := ns.dsmService.GetDsm(dsmIp); err == nil && len(dsm.DataHosts) > 0 {
		return resolveDataAddr(dsm.DataHosts[0])
	}
	return resolveDataAddr(dsmIp)
}

func (ns *nodeServer) loginNVMeSubsystem(volumeId string) ([]string, error) {
	paths := []string{}
	k8sVolume, err := ns.dsmService.GetVolume(volumeId)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable,
			"Couldn't determine whether volume[%s] exists: %v", volumeId, err)
	}
	if k8sVolume == nil {
		return nil, status.Error(codes.NotFound, fmt.Sprintf("Volume[%s] is not found", volumeId))
	}

	subsysNqn := k8sVolume.Subsystem.Nqn
	if subsysNqn == "" {
		return nil, status.Errorf(codes.InvalidArgument, "NVMe subsystem NQN is empty for volume %s", volumeId)
	}

	targetIp := ns.getNVMeTargetAddr(k8sVolume.DsmIp)

	if hasNVMeSession(targetIp, NVMePort, "tcp", subsysNqn) {
		// Nothing to do.
	} else if hasNVMeSession("", NVMePort, "tcp", subsysNqn) {
		// Same reasoning as portalsForLogin: the subsystem was connected
		// before dataHosts was changed, and it stays on that connection
		// rather than gaining a second one to the same namespace.
		log.Warnf("NVMe subsystem [%s] is already connected through another address, keeping that instead of %s until it is next attached",
			subsysNqn, targetIp)
	} else {
		if err := ns.tools.nvmeConnect(targetIp, NVMePort, "tcp", subsysNqn, ""); err != nil {
			return nil, status.Errorf(codes.Internal, "Failed to connect to NVMe subsystem %s at %s:%d: %v", subsysNqn, targetIp, NVMePort, err)
		}
	}

	path := getExistedNvmeDevPath(subsysNqn, volumeId)
	if path == "" {
		return nil, status.Errorf(codes.Internal, "Can't find nvme device path for volume %s", volumeId)
	}

	paths = append(paths, path)

	return paths, nil
}

func (ns *nodeServer) logoutNVMeSubsystem(nqn string) {
	if nqn == "" {
		return
	}

	if err := ns.tools.nvmeDisconnect(nqn); err != nil {
		log.Errorf("Failed to disconnect NVMe subsystem [%s]: %v", nqn, err)
	}
}

// portalsForLogin decides which portals to log in through, given the ones the
// configuration asks for and the sessions the target already has.
//
// A target that is logged in only through portals the configuration no longer
// names -- dataHosts was changed while the volume was attached -- stays on
// those. Logging in through the new portal as well would put a second disk for
// the same LUN next to the one in use, and without multipath nothing ties the
// two together: the unstage then cannot tell which device to flush. The volume
// moves to the new portals the next time it is attached from scratch.
//
// A session that is not logged in does not count. iscsid keeps one in recovery
// for as long as its portal stays away, and holding on to that would keep the
// volume on an address that may be gone for good.
func portalsForLogin(wanted []string, sessions []iscsiSession) []string {
	existing := []string{}
	for _, s := range sessions {
		if !sessionIsLoggedIn(s) {
			continue
		}
		if utils.SliceContains(wanted, s.Portal) {
			// Already on a portal we want. Carry on as usual, which also
			// restores any other wanted path that has gone missing.
			return wanted
		}
		if !utils.SliceContains(existing, s.Portal) {
			existing = append(existing, s.Portal)
		}
	}
	if len(existing) == 0 {
		return wanted
	}

	log.Warnf("Target [%s] is already logged in through %v, keeping that instead of %v until it is next attached",
		sessions[0].Iqn, existing, wanted)
	return existing
}

// sessionIsLoggedIn reads the session state the kernel reports. A state that
// cannot be read counts as logged in: that is what the session list says, and
// it is the answer that adds no second session.
func sessionIsLoggedIn(s iscsiSession) bool {
	state, err := os.ReadFile(filepath.Join(sysfsRoot, "class", "iscsi_session", fmt.Sprintf("session%d", s.Id), "state"))
	if err != nil {
		return true
	}
	return strings.TrimSpace(string(state)) == "LOGGED_IN"
}

// loginTarget logs the node in to the volume's target and returns the by-path
// device links, along with the target IQN and LUN number they are supposed to
// stand for -- the caller is expected to verify that before trusting them.
//
// If given, targetKnown is called with the target, the LUN and whether the node
// already has a session with the target, before the first login is attempted, so
// that a caller can note down what the node may end up logged in to even if this
// fails halfway. opened is set once it has made a session, also if it then fails.
func (ns *nodeServer) loginTarget(volumeId string, targetKnown func(iqn string, lun int, hasSession bool), opened *bool) (paths []string, iqn string, lun int, err error) {
	k8sVolume, err := ns.dsmService.GetVolume(volumeId)
	if err != nil {
		return nil, "", 0, status.Errorf(codes.Unavailable,
			"Couldn't determine whether volume[%s] exists: %v", volumeId, err)
	}
	if k8sVolume == nil {
		return nil, "", 0, status.Error(codes.NotFound, fmt.Sprintf("Volume[%s] is not found", volumeId))
	}

	portals := ns.getPortals(k8sVolume.DsmIp)
	if len(portals) == 0 {
		return nil, "", 0, status.Errorf(codes.Internal, "Failed to get portals")
	}

	// Assume target and lun 1-1 mapping
	iqn = k8sVolume.Target.Iqn
	lun = k8sVolume.Target.MappedLuns[0].MappingIndex
	sessions, err := ns.tools.listSessionsByIqn(iqn)
	if err != nil {
		return nil, "", 0, status.Errorf(codes.Internal,
			"Failed to list the sessions of target iqn [%s], err: %v", iqn, err)
	}
	portals = portalsForLogin(portals, sessions)
	if targetKnown != nil {
		targetKnown(iqn, lun, len(sessions) > 0)
	}
	for _, portal := range portals {
		made, err := ns.Initiator.login(iqn, portal)
		*opened = *opened || made
		if err != nil {
			return nil, "", 0, status.Errorf(codes.Internal,
				fmt.Sprintf("Failed to login with target iqn [%s], err: %v", iqn, err))
		}

		path := fmt.Sprintf("%sip-%s-iscsi-%s-lun-%d", "/dev/disk/by-path/", portal, iqn, lun)
		if err := waitForDevicePathToExist(path); err != nil {
			log.Errorf("Can't find device path [%s]: %v", path, err)
			return nil, "", 0, status.Errorf(codes.Internal, fmt.Sprintf("Can't find device path [%s]: %v", path, err))
		}

		paths = append(paths, path)
	}

	return paths, iqn, lun, nil
}

// logoutTarget flushes the volume's device, if it can still be found, and logs
// the node out of the target. It takes the pieces rather than the volume
// because NodeUnstageVolume also runs it for volumes DSM no longer has.
func (ns *nodeServer) logoutTarget(iqn string, mappingIndex int) error {
	if err := ns.flushTarget(iqn, mappingIndex); err != nil {
		return err
	}
	return ns.Initiator.logout(iqn)
}

// flushTarget readies the volume's device, if it can still be found, for the
// session to go away. The error is about the sessions, which could not be listed;
// a flush that fails is only logged.
func (ns *nodeServer) flushTarget(iqn string, mappingIndex int) error {
	volumeMountPath, err := ns.tools.getExistedVolumeMountPath(iqn, mappingIndex)
	if err != nil {
		return err
	}

	// Push anything still in the page cache out to the LUN before the session
	// goes away. A filesystem volume was already flushed by the Unmount above,
	// but a raw block volume has no filesystem to do that, so its last writes
	// may still be in memory here -- and once we log out there is nothing left
	// to write them with. The next reader, on this node or another, then sees
	// stale contents with no error to indicate it.
	//
	// Harmless when there is nothing to flush, which is why it is not limited to
	// block volumes.
	if volumeMountPath == "" {
		log.Warnf("No device path resolved for target[%s], skipping the pre-logout flush; "+
			"anything still in the page cache will not reach the LUN",
			iqn)
	} else if err := ns.tools.fsyncDevice(volumeMountPath); err != nil {
		log.Errorf("Failed to fsync device %s before logout, its last writes may only exist in the DSM's memory: %v",
			volumeMountPath, err)
	} else if err := ns.tools.blockdev_flushbufs(volumeMountPath); err != nil {
		log.Errorf("Failed to flush device %s before logout, its last writes may not have reached the LUN: %v",
			volumeMountPath, err)
	} else {
		log.Infof("Flushed device %s before logout of target[%s]", volumeMountPath, iqn)
	}

	if strings.Contains(volumeMountPath, "/dev/mapper") && ns.tools.IsMultipathEnabled() {
		if err := ns.tools.multipath_flush(volumeMountPath); err != nil {
			log.Errorf("Failed to remove multipath device in path %s. err: %v", volumeMountPath, err)
		}
	}

	return nil
}

// XFS refuses to mount a filesystem whose UUID is already in use on the host.
// Cloning a volume or restoring one from a snapshot copies the LUN at the block
// level, so the copy carries the source UUID and cannot be mounted alongside it
// ("Filesystem has duplicate UUID ... - can't mount"). Mounting with nouuid
// skips that check, which is what the in-tree iSCSI plugin and the other CSI
// drivers supporting xfs do. ext4 has no such restriction.
func withXfsMountOptions(fsType string, options []string) []string {
	if fsType != "xfs" || utils.SliceContains(options, "nouuid") {
		return options
	}
	return append(options, "nouuid")
}

func checkGidPresentInMountFlags(volumeMountGroup string, mountFlags []string) (bool, error) {
	gidPresentInMountFlags := false
	for _, mountFlag := range mountFlags {
		if strings.HasPrefix(mountFlag, "gid") {
			gidPresentInMountFlags = true
			kvpair := strings.Split(mountFlag, "=")
			if volumeMountGroup != "" && len(kvpair) == 2 && !strings.EqualFold(volumeMountGroup, kvpair[1]) {
				return false, status.Error(codes.InvalidArgument, fmt.Sprintf("gid(%s) in storageClass and pod fsgroup(%s) are not equal", kvpair[1], volumeMountGroup))
			}
		}
	}
	return gidPresentInMountFlags, nil
}

func (ns *nodeServer) mountSensitiveWithRetry(sourcePath string, targetPath string, fsType string, options []string, sensitiveOptions []string) error {
	mountBackoff := backoff.NewExponentialBackOff()
	mountBackoff.InitialInterval = 1 * time.Second
	mountBackoff.Multiplier = 2
	mountBackoff.RandomizationFactor = 0.1
	mountBackoff.MaxElapsedTime = 5 * time.Second

	checkFinished := func() error {
		if err := ns.Mounter.MountSensitive(sourcePath, targetPath, fsType, options, sensitiveOptions); err != nil {
			return err
		}

		return nil
	}

	mountNotify := func(err error, duration time.Duration) {
		log.Infof("Retry MountSensitive, waiting %3.2f seconds .....", float64(duration.Seconds()))
	}

	if err := backoff.RetryNotify(checkFinished, mountBackoff, mountNotify); err != nil {
		log.Errorf("Could not finish mount after %3.2f seconds.", float64(mountBackoff.MaxElapsedTime.Seconds()))
		return err
	}

	log.Debugf("Mount successfully. source: %s, target: %s", sourcePath, targetPath)
	return nil
}

func getNodeAddress(ctx context.Context, client clientset.Interface) ([]string, error) {
	ips := []string{}
	nodes, err := client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Errorf("Failed to list nodes, err: %v", err)
		return nil, err
	}

	for _, node := range nodes.Items {
		for _, address := range node.Status.Addresses {
			if address.Type == "InternalIP" {
				ips = append(ips, address.Address)
			}
		}
	}

	if len(ips) == 0 {
		return nil, fmt.Errorf("Empty results")
	}
	return ips, nil
}

// force skips the rules-already-present shortcut. DSM regenerates the NFS
// export table as a side effect of saving, and a mount that fails with "No
// such file or directory" means this share's export entry is gone even though
// the saved rules still read back fine -- concurrent saves of other shares
// regenerate the table from state that misses this one. Re-saving is the only
// API-level way to put the entry back.
func (ns *nodeServer) setNFSVolumePrivilege(sourcePath string, hostnames []string, authType utils.AuthType, force bool) error {
	// NFSTODO: fix the parsing rule
	s := strings.Split(strings.TrimPrefix(sourcePath, "//"), "/")
	if len(s) != 2 {
		return fmt.Errorf("Failed to parse dsmIp and shareName from source path")
	}
	dsmIp, shareName := s[0], s[1]

	dsm, err := ns.dsmService.GetDsm(dsmIp)
	if err != nil {
		return fmt.Errorf("Failed to get DSM[%s]", dsmIp)
	}

	priv := webapi.SharePrivilege{
		ShareName: shareName,
	}

	for _, hostname := range hostnames {
		priv.Rule = append(priv.Rule, webapi.PrivilegeRule{
			Async:      true,
			Client:     hostname,
			Crossmnt:   true,
			Insecure:   true,
			Privilege:  string(authType),
			RootSquash: "root",
			SecurityFlavor: webapi.SecurityFlavor{
				Kerbros:          false,
				KerbrosIntegrity: false,
				KerbrosPrivacy:   false,
				Sys:              true,
			},
		})
	}

	// Every node stages with the same rule set, because the clients are all of
	// the cluster's node IPs rather than this node's. Writing it once per node
	// per mount is therefore N-1 redundant writes, and DSM's save is not
	// protected by a lock -- concurrent saves can report success without taking
	// effect, and they do not only interfere per share: in a standalone repro,
	// twenty saves against twenty *different* shares still lost rules.
	//
	// So the cheapest thing that helps is to not write at all when the rules are
	// already there. Reading is safe to do concurrently (twelve parallel loads
	// were tested clean), which leaves at most one writer per share instead of
	// one per node.
	if force {
		// Skip the shortcut: the point of this save is the export-table
		// regeneration, not the rules.
	} else if current, err := dsm.ShareNfsPrivilegeLoad(shareName); err != nil {
		// Fall through and save: failing to read is not a reason to skip
		// setting up the export the mount is about to depend on.
		log.Infof("Couldn't read the current NFS privilege of share(%s), saving anyway: %v", shareName, err)
	} else if len(missingNfsPrivilegeClients(current, priv)) == 0 {
		log.Debugf("NFS privilege of share(%s) already grants every node, skipping save", shareName)
		return nil
	}

	err = dsm.ShareNfsPrivilegeSave(priv)
	if err != nil {
		log.Printf("Failed to save share NFS privilege. Priv:%v. %v", priv, err)
		return err
	}
	return nil
}

// missingNfsPrivilegeClients returns the clients in want that current does not
// already grant the same access to. It matches the check DSM's own rules are
// verified against after a save.
func missingNfsPrivilegeClients(current, want webapi.SharePrivilege) []string {
	granted := make(map[string]string, len(current.Rule))
	for _, rule := range current.Rule {
		granted[rule.Client] = rule.Privilege
	}

	var missing []string
	for _, rule := range want.Rule {
		if granted[rule.Client] != rule.Privilege {
			missing = append(missing, rule.Client)
		}
	}
	return missing
}

func (ns *nodeServer) setSMBVolumePermission(sourcePath string, userName string, authType utils.AuthType) error {
	s := strings.Split(strings.TrimPrefix(sourcePath, "//"), "/")
	if len(s) != 2 {
		return fmt.Errorf("Failed to parse dsmIp and shareName from source path")
	}
	dsmIp, shareName := s[0], s[1]

	dsm, err := ns.dsmService.GetDsm(dsmIp)
	if err != nil {
		return fmt.Errorf("Failed to get DSM[%s]", dsmIp)
	}

	permission := webapi.SharePermission{
		Name: userName,
	}
	switch authType {
	case utils.AuthTypeReadWrite:
		permission.IsWritable = true
	case utils.AuthTypeReadOnly:
		permission.IsReadonly = true
	case utils.AuthTypeNoAccess:
		permission.IsDeny = true
	default:
		return fmt.Errorf("Unknown auth type: %s", string(authType))
	}

	permissions := append([]*webapi.SharePermission{}, &permission)
	spec := webapi.SharePermissionSetSpec{
		Name:          shareName,
		UserGroupType: models.UserGroupTypeLocalUser,
		Permissions:   permissions,
	}

	return dsm.SharePermissionSet(spec)
}

// growFilesystemIfNeeded grows the filesystem to fill its device.
//
// A volume restored or cloned into a larger PVC gets a device of the requested
// size but a filesystem that is still the size of the source, because the copy
// includes the filesystem as it was. Nothing else grows it: kubelet only calls
// NodeExpandVolume when a PVC is resized, and this volume was never resized --
// it was created large. So the first stage is where it has to happen.
//
// A no-op when the filesystem already fills the device, which is every volume
// that was not restored from a smaller source.
func (ns *nodeServer) growFilesystemIfNeeded(devicePath, mountPath string) error {
	resizer := mount.NewResizeFs(ns.Mounter.Exec)

	needed, err := resizer.NeedResize(devicePath, mountPath)
	if err != nil {
		return fmt.Errorf("couldn't tell whether the filesystem on %s needs to grow: %w", devicePath, err)
	}
	if !needed {
		return nil
	}

	log.Infof("Filesystem on %s is smaller than the device, growing it to fill %s", devicePath, mountPath)
	if _, err := resizer.Resize(devicePath, mountPath); err != nil {
		return fmt.Errorf("failed to grow the filesystem on %s: %w", devicePath, err)
	}
	return nil
}

// stageAttempt is what one stage call has done that a failure has to undo.
type stageAttempt struct {
	// iqn and lun are the target of the volume once DSM has named it; empty iqn
	// means the stage never got as far as a login.
	iqn string
	lun int
	// recordBefore is whether the volume had a stage record when this call started:
	// an earlier stage of it may have left the node logged in.
	recordBefore bool
	// sessionBefore is whether the node already had a session with the target when
	// this call started. Such a session is not this call's to end: another
	// volume may be using the target, and the volume lock only serializes the
	// operations on one volume.
	sessionBefore bool
	// sessionOpened is whether this call logged in, which it also does next to a
	// session from before if that is on another portal.
	sessionOpened bool
	// mounted is whether this call mounted the staging path.
	mounted bool
}

func (ns *nodeServer) nodeStageISCSIVolume(ctx context.Context, spec *models.NodeStageVolumeSpec) (*csi.NodeStageVolumeResponse, error) {
	// if block mode, skip mount
	if spec.VolumeCapability.GetBlock() != nil {
		return &csi.NodeStageVolumeResponse{}, nil
	}

	attempt := &stageAttempt{recordBefore: ns.stageRecords.exists(spec.VolumeId)}
	resp, err := ns.stageISCSIVolume(spec, attempt)
	if err != nil {
		return nil, ns.failedStageStatus(spec.VolumeId, err, ns.rollbackFailedStage(spec, attempt))
	}
	return resp, nil
}

// failedStageStatus is the answer of a stage that failed with err and whose
// rollback returned undoErr.
//
// After an error it takes as final kubelet forgets that the volume may be half
// attached, also if an earlier error said so, and may never unstage it. So no
// answer may be final while an unstage is needed: when the rollback couldn't
// finish, or when the volume has a stage record. That is then the record of an
// earlier stage, which this one may have failed too early to do anything about.
func (ns *nodeServer) failedStageStatus(volumeId string, err, undoErr error) error {
	if !isFinalForKubelet(status.Code(err)) {
		return err
	}
	if undoErr != nil {
		return status.Errorf(codes.Unavailable, "%s; what the stage did couldn't be undone: %v", status.Convert(err).Message(), undoErr)
	}
	if ns.stageRecords.exists(volumeId) {
		return status.Errorf(codes.Unavailable, "%s; the volume has a stage record, so the node may still be logged in to its target",
			status.Convert(err).Message())
	}
	return err
}

// isFinalForKubelet says whether kubelet takes a failed stage with this code as
// not having done anything (isFinalError in its volume/csi/csi_client.go).
func isFinalForKubelet(code codes.Code) bool {
	switch code {
	case codes.Canceled, codes.DeadlineExceeded, codes.Unavailable, codes.ResourceExhausted, codes.Aborted:
		return false
	}
	return true
}

// rollbackFailedStage undoes what a failed stage left behind. kubelet takes an
// error from NodeStageVolume other than a retryable one as final and does not
// necessarily call NodeUnstageVolume afterwards, so nothing may be left for an
// unstage to clean up.
//
// When anything cannot be undone the stage record is kept, which is what lets a
// later unstage finish the job even once DSM has lost the volume. The error says
// what was in the way.
func (ns *nodeServer) rollbackFailedStage(spec *models.NodeStageVolumeSpec, a *stageAttempt) error {
	if a.iqn == "" {
		return nil
	}
	volumeId := spec.VolumeId

	if a.mounted {
		if err := ns.Mounter.Interface.Unmount(spec.StagingTargetPath); err != nil {
			log.Warnf("Keeping the stage record of volume[%s]; couldn't unmount %s after its stage failed: %v",
				volumeId, spec.StagingTargetPath, err)
			return err
		}
	}

	if a.sessionBefore && (a.recordBefore || a.sessionOpened) {
		// One of them is this call's own, or may be the one an earlier stage of this
		// volume couldn't end. A logout ends them all, so it is left to the unstage.
		log.Infof("Keeping the stage record of volume[%s]; the node was already logged in to target[%s] "+
			"before the stage, so that is not ended here", volumeId, a.iqn)
		return fmt.Errorf("the node was already logged in to target[%s] before the stage", a.iqn)
	}
	if a.sessionBefore {
		// Without a record from before it is not known to be this volume's, and another
		// volume on the target may be in use. Leaving a record, or making kubelet
		// unstage this volume, would end in a logout of that one.
		log.Infof("The node was already logged in to target[%s] before volume[%s] was first staged, so that is left alone",
			a.iqn, volumeId)
		if err := ns.stageRecords.remove(volumeId); err != nil {
			log.Warnf("Couldn't remove the stage record of volume[%s] after its stage failed: %v", volumeId, err)
		}
		return nil
	}

	loggedIn, err := ns.tools.hasSession(a.iqn, "")
	if err == nil && loggedIn {
		// The session is this call's own, made by the login that went on to fail.
		if err = ns.flushTarget(a.iqn, a.lun); err == nil {
			err = ns.tools.iscsiadm_logout(a.iqn)
		}
	}
	if err != nil {
		log.Warnf("Keeping the stage record of volume[%s]; can't tell that it is logged out of target[%s] after its stage failed: %v",
			volumeId, a.iqn, err)
		return err
	}

	// Also without a session: the discovery before the login has already filed node
	// records for the target, and iscsid would retry the login from them for good.
	if err := ns.tools.iscsiadm_delete_node(a.iqn); err != nil {
		log.Warnf("Keeping the stage record of volume[%s]; couldn't delete the node records of target[%s] after its stage failed: %v",
			volumeId, a.iqn, err)
		return err
	}

	if err := ns.stageRecords.remove(volumeId); err != nil {
		log.Warnf("Couldn't remove the stage record of volume[%s] after its stage failed: %v", volumeId, err)
	}
	return nil
}

// stageISCSIVolume does the work of staging a filesystem volume. It notes in
// attempt what it has done that would have to be undone if it fails.
func (ns *nodeServer) stageISCSIVolume(spec *models.NodeStageVolumeSpec, attempt *stageAttempt) (*csi.NodeStageVolumeResponse, error) {
	// Run before the login, not after: a stage that fails from the login onwards
	// can still leave the node logged in, and kubelet may well never unstage it.
	//
	// Not being able to write the record is not a reason to refuse the volume. It
	// only matters in the rare case of a volume that disappears from DSM before it
	// is unstaged.
	targetKnown := func(iqn string, lun int, hasSession bool) {
		attempt.iqn, attempt.lun, attempt.sessionBefore = iqn, lun, hasSession

		if err := ns.stageRecords.write(iscsiStageRecord{
			VolumeId:     spec.VolumeId,
			Iqn:          iqn,
			MappingIndex: lun,
		}); err != nil {
			log.Warnf("Couldn't record target[%s] of volume[%s] at %s; if DSM loses the volume before it is unstaged, "+
				"this node will stay logged in to the target: %v",
				iqn, spec.VolumeId, ns.stageRecords.path(spec.VolumeId), err)
		}
	}

	iscsiDevPaths, iqn, lun, err := ns.loginTarget(spec.VolumeId, targetKnown, &attempt.sessionOpened)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	volumeMountPath := getVolumeMountPath(iscsiDevPaths)
	if volumeMountPath == "" {
		return nil, status.Error(codes.Internal, "Can't get volume mount path")
	}

	if err := verifyIscsiDevice(volumeMountPath, iqn, lun, sysfsRoot); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	notMount, err := ns.Mounter.Interface.IsLikelyNotMountPoint(spec.StagingTargetPath)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	if !notMount {
		return &csi.NodeStageVolumeResponse{}, nil
	}

	fsType := spec.VolumeCapability.GetMount().GetFsType()
	options := append([]string{"rw"}, spec.VolumeCapability.GetMount().GetMountFlags()...)
	options = withXfsMountOptions(fsType, options)

	formatOptions := utils.StringToSlice(spec.FormatOptions)

	if err = ns.Mounter.FormatAndMountSensitiveWithFormatOptions(volumeMountPath, spec.StagingTargetPath, fsType, options, nil, formatOptions); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	attempt.mounted = true

	if err := ns.growFilesystemIfNeeded(volumeMountPath, spec.StagingTargetPath); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	return &csi.NodeStageVolumeResponse{}, nil
}

func (ns *nodeServer) nodeStageSMBVolume(ctx context.Context, spec *models.NodeStageVolumeSpec, secrets map[string]string) (*csi.NodeStageVolumeResponse, error) {
	if spec.VolumeCapability.GetBlock() != nil {
		return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("SMB protocol only allows 'mount' access type"))
	}

	if spec.Source == "" { //"//<host>/<shareName>"
		return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("Missing 'source' field"))
	}

	if secrets == nil {
		return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("Missing secrets for node staging volume"))
	}

	username := strings.TrimSpace(secrets["username"])
	password := strings.TrimSpace(secrets["password"])
	domain := strings.TrimSpace(secrets["domain"])

	// set permission to access the share
	if err := ns.setSMBVolumePermission(spec.Source, username, utils.AuthTypeReadWrite); err != nil {
		return nil, status.Error(codes.Internal, fmt.Sprintf("Failed to set permission, source: %s, err: %v", spec.Source, err))
	}

	// create mount point if not exists
	targetPath := spec.StagingTargetPath
	notMount, err := createTargetMountPath(ns.Mounter.Interface, targetPath, false)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !notMount {
		log.Infof("NodeStageVolume: %s is already mounted", targetPath)
		return &csi.NodeStageVolumeResponse{}, nil // already mount
	}

	fsType := "cifs"
	options := spec.VolumeCapability.GetMount().GetMountFlags()

	volumeMountGroup := spec.VolumeCapability.GetMount().GetVolumeMountGroup()
	gidPresent, err := checkGidPresentInMountFlags(volumeMountGroup, options)
	if err != nil {
		return nil, err
	}
	if !gidPresent && volumeMountGroup != "" {
		options = append(options, fmt.Sprintf("gid=%s", volumeMountGroup))
	}

	if domain != "" {
		options = append(options, fmt.Sprintf("%s=%s", "domain", domain))
	}
	var sensitiveOptions = []string{fmt.Sprintf("%s=%s,%s=%s", "username", username, "password", password)}
	if err := ns.mountSensitiveWithRetry(spec.Source, targetPath, fsType, options, sensitiveOptions); err != nil {
		return nil, status.Error(codes.Internal,
			fmt.Sprintf("Volume[%s] failed to mount %q on %q. err: %v", spec.VolumeId, spec.Source, targetPath, err))
	}
	return &csi.NodeStageVolumeResponse{}, nil
}

func (ns *nodeServer) nodeStageNFSVolume(ctx context.Context, spec *models.NodeStageVolumeSpec) (*csi.NodeStageVolumeResponse, error) {
	// CreateVolume already rejects this combination; keep the check here for
	// volumes that never went through it, such as pre-provisioned PVs.
	if spec.VolumeCapability.GetBlock() != nil {
		return nil, status.Error(codes.InvalidArgument, "NFS protocol only allows 'mount' access type")
	}

	nodeIps, err := getNodeAddress(ctx, ns.Client)
	if err != nil {
		return nil, status.Error(codes.Internal, fmt.Sprintf("Failed to get node IPs for NFS privilege setting, err: %v", err))
	}

	if err := ns.setNFSVolumePrivilege(spec.Source, nodeIps, utils.AuthTypeReadWrite, false); err != nil {
		return nil, status.Error(codes.Internal, fmt.Sprintf("Failed to set NFS privilege rule, source: %s, err: %v", spec.Source, err))
	}
	return &csi.NodeStageVolumeResponse{}, nil
}

func (ns *nodeServer) nodeStageNVMeVolume(ctx context.Context, spec *models.NodeStageVolumeSpec) (*csi.NodeStageVolumeResponse, error) {
	// if block mode, skip mount
	if spec.VolumeCapability.GetBlock() != nil {
		return &csi.NodeStageVolumeResponse{}, nil
	}

	nvmeDevPaths, err := ns.loginNVMeSubsystem(spec.VolumeId)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	//TODO: multipath
	volumeMountPath := nvmeDevPaths[0]
	if volumeMountPath == "" {
		return nil, status.Error(codes.Internal, "Can't get volume mount path")
	}

	notMount, err := ns.Mounter.Interface.IsLikelyNotMountPoint(spec.StagingTargetPath)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	if !notMount {
		return &csi.NodeStageVolumeResponse{}, nil
	}

	fsType := spec.VolumeCapability.GetMount().GetFsType()
	options := append([]string{"rw"}, spec.VolumeCapability.GetMount().GetMountFlags()...)
	options = withXfsMountOptions(fsType, options)

	formatOptions := utils.StringToSlice(spec.FormatOptions)

	if err = ns.Mounter.FormatAndMountSensitiveWithFormatOptions(volumeMountPath, spec.StagingTargetPath, fsType, options, nil, formatOptions); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	if err := ns.growFilesystemIfNeeded(volumeMountPath, spec.StagingTargetPath); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	return &csi.NodeStageVolumeResponse{}, nil
}

func (ns *nodeServer) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	volumeId, stagingTargetPath, volumeCapability :=
		req.GetVolumeId(), req.GetStagingTargetPath(), req.GetVolumeCapability()

	if volumeId == "" || stagingTargetPath == "" || volumeCapability == nil {
		return nil, status.Error(codes.InvalidArgument,
			"InvalidArgument: Please check volume ID, staging target path and volume capability.")
	}

	if volumeCapability.GetBlock() != nil && volumeCapability.GetMount() != nil {
		return nil, status.Error(codes.InvalidArgument, "Cannot mix block and mount capabilities")
	}

	spec := &models.NodeStageVolumeSpec{
		VolumeId:          volumeId,
		StagingTargetPath: stagingTargetPath,
		VolumeCapability:  volumeCapability,
		Dsm:               req.VolumeContext["dsm"],
		Source:            req.VolumeContext["source"], // filled by CreateVolume response
		FormatOptions:     req.VolumeContext["formatOptions"],
	}

	if !ns.volumeLocks.tryAcquire(volumeId) {
		return nil, status.Errorf(codes.Aborted, "An operation on volume[%s] is already in progress", volumeId)
	}
	defer ns.volumeLocks.release(volumeId)

	switch req.VolumeContext["protocol"] {
	case utils.ProtocolSmb:
		return ns.nodeStageSMBVolume(ctx, spec, req.GetSecrets())
	case utils.ProtocolNfs:
		return ns.nodeStageNFSVolume(ctx, spec)
	case utils.ProtocolNvme:
		return ns.nodeStageNVMeVolume(ctx, spec)
	default:
		return ns.nodeStageISCSIVolume(ctx, spec)
	}
}

func (ns *nodeServer) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	volumeId, stagingTargetPath := req.GetVolumeId(), req.GetStagingTargetPath()

	if volumeId == "" {
		return nil, status.Error(codes.InvalidArgument, "Volume ID missing in request")
	}
	if stagingTargetPath == "" {
		return nil, status.Error(codes.InvalidArgument, "Target path missing in request")
	}

	if !ns.volumeLocks.tryAcquire(volumeId) {
		return nil, status.Errorf(codes.Aborted, "An operation on volume[%s] is already in progress", volumeId)
	}
	defer ns.volumeLocks.release(volumeId)

	notMount, err := mount.IsNotMountPoint(ns.Mounter.Interface, stagingTargetPath)
	if errors.Is(err, fs.ErrNotExist) {
		// Nothing is mounted at a path that is not there. It says nothing about the
		// session, which is still the unstage's to end, so it goes on to the record.
		notMount, err = true, nil
	}
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	// What this volume's target is, in case DSM can no longer say. It has to be
	// settled, and kept, before the unmount: once the unmount is done a retry has
	// nothing to trace the target from but this.
	record, err := ns.stageRecords.read(volumeId)
	if err != nil {
		log.Warnf("Ignoring the unusable stage record at %s: %v", ns.stageRecords.path(volumeId), err)
		record = nil
	}

	var k8sVolume *models.K8sVolumeRespSpec
	haveLookup := false
	if record == nil && !notMount {
		// Volumes staged before the driver wrote records have no record. DSM is asked
		// before anything else is done, as it is the only thing that can say which
		// target this volume has: the mounted device only says what is mounted at
		// the path, which need not be this volume's.
		k8sVolume, err = ns.lookupVolume(volumeId)
		if err != nil {
			return nil, err
		}
		haveLookup = true

		record, err = ns.recordMountedTarget(volumeId, stagingTargetPath, k8sVolume)
		if err != nil {
			return nil, err
		}
	}

	if !notMount {
		err = ns.Mounter.Interface.Unmount(stagingTargetPath)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}

	if !haveLookup {
		k8sVolume, err = ns.lookupVolume(volumeId)
		if err != nil {
			return nil, err
		}
	}
	if k8sVolume == nil {
		// DSM has forgotten the volume -- deleted behind our back, or by a
		// DeleteVolume that raced this call. Whatever it was logged in to is still
		// logged in, and once this returns success kubelet forgets the volume, so
		// this is the last chance to clean up.
		if err := ns.unstageMissingIscsiVolume(volumeId, stagingTargetPath, record); err != nil {
			return nil, err
		}
	} else if k8sVolume.Protocol == utils.ProtocolIscsi {
		// A session that is still logged in makes DeleteVolume refuse the volume,
		// so a failed logout must not be reported as unstaged: kubelet would stop
		// retrying and nothing would ever end the session.
		// Assume target and lun 1-1 mapping
		if err := ns.logoutTarget(k8sVolume.Target.Iqn, k8sVolume.Target.MappedLuns[0].MappingIndex); err != nil {
			return nil, status.Errorf(codes.Internal,
				"Failed to log out of the target of volume[%s]: %v", volumeId, err)
		}
	} else if k8sVolume.Protocol == utils.ProtocolNvme {
		ns.logoutNVMeSubsystem(k8sVolume.Subsystem.Nqn)
	}

	// Last, and only now that everything above has succeeded: a record removed
	// any earlier would be gone if the teardown had to be retried. It must not be
	// left either, since the record directory is the driver's to keep tidy.
	if err := ns.stageRecords.remove(volumeId); err != nil {
		return nil, status.Errorf(codes.Internal, "Failed to remove the stage record of volume[%s]: %v", volumeId, err)
	}

	return &csi.NodeUnstageVolumeResponse{}, nil
}

// lookupVolume asks DSM for a volume. A lookup that could not say whether the
// volume exists is an error to retry, not "gone": treating that as gone would
// skip the logout of a volume that is still very much there.
func (ns *nodeServer) lookupVolume(volumeId string) (*models.K8sVolumeRespSpec, error) {
	k8sVolume, err := ns.dsmService.GetVolume(volumeId)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable,
			"Couldn't determine whether volume[%s] exists: %v", volumeId, err)
	}
	return k8sVolume, nil
}

// recordMountedTarget works out which target the volume mounted at
// stagingTargetPath has, for a volume that has no record, and records it.
// dsmVolume is what DSM says about the volume, nil if it has none. It returns
// nil if the target cannot be told or is not one to act on, which leaves the
// unstage with nothing to go on, exactly as for a volume staged without a record.
//
// An error means that only the mount says what the target is, and that it could
// not be recorded: unmounting would lose it, so the unstage must not go on.
// Nothing has changed yet, and kubelet will retry.
func (ns *nodeServer) recordMountedTarget(volumeId, stagingTargetPath string, dsmVolume *models.K8sVolumeRespSpec) (*iscsiStageRecord, error) {
	mounted, mountErr := mountedIscsiTarget(ns.Mounter.Interface, stagingTargetPath, sysfsRoot)
	if mountErr != nil {
		log.Debugf("Couldn't tell which iSCSI target backs %s: %v", stagingTargetPath, mountErr)
	}

	if dsmVolume != nil {
		// DSM's word is the volume's target. What is mounted at the path need not be
		// this volume's, and the other target is not this unstage's to touch.
		if dsmVolume.Protocol != utils.ProtocolIscsi || len(dsmVolume.Target.MappedLuns) == 0 {
			return nil, nil
		}
		record := iscsiStageRecord{
			VolumeId:     volumeId,
			Iqn:          dsmVolume.Target.Iqn,
			MappingIndex: dsmVolume.Target.MappedLuns[0].MappingIndex,
		}
		if mountErr == nil && (mounted.Iqn != record.Iqn || mounted.Lun != record.MappingIndex) {
			log.Warnf("The mount at %s of volume[%s] came from target[%s] LUN %d, but DSM says the volume is on target[%s] LUN %d; "+
				"going by DSM, and leaving the other target alone",
				stagingTargetPath, volumeId, mounted.Iqn, mounted.Lun, record.Iqn, record.MappingIndex)
		}
		if err := ns.stageRecords.write(record); err != nil {
			// No reason to leave the volume mounted: DSM has just named the target, and
			// most likely still can if this unstage has to be retried.
			log.Warnf("Couldn't record target[%s] of volume[%s] before unmounting it: %v", record.Iqn, volumeId, err)
		}
		return &record, nil
	}

	if mountErr != nil {
		return nil, nil
	}

	// DSM has forgotten the volume, so the kernel's answer is all there is, and it
	// is for whatever happened to be mounted there. Nothing ties it to this volume
	// -- the IQN is built from a name the node does not have -- so it is only
	// believed for a Synology target, as every one of this driver's is, and, by
	// iscsiTargetOfDevice, only if every path of the device agrees. Where that
	// leaves doubt the volume is left alone: a stale session is a leak, a logout of
	// someone else's target is an outage.
	if !strings.HasPrefix(mounted.Iqn, models.IqnPrefix) {
		log.Warnf("The mount at %s of volume[%s] came from target[%s], which this driver did not create; "+
			"leaving it alone", stagingTargetPath, volumeId, mounted.Iqn)
		return nil, nil
	}

	record := iscsiStageRecord{VolumeId: volumeId, Iqn: mounted.Iqn, MappingIndex: mounted.Lun}
	if err := ns.stageRecords.write(record); err != nil {
		return nil, status.Errorf(codes.Internal,
			"Couldn't record target[%s] of volume[%s] before unmounting it: %v", mounted.Iqn, volumeId, err)
	}
	return &record, nil
}

// unstageMissingIscsiVolume logs out of the target of a volume DSM no longer
// has, if it can be worked out which one that was. An error means the logout
// failed and the unstage should be retried; not knowing the target is not one,
// because nothing can be retried.
func (ns *nodeServer) unstageMissingIscsiVolume(volumeId, stagingTargetPath string, record *iscsiStageRecord) error {
	if record == nil {
		// Nothing to go on: either not an iSCSI volume at all (NVMe volumes have
		// no record either), or one staged before records were kept and no longer
		// mounted, or a raw block volume, for which staging does nothing and so
		// records nothing -- those are not handled here.
		log.Warnf("Volume[%s] is not in DSM and its target is unknown (no stage record at %s, and nothing mounted "+
			"at %s to trace it from); if it was an iSCSI volume, this node may still be logged in to its target",
			volumeId, ns.stageRecords.path(volumeId), stagingTargetPath)
		return nil
	}

	log.Infof("Volume[%s] is not in DSM, logging out of its target[%s] anyway", volumeId, record.Iqn)
	if err := ns.logoutTarget(record.Iqn, record.MappingIndex); err != nil {
		return status.Errorf(codes.Internal, "Failed to log out of target[%s] of volume[%s]: %v", record.Iqn, volumeId, err)
	}
	return nil
}

func (ns *nodeServer) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	volumeId, targetPath, stagingTargetPath := req.GetVolumeId(), req.GetTargetPath(), req.GetStagingTargetPath()

	if volumeId == "" || targetPath == "" || stagingTargetPath == "" {
		return nil, status.Error(codes.InvalidArgument,
			"InvalidArgument: Please check volume ID, target path and staging target path.")
	}

	if req.GetVolumeCapability() == nil {
		return nil, status.Error(codes.InvalidArgument, "Volume capability missing in request")
	}

	if !ns.volumeLocks.tryAcquire(volumeId) {
		return nil, status.Errorf(codes.Aborted, "An operation on volume[%s] is already in progress", volumeId)
	}
	defer ns.volumeLocks.release(volumeId)

	isBlock := req.GetVolumeCapability().GetBlock() != nil // raw block, for iscsi, nvme-tcp protocol
	fsType := req.GetVolumeCapability().GetMount().GetFsType()
	options := []string{}
	if req.GetReadonly() {
		options = append(options, "ro")
	}

	// nfs
	if req.VolumeContext["protocol"] == utils.ProtocolNfs {
		options = append(options, req.GetVolumeCapability().GetMount().GetMountFlags()...)

		var server, baseDir string             //NFSTODO: subDir
		var mountPermissionsUint uint64 = 0750 // default
		for k, v := range req.GetVolumeContext() {
			switch k {
			case "dsm":
				server = v
			case "baseDir":
				baseDir = v
			case "mountPermissions":
				if v != "" {
					var err error
					mountPermissionsUint, err = strconv.ParseUint(v, 8, 32)
					if err != nil {
						return nil, status.Errorf(codes.InvalidArgument, fmt.Sprintf("invalid mountPermissions %s", v))
					}
				}
			}
		}

		if server == "" || baseDir == "" {
			return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("Invalid inputs: server(dsm) and baseDir are required."))
		}
		source := fmt.Sprintf("%s:%s", server, baseDir)

		notMount, err := createTargetMountPathNFS(ns.Mounter.Interface, targetPath, mountPermissionsUint)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if !notMount {
			log.Infof("NodePublishVolume: %s is already mounted", targetPath)
			return &csi.NodePublishVolumeResponse{}, nil
		}

		log.Debugf("NodePublishVolume: volumeId(%v) source(%s) targetPath(%s) mountflags(%v)", volumeId, source, targetPath, options)
		err = ns.Mounter.Mount(source, targetPath, "nfs", options)
		if err != nil && strings.Contains(err.Error(), "No such file or directory") {
			// The server has no export for a share that exists and whose
			// privilege rules read back fine: the export table lost this entry
			// to a concurrent save of another share. Left alone it stays gone
			// until some unrelated share operation regenerates the table, which
			// on a quiet system is never. Re-save the privilege to force the
			// regeneration, then try once more.
			log.Warnf("NFS server has no export for %s although the share should have one; "+
				"re-saving its privilege to regenerate the export table and retrying the mount", source)
			if nodeIps, ipErr := getNodeAddress(ctx, ns.Client); ipErr != nil {
				log.Errorf("Failed to get node IPs to restore the export of %s: %v", source, ipErr)
			} else if saveErr := ns.setNFSVolumePrivilege(
				"//"+server+"/"+path.Base(baseDir), nodeIps, utils.AuthTypeReadWrite, true); saveErr != nil {
				log.Errorf("Failed to re-save the NFS privilege of %s: %v", source, saveErr)
			} else {
				err = ns.Mounter.Mount(source, targetPath, "nfs", options)
			}
		}
		if err != nil {
			if os.IsPermission(err) {
				return nil, status.Error(codes.PermissionDenied, err.Error())
			}
			if strings.Contains(err.Error(), "invalid argument") {
				return nil, status.Error(codes.InvalidArgument, err.Error())
			}
			return nil, status.Error(codes.Internal, err.Error())
		}

		if mountPermissionsUint > 0 {
			if err := chmodIfPermissionMismatch(targetPath, os.FileMode(mountPermissionsUint)); err != nil {
				return nil, status.Error(codes.Internal, err.Error())
			}
		}

		log.Debugf("NFS volume(%s) mount %s on %s succeeded", volumeId, source, targetPath)
		return &csi.NodePublishVolumeResponse{}, nil
	}

	// iscsi & smb
	notMount, err := createTargetMountPath(ns.Mounter.Interface, targetPath, isBlock)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !notMount {
		return &csi.NodePublishVolumeResponse{}, nil
	}

	options = append(options, "bind")

	switch req.VolumeContext["protocol"] {
	case utils.ProtocolSmb:
		if err := ns.Mounter.Interface.Mount(stagingTargetPath, targetPath, "", options); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	case utils.ProtocolNvme:
		nvmeDevPaths, err := ns.loginNVMeSubsystem(volumeId)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}

		volumeMountPath := nvmeDevPaths[0]
		if volumeMountPath == "" {
			return nil, status.Error(codes.Internal, "Can't get volume mount path")
		}

		if isBlock {
			err = ns.Mounter.Interface.Mount(volumeMountPath, targetPath, "", options)
		} else {
			err = ns.Mounter.Interface.Mount(stagingTargetPath, targetPath, fsType, options)
		}
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	default:
		iscsiDevPaths, iqn, lun, err := ns.loginTarget(volumeId, nil, new(bool))
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}

		volumeMountPath := getVolumeMountPath(iscsiDevPaths)
		if volumeMountPath == "" {
			return nil, status.Error(codes.Internal, "Can't get volume mount path")
		}

		if err := verifyIscsiDevice(volumeMountPath, iqn, lun, sysfsRoot); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}

		if isBlock {
			err = ns.Mounter.Interface.Mount(volumeMountPath, targetPath, "", options)
		} else {
			err = ns.Mounter.Interface.Mount(stagingTargetPath, targetPath, fsType, options)
		}
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}

	return &csi.NodePublishVolumeResponse{}, nil
}

func (ns *nodeServer) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	if req.GetVolumeId() == "" { // Not needed, but still a mandatory field
		return nil, status.Error(codes.InvalidArgument, "Volume ID missing in request")
	}

	targetPath := req.GetTargetPath()
	if targetPath == "" {
		return nil, status.Error(codes.InvalidArgument, "Target path missing in request")
	}

	if !ns.volumeLocks.tryAcquire(req.GetVolumeId()) {
		return nil, status.Errorf(codes.Aborted, "An operation on volume[%s] is already in progress", req.GetVolumeId())
	}
	defer ns.volumeLocks.release(req.GetVolumeId())

	if _, err := os.Stat(targetPath); err != nil {
		if os.IsNotExist(err) {
			return &csi.NodeUnpublishVolumeResponse{}, nil
		}
		return nil, status.Errorf(codes.Internal, err.Error())
	}

	notMount, err := mount.IsNotMountPoint(ns.Mounter.Interface, targetPath)

	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	if notMount {
		return &csi.NodeUnpublishVolumeResponse{}, nil
	}

	if err := ns.Mounter.Interface.Unmount(targetPath); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	if err := os.Remove(targetPath); err != nil {
		return nil, status.Errorf(codes.Internal, "Failed to remove target path.")
	}

	return &csi.NodeUnpublishVolumeResponse{}, nil
}

func (ns *nodeServer) NodeGetInfo(ctx context.Context, req *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	log.Debugf("Using default NodeGetInfo, ns.Driver.nodeID = [%s]", ns.Driver.nodeID)

	return &csi.NodeGetInfoResponse{
		NodeId: ns.Driver.nodeID,
	}, nil
}

func (ns *nodeServer) NodeGetCapabilities(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	return &csi.NodeGetCapabilitiesResponse{
		Capabilities: ns.Driver.nsCap,
	}, nil
}

func (ns *nodeServer) NodeGetVolumeStats(ctx context.Context, req *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error) {
	volumeId, volumePath := req.GetVolumeId(), req.GetVolumePath()
	if volumeId == "" || volumePath == "" {
		return nil, status.Error(codes.InvalidArgument, "Invalid Argument")
	}

	k8sVolume, err := ns.dsmService.GetVolume(volumeId)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable,
			"Couldn't determine whether volume[%s] exists: %v", volumeId, err)
	}
	if k8sVolume == nil {
		return nil, status.Error(codes.NotFound,
			fmt.Sprintf("Volume[%s] is not found", volumeId))
	}

	notMount, err := mount.IsNotMountPoint(ns.Mounter.Interface, volumePath)
	if err != nil || notMount {
		return nil, status.Error(codes.NotFound,
			fmt.Sprintf("Volume[%s] does not exist on the %s", volumeId, volumePath))
	}

	if k8sVolume.Protocol == utils.ProtocolSmb || k8sVolume.Protocol == utils.ProtocolNfs {
		return &csi.NodeGetVolumeStatsResponse{
			Usage: []*csi.VolumeUsage{
				&csi.VolumeUsage{
					Total: k8sVolume.SizeInBytes,
					Unit:  csi.VolumeUsage_BYTES,
				},
			},
		}, nil
	}

	// If we are dealing with a LUN use statfs
	statfs := &unix.Statfs_t{}
	err = unix.Statfs(volumePath, statfs)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to get fs info on path %s: %v", req.VolumePath, err)
	}

	// Available is blocks available * fragment size
	available := int64(statfs.Bavail) * int64(statfs.Bsize)

	// Capacity is total block count * fragment size
	capacity := int64(statfs.Blocks) * int64(statfs.Bsize)

	// Usage is block being used * fragment size (aka block size).
	usage := (int64(statfs.Blocks) - int64(statfs.Bfree)) * int64(statfs.Bsize)

	inodes := int64(statfs.Files)
	inodesFree := int64(statfs.Ffree)
	inodesUsed := inodes - inodesFree

	return &csi.NodeGetVolumeStatsResponse{
		Usage: []*csi.VolumeUsage{
			{
				Unit:      csi.VolumeUsage_BYTES,
				Available: available,
				Total:     capacity,
				Used:      usage,
			},
			{
				Unit:      csi.VolumeUsage_INODES,
				Available: inodesFree,
				Total:     inodes,
				Used:      inodesUsed,
			},
		},
	}, nil
}

func (ns *nodeServer) NodeExpandVolume(ctx context.Context, req *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error) {
	volumeId, volumePath := req.GetVolumeId(), req.GetVolumePath()
	sizeInByte, err := getSizeByCapacityRange(req.GetCapacityRange())
	if volumeId == "" || volumePath == "" {
		return nil, status.Error(codes.InvalidArgument, "InvalidArgument: Please check volume ID and volume path.")
	}

	k8sVolume, err := ns.dsmService.GetVolume(volumeId)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable,
			"Couldn't determine whether volume[%s] exists: %v", volumeId, err)
	}
	if k8sVolume == nil {
		return nil, status.Error(codes.NotFound, fmt.Sprintf("Volume[%s] is not found", volumeId))
	}

	if k8sVolume.Protocol == utils.ProtocolSmb || k8sVolume.Protocol == utils.ProtocolNfs {
		return &csi.NodeExpandVolumeResponse{
			CapacityBytes: sizeInByte}, nil
	}

	var volumeMountPath string
	if k8sVolume.Protocol == utils.ProtocolIscsi {
		if err := ns.Initiator.rescan(k8sVolume.Target.Iqn); err != nil {
			return nil, status.Error(codes.Internal, fmt.Sprintf("Failed to rescan. err: %v", err))
		}

		// Assume target and lun 1-1 mapping
		mappingIndex := k8sVolume.Target.MappedLuns[0].MappingIndex
		volumeMountPath, err = ns.tools.getExistedVolumeMountPath(k8sVolume.Target.Iqn, mappingIndex)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "Can't list iSCSI sessions: %v", err)
		}
		if volumeMountPath == "" {
			return nil, status.Error(codes.Internal, "Can't get volume mount path")
		}

	} else if k8sVolume.Protocol == utils.ProtocolNvme {
		subsysNqn := k8sVolume.Subsystem.Nqn
		if subsysNqn == "" {
			return nil, status.Errorf(codes.InvalidArgument, "NVMe subsystem NQN is empty for volume %s", volumeId)
		}

		path := getExistedNvmeDevPath(subsysNqn, volumeId)
		if path == "" {
			return nil, status.Errorf(codes.Internal, "Can't find nvme device path for volume %s", volumeId)
		}
		// rescan is not required for NVMe volume expansion.

		volumeMountPath = path
	}

	if strings.Contains(volumeMountPath, "/dev/mapper") && ns.tools.IsMultipathEnabled() {
		if err := ns.tools.multipath_resize(filepath.Base(volumeMountPath)); err != nil {
			return nil, status.Error(codes.Internal, fmt.Sprintf("Failed to resize multipath device in %s. err: %v", volumeMountPath, err))
		}
	}

	isBlock := req.GetVolumeCapability() != nil && req.GetVolumeCapability().GetBlock() != nil
	if isBlock {
		return &csi.NodeExpandVolumeResponse{
			CapacityBytes: sizeInByte}, nil
	}

	ok, err := mount.NewResizeFs(ns.Mounter.Exec).Resize(volumeMountPath, volumePath)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !ok {
		return nil, status.Error(codes.Internal, "Failed to expand volume filesystem")
	}
	return &csi.NodeExpandVolumeResponse{
		CapacityBytes: sizeInByte}, nil
}
