// Copyright 2026 Synology Inc.

package driver

import (
	"context"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/mount-utils"

	"github.com/SynologyOpenSource/synology-csi/pkg/dsm/webapi"
	"github.com/SynologyOpenSource/synology-csi/pkg/models"
)

const (
	firstDataPortal  = "10.0.1.1:3260"
	secondDataPortal = "10.0.2.1:3260"
)

// loginDsm has one volume, on a DSM with the given dataHosts.
type loginDsm struct {
	dataHostService
}

func (d *loginDsm) GetVolume(volId string) (*models.K8sVolumeRespSpec, error) {
	v := ownedIscsiVolume(testIqn)
	v.DsmIp = d.dsm.Ip
	v.Target.MappedLuns = []webapi.MappedLun{{MappingIndex: 1}}
	return v, nil
}

func newLoginNodeServer(t *testing.T, e *recordingExecutor, dataHosts ...string) *nodeServer {
	tl := newTimeoutTools(t, e, 600)
	return &nodeServer{
		dsmService: &loginDsm{dataHostService{dsm: &webapi.DSM{Ip: testMgmtIp, DataHosts: dataHosts}}},
		Initiator:  &initiatorDriver{tools: tl},
		tools:      tl,
	}
}

// With several dataHosts there are meant to be several paths, whatever is left
// of them when a volume is logged in. A timeout of minutes on the one that is
// left would hold I/O back from the others once they return.
func TestLoginLeavesTheTimeoutAloneWithSeveralDataHosts(t *testing.T) {
	for _, tc := range []struct {
		name       string
		dataHosts  []string
		multipathd bool
		written    bool
	}{
		{"two addresses, one unreachable", []string{"10.0.1.1", "10.0.2.1"}, true, false},
		{"two addresses, multipathd not running", []string{"10.0.1.1", "10.0.2.1"}, false, false},
		{"one address", []string{"10.0.1.1"}, true, true},
	} {
		t.Run(tc.name+"/new login", func(t *testing.T) {
			defer allPortalsReachable(secondDataPortal)()
			newSessionSysfs(t)
			e := multipathExecutor(tc.multipathd)
			e.fail = "--login" // or it would wait for a device that can't appear

			if _, _, _, err := newLoginNodeServer(t, e, tc.dataHosts...).loginTarget("vol-1"); err == nil {
				t.Fatal("expected the login to fail")
			}
			if e.find("--portal "+firstDataPortal+" --login") < 0 {
				t.Errorf("expected a login on %s, ran: %v", firstDataPortal, e.ran)
			}
			if written := e.find("replacement_timeout") >= 0; written != tc.written {
				t.Errorf("node record written = %v, want %v, ran: %v", written, tc.written, e.ran)
			}
		})

		// loginTarget would go on to wait for the device, so this makes its calls.
		t.Run(tc.name+"/already logged in", func(t *testing.T) {
			defer allPortalsReachable(secondDataPortal)()
			fsys := newSessionSysfs(t).session(1, testIqn)
			e := multipathExecutor(tc.multipathd)
			e.sessionOutput = "tcp: [1] " + firstDataPortal + ",1 " + testIqn + " (non-flash)"
			ns := newLoginNodeServer(t, e, tc.dataHosts...)

			portals := ns.getPortals(testMgmtIp)
			tune := ns.tools.mayTuneReplacementTimeout(testIqn, ns.dataHosts(testMgmtIp), portals)
			if err := ns.Initiator.login(testIqn, portals[0], tune); err != nil {
				t.Fatal(err)
			}

			wantTmo := "120"
			if tc.written {
				wantTmo = "600"
			}
			if got := fsys.recoveryTmo(1); got != wantTmo {
				t.Errorf("recovery_tmo = %q, want %q", got, wantTmo)
			}
			if written := e.find("replacement_timeout") >= 0; written != tc.written {
				t.Errorf("node record written = %v, want %v, ran: %v", written, tc.written, e.ran)
			}
		})
	}
}

// Which portals to log in through depends on the sessions there are, so nothing
// is done on a guess. Only the first listing fails: a later one that works must
// not be what stops the login.
func TestStageAndPublishStopWhenTheSessionsCannotBeListed(t *testing.T) {
	block := &csi.VolumeCapability{AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}}}
	mnt := &csi.VolumeCapability{AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}}}
	for name, call := range map[string]func(ns *nodeServer, dir string) error{
		"stage": func(ns *nodeServer, dir string) error {
			_, err := ns.NodeStageVolume(context.Background(), &csi.NodeStageVolumeRequest{
				VolumeId: "vol-1", StagingTargetPath: dir, VolumeCapability: mnt})
			return err
		},
		"publish": func(ns *nodeServer, dir string) error {
			_, err := ns.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
				VolumeId: "vol-1", StagingTargetPath: dir, TargetPath: filepath.Join(dir, "target"), VolumeCapability: block})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			newSessionSysfs(t)
			e := &recordingExecutor{fail: "-m session"}
			lists := 0
			tl := NewTools(&hookExecutor{recordingExecutor: e, before: func(args []string) {
				if strings.Join(args, " ") == "-m session" {
					if lists++; lists > 1 {
						e.fail = "--login" // or it would wait for a device that can't appear
					}
				}
			}})
			ns := newLoginNodeServer(t, e, "10.0.1.1")
			ns.tools, ns.Initiator = tl, &initiatorDriver{tools: tl}
			ns.Mounter = &mount.SafeFormatAndMount{Interface: mount.NewFakeMounter(nil)}

			err := call(ns, t.TempDir())
			if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "list the sessions") {
				t.Errorf("expected Internal about the session list, got %v", err)
			}
			if len(e.ran) != 1 {
				t.Errorf("expected nothing but the session listing, ran: %v", e.ran)
			}
		})
	}
}

// An unstage goes on to the node records when the sessions can't be listed, as
// it did when that was read as having none.
func TestLogoutStillRemovesTheNodeRecordsWhenSessionsCannotBeListed(t *testing.T) {
	e := &recordingExecutor{fail: "-m session"}
	if err := newTestInitiator(e).logout(testIqn); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if e.find("-o delete") < 0 {
		t.Errorf("expected the node records to be removed, ran: %v", e.ran)
	}
}

// The startup pass sees one live session either way, so only the configuration
// can tell a path of several from the only one.
func TestStartupLeavesTheTimeoutAloneWithSeveralDataHosts(t *testing.T) {
	for _, tc := range []struct {
		name      string
		dataHosts []string
		written   bool
	}{
		{"two addresses", []string{"10.0.1.1", "10.0.2.1"}, false},
		{"one address", []string{"10.0.1.1"}, true},
		{"no dataHosts", nil, true},
	} {
		for _, recovering := range []bool{false, true} {
			name := tc.name + "/up"
			if recovering {
				name = tc.name + "/recovering"
			}
			t.Run(name, func(t *testing.T) {
				fsys := newSessionSysfs(t).session(1, testIqn)
				e := &recordingExecutor{sessionOutput: sessionLine(testIqn)}
				tl := newTimeoutTools(t, e, 600)
				wantTmo := "120"
				if recovering {
					tl.tuning.writeSysfs = func(string, string) error { return syscall.EBUSY }
				} else if tc.written {
					wantTmo = "600"
				}
				volume := ownedIscsiVolume(testIqn)
				volume.DsmIp = testMgmtIp
				dsm := &fakeDsm{
					lists:     []fakeListing{{volumes: []*models.K8sVolumeRespSpec{volume}}},
					dataHosts: map[string][]string{testMgmtIp: tc.dataHosts},
				}

				tl.reconcileIscsiSessions(dsm.owned)

				if written := e.find("replacement_timeout") >= 0; written != tc.written {
					t.Errorf("node record written = %v, want %v, ran: %v", written, tc.written, e.ran)
				}
				if got := fsys.recoveryTmo(1); got != wantTmo {
					t.Errorf("recovery_tmo = %q, want %q", got, wantTmo)
				}
				tl.tuning.mu.Lock()
				defer tl.tuning.mu.Unlock()
				if retrying := len(tl.tuning.retrying) > 0; retrying != (tc.written && recovering) {
					t.Errorf("retry started = %v, want %v", retrying, tc.written && recovering)
				}
			})
		}
	}
}

// A NAS configured under two hosts lists each volume twice. One entry with
// several dataHosts is enough to leave the target alone, in either order.
func TestStartupLeavesOutATargetListedUnderTwoHosts(t *testing.T) {
	several, plain := ownedIscsiVolume(testIqn), ownedIscsiVolume(testIqn)
	several.DsmIp, plain.DsmIp = "10.0.0.1", "10.0.0.2"
	for _, volumes := range [][]*models.K8sVolumeRespSpec{{several, plain}, {plain, several}} {
		dsm := &fakeDsm{
			lists:     []fakeListing{{volumes: volumes}},
			dataHosts: map[string][]string{several.DsmIp: {"10.0.1.1", "10.0.2.1"}},
		}
		if got, err := dsm.owned(); err != nil || len(got) != 0 {
			t.Errorf("owned with %s listed first = %v, %v, want none", volumes[0].DsmIp, got, err)
		}
	}
}
