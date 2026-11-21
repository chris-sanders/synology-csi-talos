// Copyright 2025 Synology Inc.

package driver

import (
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// loginCreatesSession makes the executor report a session for iqn from the
// moment iscsiadm is asked to log in, the way a login that works does.
func loginCreatesSession(e *recordingExecutor, iqn string) {
	e.onCommand = func(line string) {
		if strings.Contains(line, "--login") {
			e.sessionOutput = sessionLine(iqn)
		}
	}
}

// kubelet takes an Internal error from NodeStageVolume as final and does not
// have to call NodeUnstageVolume, so a stage that logged in and then failed has
// to end that session itself.
func TestFailedStageEndsTheSessionItCreated(t *testing.T) {
	e := &recordingExecutor{}
	loginCreatesSession(e, recordedIqn)
	v := newStagedVolume(t, "", e, &stagedVolumeService{volume: stagedIscsiVolume(recordedIqn)})

	wantCode(t, v.stage(), codes.Internal) // logged in, but no device appears to mount
	wantLoggedOut(t, e, recordedIqn)
	if v.recordExists() {
		t.Error("the record has to be gone once the stage has undone its login")
	}
}

// kubelet only owes the unstage that ends the session after an error it does not
// take as final, and it drops the idea if a retry then fails with one that it does.
func TestFailedStageThatStaysLoggedInIsNotFinal(t *testing.T) {
	for name, e := range map[string]*recordingExecutor{
		"logout fails":                          {fail: "--logout"},
		"a session still uses the node records": {fail: "-o delete", failStatus: 15},
	} {
		t.Run(name, func(t *testing.T) {
			loginCreatesSession(e, recordedIqn)
			v := newStagedVolume(t, "", e, &stagedVolumeService{volume: stagedIscsiVolume(recordedIqn)})

			for _, attempt := range []string{"first", "retried"} {
				err := v.stage()
				wantCode(t, err, codes.Unavailable)
				if !strings.Contains(err.Error(), "device path") {
					t.Errorf("%s stage: the error does not say why the stage failed: %v", attempt, err)
				}
				if !v.recordExists() {
					t.Fatalf("%s stage: the record was removed although the session is still there", attempt)
				}
			}
		})
	}
}

// An unstage tries once more to delete them, and then only warns.
func TestFailedStageKeepsTheRecordWhenItCannotRemoveTheNodeRecordsOfItsSession(t *testing.T) {
	e := &recordingExecutor{fail: "-o delete"}
	loginCreatesSession(e, recordedIqn)
	v := newStagedVolume(t, "", e, &stagedVolumeService{volume: stagedIscsiVolume(recordedIqn)})

	wantCode(t, v.stage(), codes.Unavailable)
	if !v.recordExists() {
		t.Error("the record was removed although the node records are still there")
	}
	deletes := 0
	for _, line := range e.ran {
		if strings.Contains(line, "-o delete") {
			deletes++
		}
	}
	if deletes != 1 {
		t.Errorf("tried to delete the node records %d times, ran: %v", deletes, e.ran)
	}

	if err := v.unstage(); err != nil {
		t.Fatalf("unstage: %v", err)
	}
	if v.recordExists() {
		t.Error("the record is still there after the unstage")
	}
}

// A session from before is not the stage's to end. Without a record it is another
// volume's as far as the stage knows, here that of a second LUN on the target, which
// is mounted. An unstage of this volume would log that one out too, so kubelet must
// not be made to owe one. With a record it may be left from an earlier stage of this
// volume, and an unstage is what ends it.
func TestFailedStageOfAVolumeWhoseTargetHasASession(t *testing.T) {
	for _, tc := range []struct {
		name   string
		record string // of this volume, from before
		want   codes.Code
	}{
		{"no record", "", codes.Internal},
		{"record", `{"volumeId":"` + missingVolId + `","iqn":"` + recordedIqn + `","mappingIndex":1}`, codes.Unavailable},
		{"unusable record", "{", codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &recordingExecutor{sessionOutput: sessionLine(recordedIqn)}
			v := newStagedVolume(t, "", e, &stagedVolumeService{volume: stagedIscsiVolume(recordedIqn)})
			other := iscsiStageRecord{VolumeId: "vol-mounted", Iqn: recordedIqn, MappingIndex: 2}
			v.writeRecord(t, other)
			if tc.record != "" {
				v.writeRawRecord(t, tc.record)
			}

			for i := 0; i < 2; i++ { // the retry must not take the first one's record for its own
				wantCode(t, v.stage(), tc.want)
			}

			if e.find("--logout") >= 0 || e.find("-o delete") >= 0 {
				t.Errorf("ended a session the stage did not create, ran: %v", e.ran)
			}
			if v.recordExists() != (tc.record != "") {
				t.Errorf("record exists = %v", v.recordExists())
			}
			if rec, err := v.ns.stageRecords.read(other.VolumeId); err != nil || rec == nil {
				t.Errorf("the other volume's record is gone: %v, %v", rec, err)
			}
		})
	}
}

// Next to a session on another portal a stage makes one of its own. A logout would
// end both, so it is left to an unstage, which is then owed even without a record
// from before. If the login fails there is nothing of this stage to end.
func TestFailedStageThatOpensASecondSession(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail string
		want codes.Code
	}{
		{"device missing", "", codes.Unavailable},
		{"login fails", "--login", codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer allPortalsReachable()()
			e := multipathExecutor(true)
			e.sessionOutput, e.fail = "tcp: [1] 10.0.2.1:3260,1 "+recordedIqn+" (non-flash)", tc.fail
			v := newStagedVolume(t, "", e, &stagedVolumeService{
				volume: stagedIscsiVolume(recordedIqn), dataHosts: []string{"10.0.1.1", "10.0.2.1"}})

			wantCode(t, v.stage(), tc.want)
			if e.find("--login") < 0 {
				t.Fatalf("expected a login on the second portal, ran: %v", e.ran)
			}
			if e.find("--logout") >= 0 || e.find("-o delete") >= 0 {
				t.Errorf("ended the session from before too, ran: %v", e.ran)
			}
			if owed := tc.want == codes.Unavailable; v.recordExists() != owed {
				t.Errorf("record exists = %v", v.recordExists())
			}
		})
	}
}

// Once a stage has left the node logged in, an unstage is owed until there has been
// one. kubelet forgets that at the first final error, so no retry may end in one,
// however early it fails.
func TestRetryOfAStageThatCouldNotCleanUpIsNotFinal(t *testing.T) {
	for _, tc := range []struct {
		name string
		// retry makes the next stage fail.
		retry func(v *stagedVolume)
		// gone is whether DSM has lost the volume.
		gone bool
		says string
	}{
		{"lookup fails", func(v *stagedVolume) { v.svc.volume, v.svc.err = nil, errListIncomplete }, false, "Couldn't determine"},
		{"volume not found", func(v *stagedVolume) { v.svc.volume = nil }, true, "is not found"},
		{"no portals", func(v *stagedVolume) { v.svc.dsmErr = errListIncomplete }, false, "Failed to get portals"},
		{"sessions can't be listed", func(v *stagedVolume) { v.e.fail = "-m session" }, false, "Failed to list the sessions"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &recordingExecutor{fail: "--logout"}
			loginCreatesSession(e, recordedIqn)
			v := newStagedVolume(t, "", e, &stagedVolumeService{volume: stagedIscsiVolume(recordedIqn)})
			wantCode(t, v.stage(), codes.Unavailable)

			tc.retry(v)
			err := v.stage()
			wantCode(t, err, codes.Unavailable)
			if msg := status.Convert(err).Message(); !strings.Contains(strings.SplitN(msg, ";", 2)[0], tc.says) {
				t.Errorf("message %q doesn't start with what went wrong, %q", msg, tc.says)
			}
			if !v.recordExists() {
				t.Fatal("the record is gone although the session is still there")
			}

			e.fail, e.ran = "", nil
			v.svc.err = nil
			if !tc.gone {
				v.svc.volume = stagedIscsiVolume(recordedIqn)
			}
			if err := v.unstage(); err != nil {
				t.Fatalf("unstage: %v", err)
			}
			wantLoggedOut(t, e, recordedIqn)
			if v.recordExists() {
				t.Error("the record is still there after the unstage")
			}
		})
	}
}

// Without a record nothing is owed, and the answer stays what it was.
func TestStageThatFailsBeforeItsLoginKeepsItsCode(t *testing.T) {
	v := newStagedVolume(t, "", &recordingExecutor{}, &stagedVolumeService{})

	wantCode(t, v.stage(), codes.Internal)
}

// The unstage that such an answer asks for has to get through when it turns out
// that nothing was left, or the volume would be stuck on the node.
func TestUnstageOfARecordedVolumeWithNothingLeftSucceeds(t *testing.T) {
	for name, record := range map[string]string{
		"record":          `{"volumeId":"` + missingVolId + `","iqn":"` + recordedIqn + `","mappingIndex":1}`,
		"unusable record": "{",
	} {
		t.Run(name, func(t *testing.T) {
			e := &recordingExecutor{fail: "-m node", failStatus: 21, failOutput: "iscsiadm: No records found"}
			v := newStagedVolume(t, "", e, &stagedVolumeService{})
			v.writeRawRecord(t, record)

			wantCode(t, v.stage(), codes.Unavailable)
			if err := v.unstage(); err != nil {
				t.Fatalf("unstage: %v", err)
			}
			if v.recordExists() {
				t.Error("the record is still there")
			}
		})
	}
}

// Discovery files a node record for every target the NAS advertises, and the
// login for this one then fails. With no session there is still a record of the
// target, which iscsid would keep retrying, so it must go before the stage
// forgets which target it was.
func TestFailedLoginRemovesTheNodeRecordsOfItsTargetOnly(t *testing.T) {
	e := &recordingExecutor{fail: "--login"}
	v := newStagedVolume(t, "", e, &stagedVolumeService{volume: stagedIscsiVolume(recordedIqn)})

	if err := v.stage(); err == nil {
		t.Fatal("expected the stage to fail")
	}
	if e.find("--targetname "+recordedIqn+" -o delete") < 0 {
		t.Fatalf("the stage dropped its record without deleting discovery's node records, ran: %v", e.ran)
	}
	if e.find("--logout") >= 0 {
		t.Errorf("logged out although there was no session, ran: %v", e.ran)
	}
	for _, line := range e.ran {
		if strings.Contains(line, "-o delete") && !strings.Contains(line, "--targetname "+recordedIqn) {
			t.Errorf("deleted node records of another target: %s", line)
		}
	}
	if v.recordExists() {
		t.Error("the record has to be gone once the node records are")
	}
}

func TestFailedLoginKeepsTheRecordWhenTheNodeRecordsCannotBeRemoved(t *testing.T) {
	// Fails the login and the delete alike.
	e := &recordingExecutor{fail: "-m node --targetname"}
	v := newStagedVolume(t, "", e, &stagedVolumeService{volume: stagedIscsiVolume(recordedIqn)})

	wantCode(t, v.stage(), codes.Unavailable)
	if e.find("-o delete") < 0 {
		t.Fatalf("expected an attempt to delete the node records, ran: %v", e.ran)
	}
	if !v.recordExists() {
		t.Error("the record was removed although the node records are still there")
	}
}

// iscsiadm reports "no records" as an error of its own, and that is what the
// cleanup was after.
func TestFailedLoginDropsTheRecordWhenThereAreNoNodeRecordsToRemove(t *testing.T) {
	e := &recordingExecutor{fail: "-m node --targetname", failStatus: 21, failOutput: "iscsiadm: No records found"}
	v := newStagedVolume(t, "", e, &stagedVolumeService{volume: stagedIscsiVolume(recordedIqn)})

	if err := v.stage(); err == nil {
		t.Fatal("expected the stage to fail")
	}
	if v.recordExists() {
		t.Error("the record was kept although there were no node records to remove")
	}
}
