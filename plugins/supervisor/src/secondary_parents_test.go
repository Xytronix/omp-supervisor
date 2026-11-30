package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLinkedParentsArgParsesStringsAndObjects(t *testing.T) {
	args := map[string]any{
		"secondary_parents": []any{
			"root-b",
			map[string]any{"root_session_id": "root-c", "session_id": "sess-c"},
		},
	}
	parents, err := linkedParentsArg(args, "secondary_parents")
	if err != nil {
		t.Fatalf("linkedParentsArg: %v", err)
	}
	if len(parents) != 2 || parents[0].RootSessionID != "root-b" || parents[1].RootSessionID != "root-c" || parents[1].SessionID != "sess-c" {
		t.Fatalf("parsed parents: %+v", parents)
	}
	if _, err := linkedParentsArg(map[string]any{"secondary_parents": "root-b"}, "secondary_parents"); err != nil {
		t.Fatalf("bare string should parse: %v", err)
	}
	if _, err := linkedParentsArg(map[string]any{"secondary_parents": []any{map[string]any{"session_id": "x"}}}, "secondary_parents"); err == nil {
		t.Fatal("missing root_session_id accepted")
	}
	if _, err := linkedParentsArg(map[string]any{"secondary_parents": 42}, "secondary_parents"); err == nil {
		t.Fatal("non-array accepted")
	}
}

func TestMergeSecondaryParentsDedupesAndDropsOwner(t *testing.T) {
	merged := mergeSecondaryParents(nil,
		[]JobParent{
			{RootSessionID: "owner-root"},
			{RootSessionID: "root-b"},
			{RootSessionID: "root-b", SessionID: "sess-b"},
		}, "owner-root")
	if len(merged) != 1 || merged[0].RootSessionID != "root-b" {
		t.Fatalf("merged: %+v", merged)
	}
	if merged[0].SessionID != "sess-b" {
		t.Fatalf("duplicate did not merge session id: %+v", merged[0])
	}
}

func TestHandleLinkRequiresOwnerIdentity(t *testing.T) {
	newTestStores(t)
	job, _ := readyCaptureJob(t, "sub_link_owner")

	bad := ackArgs(job)
	bad["parent_session_id"] = "intruder"
	bad["secondary_parents"] = []any{"root-b"}
	res, payload := callTool(t, handleLink, bad)
	if !res.IsError || !strings.Contains(payload["__error_text"].(string), "does not match") {
		t.Fatalf("foreign identity linked: %v", payload)
	}
	if len(job.SecondaryParents) != 0 {
		t.Fatal("foreign identity mutated secondary_parents")
	}
}

func TestHandleLinkAddsSecondaryParentsAndPersists(t *testing.T) {
	newTestStores(t)
	job, _ := readyCaptureJob(t, "sub_link_ok")

	args := ackArgs(job)
	args["secondary_parents"] = []any{
		"root-b",
		map[string]any{"root_session_id": "root-c", "session_id": "sess-c"},
		job.RootSessionID,
	}
	res, payload := callTool(t, handleLink, args)
	if res.IsError {
		t.Fatalf("link refused: %v", payload)
	}
	if payload["linked"] != float64(2) {
		t.Fatalf("linked count: %v", payload)
	}
	if len(job.SecondaryParents) != 2 {
		t.Fatalf("secondary_parents: %+v", job.SecondaryParents)
	}

	res, payload = callTool(t, handleLink, args)
	if res.IsError || payload["linked"] != float64(0) {
		t.Fatalf("re-link mutated or failed: %v", payload)
	}

	raw, err := os.ReadFile(filepath.Join(globalStore.dataDir, job.ID+".json"))
	if err != nil {
		t.Fatalf("job record: %v", err)
	}
	var reloaded Job
	if err := json.Unmarshal(raw, &reloaded); err != nil {
		t.Fatalf("job record unmarshal: %v", err)
	}
	if len(reloaded.SecondaryParents) != 2 {
		t.Fatalf("persisted secondary_parents: %+v", reloaded.SecondaryParents)
	}
}

func TestHandleLinkRejectsIncompleteIdentityAndEmptyParents(t *testing.T) {
	newTestStores(t)
	job, _ := readyCaptureJob(t, "sub_link_incomplete")

	args := ackArgs(job)
	delete(args, "session_id")
	args["secondary_parents"] = []any{"root-b"}
	res, payload := callTool(t, handleLink, args)
	if !res.IsError {
		t.Fatalf("incomplete identity linked: %v", payload)
	}

	res, payload = callTool(t, handleLink, ackArgs(job))
	if !res.IsError || !strings.Contains(payload["__error_text"].(string), "secondary_parents") {
		t.Fatalf("missing parents accepted: %v", payload)
	}
}

func TestStatusAndJobsExposeSecondaryParents(t *testing.T) {
	newTestStores(t)
	job, _ := readyCaptureJob(t, "sub_link_view")
	job.SecondaryParents = []JobParent{{RootSessionID: "root-b", SessionID: "sess-b"}}

	_, statusPayload := callTool(t, handleStatus, map[string]any{"job_id": job.ID})
	list, ok := statusPayload["secondary_parents"].([]any)
	if !ok || len(list) != 1 {
		t.Fatalf("status secondary_parents: %v", statusPayload["secondary_parents"])
	}

	page := globalStore.retainedJobs(50, 0)
	var row *jobSummary
	for i := range page.Jobs {
		if page.Jobs[i].JobID == job.ID {
			row = &page.Jobs[i]
		}
	}
	if row == nil || len(row.SecondaryParents) != 1 || row.SecondaryParents[0].RootSessionID != "root-b" {
		t.Fatalf("jobs row missing secondary_parents: %+v", row)
	}
	if !jobLinkedTo(job, "root-b") || jobLinkedTo(job, "root-z") {
		t.Fatal("jobLinkedTo mismatch")
	}
}

func TestCallerLinkedJobMembership(t *testing.T) {
	job := &Job{
		ID: "sub_gate", RootSessionID: "owner-root", ParentSessionID: "owner-sess", ParentAgentID: "owner-agent",
		SecondaryParents: []JobParent{{RootSessionID: "root-b", SessionID: "sess-b"}},
	}
	cases := []struct {
		name string
		args map[string]any
		want bool
	}{
		{"no caller identity keeps legacy open", map[string]any{}, true},
		{"owner root allowed", map[string]any{"caller_root_session_id": "owner-root"}, true},
		{"owner session allowed", map[string]any{"caller_session_id": "owner-sess"}, true},
		{"linked root allowed", map[string]any{"caller_root_session_id": "root-b"}, true},
		{"linked session allowed", map[string]any{"caller_session_id": "sess-b"}, true},
		{"foreign root refused", map[string]any{"caller_root_session_id": "root-z"}, false},
		{"foreign session refused", map[string]any{"caller_session_id": "sess-z"}, false},
	}
	for _, tc := range cases {
		if got := callerLinkedJob(tc.args, job); got != tc.want {
			t.Errorf("%s: callerLinkedJob=%v want %v", tc.name, got, tc.want)
		}
	}
}
