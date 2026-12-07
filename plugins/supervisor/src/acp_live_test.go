package main

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

func TestLiveACPAgent(t *testing.T) {
	raw := os.Getenv("SUPERVISOR_LIVE_ACP")
	if raw == "" {
		t.Skip("set SUPERVISOR_LIVE_ACP to run against a real agent")
	}
	var opts map[string]any
	if err := json.Unmarshal([]byte(raw), &opts); err != nil {
		t.Fatal(err)
	}
	kind := "acp"
	if k, _ := opts["kind"].(string); k != "" {
		kind = k
		delete(opts, "kind")
	}
	factory := backendFactories[kind]
	if factory == nil {
		t.Fatalf("unknown kind %q", kind)
	}
	ab, err := factory("live", opts)
	if err != nil {
		t.Fatal(err)
	}
	b := ab.(*selfHostedBackend)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	state, snap, err := b.Spawn(ctx, backendSpawnSpec{JobID: "sub_live", Prompt: "Reply with exactly the word PONG and nothing else. Do not use tools."})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("spawned: session=%s model=%s agent=%v", snap.SessionID, snap.Model, snap.Fields["agent"])
	wait := func(state json.RawMessage) (json.RawMessage, backendSnapshot) {
		var events []backendEvent
		for {
			next, snap, ev, err := b.Refresh(ctx, state)
			if err != nil {
				t.Fatal(err)
			}
			state = next
			events = append(events, ev...)
			if snap.Status != "running" {
				for _, e := range events {
					t.Logf("event %s: %s", e.Role, boundedMetadata(e.Text, 200))
				}
				return state, snap
			}
			if ctx.Err() != nil {
				t.Fatalf("still running: %+v", snap)
			}
			time.Sleep(time.Second)
		}
	}
	state, snap = wait(state)
	t.Logf("turn 1: status=%s detail=%s report=%q usage=%+v", snap.Status, snap.Detail, snap.Report, snap.Usage)
	if snap.Status != "done" || !strings.Contains(snap.Report, "PONG") {
		t.Fatalf("turn 1 = %+v", snap)
	}
	state, _, err = b.Steer(ctx, state, "Now reply with exactly the word PING and nothing else.")
	if err != nil {
		t.Fatal(err)
	}
	state, snap = wait(state)
	t.Logf("turn 2: status=%s report=%q", snap.Status, snap.Report)
	if snap.Status != "done" || !strings.Contains(snap.Report, "PING") {
		t.Fatalf("turn 2 = %+v", snap)
	}
	if items, err := b.List(ctx, "sessions", nil); err == nil {
		t.Logf("sessions inventory: %d item(s)", len(items.([]map[string]any)))
	} else {
		t.Logf("sessions inventory: %v", err)
	}
	if _, snap, err = b.Cancel(ctx, state); err != nil {
		t.Fatal(err)
	}
	t.Logf("released: status=%s", snap.Status)
}
