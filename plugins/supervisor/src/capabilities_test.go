package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestCapabilitiesReportDurableLaunchSupportPerCaller(t *testing.T) {
	dir := newTestStores(t)
	newTestIdempotency(t, dir)
	writePolicy(t, policyCallers)
	t.Setenv("SUPERVISOR_CALLBACK_WEBHOOKS", `[{"id":"fabric-steps","url":"http://127.0.0.1/private-hook","key":"k"}]`)
	ts := policyServer(t)

	got := callAs(t, ts, "tok-ro", "capabilities", map[string]any{})
	ops, _ := got["operations"].(map[string]any)
	run, _ := ops["run"].(map[string]any)
	schedule, _ := ops["schedule"].(map[string]any)
	completion, _ := got["completion"].(map[string]any)
	if got["protocolVersion"] != float64(1) ||
		run["allowed"] != true || run["ready"] != true || run["idempotency_key"] != true ||
		schedule["allowed"] != false || schedule["ready"] != true ||
		completion["notify_on_completion"] != true || completion["completion_target"] != true ||
		completion["agent_targets"] != false || completion["callback_webhooks_configured"] != true {
		t.Fatalf("capabilities for a run-only caller without the prompt op = %v", got)
	}
	data, _ := json.Marshal(got)
	if strings.Contains(string(data), "fabric-steps") || strings.Contains(string(data), "private-hook") {
		t.Fatalf("capabilities disclosed webhook configuration: %s", data)
	}

	if refused := callAs(t, ts, "", "capabilities", map[string]any{}); !strings.Contains(errText(refused), "may not use capabilities") {
		t.Fatalf("anonymous capabilities = %v", refused)
	}

	globalIdempotency = nil
	got = callAs(t, ts, "tok-ops", "capabilities", map[string]any{})
	for _, op := range []string{"run", "schedule"} {
		row := got["operations"].(map[string]any)[op].(map[string]any)
		if row["allowed"] != true || row["ready"] != true || row["idempotency_key"] != false {
			t.Fatalf("%s without an idempotency store = %v", op, row)
		}
	}
}
