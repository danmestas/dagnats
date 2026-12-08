// stage1_polish_safety_test.go pins the Stage 1 P0 correctness, safety,
// and visual-system fixes from the console UX audit.
//
// Methodology:
//   - Unit tests for runsFilter / readRunsFilter / serveSSERuns verify
//     that query-param filters (id, workflow, status) gate SSE updates
//     and switch WatchRuns into liveOnly mode so filtered tables are
//     never overwritten by KV history replay.
//   - Template and CSS assertions mount an in-memory fakeDataSource
//     (no NATS) and check both positive space (shared confirm modal,
//     URL-synced filter bar, restored KPI units, clean proportional
//     table typography) and negative space (no window.confirm, no
//     display:none on dashboard-tile-unit, no unconfirmed logs clear).
package console

import (
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/danmestas/dagnats/dag"
)

func TestStage1_runsSSEFilterHonorsIDAndSkipsReplay(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet,
		"/console/sse/runs?page=1&workflow=notify-fanout&status=failed&id=779e824a",
		nil)
	filter := readRunsFilter(req)
	if filter.ID != "779e824a" || filter.Workflow != "notify-fanout" ||
		filter.Status != "failed" {
		t.Fatalf("readRunsFilter = %+v, want workflow/status/id populated", filter)
	}

	matching := dag.WorkflowRun{
		RunID:      "779e824a72f500001111222233334444",
		WorkflowID: "notify-fanout",
		Status:     dag.RunStatusFailed,
	}
	nonMatchingID := dag.WorkflowRun{
		RunID:      "aaaa1111222233334444555566667777",
		WorkflowID: "notify-fanout",
		Status:     dag.RunStatusFailed,
	}
	if !runMatchesFilter(matching, filter) {
		t.Errorf("expected matching run %q to pass filter", matching.RunID)
	}
	if runMatchesFilter(nonMatchingID, filter) {
		t.Errorf("expected non-matching run %q to be rejected by ID filter",
			nonMatchingID.RunID)
	}

	fake := newFakeDS()
	ch := make(chan RunUpdate)
	close(ch)
	fake.runUpdates = ch
	h := mountWithFake(t, fake)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet,
		"/console/sse/runs?page=1&id=779e824a", nil))
	if !fake.gotRunsLiveOnly {
		t.Fatalf("WatchRuns liveOnly = false, want true when ?id= is active")
	}
}

func TestStage1_runsListUnifiedURLFilterForm(t *testing.T) {
	fake := newFakeDS()
	h := mountWithFake(t, fake)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet,
		"/console/runs?workflow=alpha&status=failed&id=abc123", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rr.Code)
	}
	body := rr.Body.String()

	wantSSE := "/console/sse/runs?page=1&amp;workflow=alpha&amp;status=failed&amp;id=abc123"
	altSSE := "/console/sse/runs?page=1&workflow=alpha&status=failed&id=abc123"
	if !strings.Contains(body, wantSSE) && !strings.Contains(body, altSSE) {
		t.Errorf("runs list SSE init missing active filters in /console/sse/runs")
	}
	if count := strings.Count(body, `class="console-filter-bar"`); count != 1 {
		t.Errorf("console-filter-bar count = %d, want 1 unified form", count)
	}
}

func TestStage1_runCancelUsesSharedModalNotWindowConfirm(t *testing.T) {
	fake := newFakeDS()
	fake.runs = []dag.WorkflowRun{{
		RunID:      "run-active-1234567890abcdef",
		WorkflowID: "demo-noop",
		Status:     dag.RunStatusRunning,
		CreatedAt:  time.Now().UTC(),
	}}
	h := mountWithFake(t, fake)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet,
		"/console/runs/run-active-1234567890abcdef", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rr.Code)
	}
	body := rr.Body.String()

	if strings.Contains(body, "window.confirm(") {
		t.Errorf("run_detail.html must not use raw window.confirm()")
	}
	for _, sub := range []string{
		`id="dlq-confirm-modal"`,
		`data-action-confirm="cancel"`,
		`data-confirm-url="/console/runs/run-active-1234567890abcdef/cancel"`,
	} {
		if !strings.Contains(body, sub) {
			t.Errorf("run detail missing %q for shared cancel dialog", sub)
		}
	}
}

func TestStage1_logsClearUsesSharedConfirmDialog(t *testing.T) {
	fake := newFakeDS()
	h := mountWithFake(t, fake)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/console/logs", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rr.Code)
	}
	body := rr.Body.String()

	for _, sub := range []string{
		`id="dlq-confirm-modal"`,
		`data-action-confirm="clear"`,
		`data-confirm-url="/console/logs/clear"`,
	} {
		if !strings.Contains(body, sub) {
			t.Errorf("logs page missing %q for guarded clear dialog", sub)
		}
	}
}

func TestStage1_appCSSUnVibeCodedTokensAndUnits(t *testing.T) {
	raw, err := fs.ReadFile(assetsFS, "assets/app.css")
	if err != nil {
		t.Fatalf("read app.css: %v", err)
	}
	css := normalizeWhitespace(string(raw))

	if strings.Contains(css, ".dashboard-tile-unit { display: none; }") {
		t.Errorf("app.css must not hide .dashboard-tile-unit")
	}
	if strings.Contains(css, ".console-table tbody td { font-family: var(--font-mono); }") {
		t.Errorf("app.css must not force monospace on every .console-table tbody td")
	}
	for _, want := range []string{
		"font-variant-numeric: tabular-nums;",
		"overflow-x: auto;",
		`--font-mono: "IBM Plex Mono"`,
	} {
		if !strings.Contains(css, want) {
			t.Errorf("app.css missing %q", want)
		}
	}
}
