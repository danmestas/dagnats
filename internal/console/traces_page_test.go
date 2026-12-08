// traces_page_test.go exercises the cross-run Traces page: the list at
// /console/traces (one row per run, projected from the runs the console
// already reads), the per-trace detail at /console/traces/<runID> (which
// reuses the shared trace-tree component), the logs trace-id linkage, and
// the Traces nav item.
//
// Methodology:
//   - Pure handler tests against fakeDataSource (no NATS).
//   - Each subtest builds its own fake; tests never share state.
//   - Assertions look for stable substrings (labels, hrefs) so cosmetic
//     tweaks don't break the contract.
//   - Every test asserts positive space (the datum is present) AND
//     negative space (an empty/absent datum is honestly omitted, never
//     fabricated).
package console

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/danmestas/dagnats/dag"
)

// seedTraceRuns returns two runs the traces list projects into rows. One
// completed, one failed, so the status pills exercise both branches.
func seedTraceRuns() []dag.WorkflowRun {
	return []dag.WorkflowRun{
		{
			RunID:      "run-aaaaaaaaaaaa-1",
			WorkflowID: "image-pipeline",
			Status:     dag.RunStatusCompleted,
			Steps:      map[string]dag.StepState{"a": {}, "b": {}},
			CreatedAt:  time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		},
		{
			RunID:      "run-bbbbbbbbbbbb-2",
			WorkflowID: "nightly-report",
			Status:     dag.RunStatusFailed,
			Steps:      map[string]dag.StepState{"x": {}},
			CreatedAt:  time.Date(2026, 1, 2, 3, 5, 5, 0, time.UTC),
		},
	}
}

func TestTracesListRendersRows(t *testing.T) {
	fake := newFakeDS()
	fake.runs = seedTraceRuns()
	h := mountWithFakeRO(t, fake, false)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(
		http.MethodGet, "/console/traces", nil,
	))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	// Positive space: both runs render with workflow + a row link keyed
	// on the runID (the join key the detail page resolves).
	for _, want := range []string{
		"image-pipeline", "nightly-report",
		`href="/console/traces/run-aaaaaaaaaaaa-1"`,
		`href="/console/traces/run-bbbbbbbbbbbb-2"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("body missing %q", want)
		}
	}
	// Both status branches render their pills.
	if !strings.Contains(body, "status-ok") {
		t.Errorf("body missing status-ok pill for completed run")
	}
	if !strings.Contains(body, "status-failed") {
		t.Errorf("body missing status-failed pill for failed run")
	}
}

func TestTracesListSingleDescription(t *testing.T) {
	// The page header already renders the trace description as its
	// subtitle (one console-lede paragraph). A second, raw OTLP
	// "telemetry.spans.{service}.{runID}" lede stacked above the filter
	// read as clutter — there must be exactly one descriptive line.
	fake := newFakeDS()
	fake.runs = seedTraceRuns()
	h := mountWithFakeRO(t, fake, false)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(
		http.MethodGet, "/console/traces", nil,
	))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	// Positive space: the single subtitle description survives.
	if !strings.Contains(body, "One trace per run") {
		t.Errorf("body missing the trace subtitle description")
	}
	// Negative space: the redundant raw OTLP technical lede is gone.
	if strings.Contains(body, "telemetry.spans") {
		t.Errorf("redundant raw OTLP telemetry.spans lede must be removed")
	}
	if n := strings.Count(body, "console-lede"); n != 1 {
		t.Errorf("traces page should render one lede paragraph, got %d", n)
	}
}

func TestTracesListEmptyState(t *testing.T) {
	fake := newFakeDS()
	// No runs seeded.
	h := mountWithFakeRO(t, fake, false)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(
		http.MethodGet, "/console/traces", nil,
	))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	// Negative space: no fabricated trace rows, an honest empty message.
	if strings.Contains(body, `href="/console/traces/run-`) {
		t.Errorf("empty state must not fabricate trace rows")
	}
	if !strings.Contains(body, "No traces") {
		t.Errorf("body missing honest empty-state copy; got:\n%s", body)
	}
}

func TestTracesListRendersTraceIDAndDurationColumns(t *testing.T) {
	fake := newFakeDS()
	fake.runs = seedTraceRuns()
	h := mountWithFakeRO(t, fake, false)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(
		http.MethodGet, "/console/traces", nil,
	))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	// Positive: the new column headers render.
	for _, want := range []string{"<th>Trace ID</th>", "<th>Duration</th>"} {
		if !strings.Contains(body, want) {
			t.Errorf("body missing header %q", want)
		}
	}
	// Negative space: seedTraceRuns carries no traceparent and no
	// CompletedAt, so both new columns render an honest em-dash — never a
	// fabricated trace id or "0s" duration.
	if !strings.Contains(body, "&mdash;") {
		t.Errorf("body missing em-dash for empty trace id / duration")
	}
	if strings.Contains(body, ">0s<") {
		t.Errorf("body fabricated a 0s duration for a run with no CompletedAt")
	}
}

func TestTraceRowsTraceIDAndDuration(t *testing.T) {
	const tp = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	created := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	completed := created.Add(1500 * time.Millisecond)

	t.Run("completed run carries trace id and duration", func(t *testing.T) {
		runs := []dag.WorkflowRun{{
			RunID: "run-x", WorkflowID: "wf", Status: dag.RunStatusCompleted,
			Steps: map[string]dag.StepState{"a": {}}, CreatedAt: created,
			TraceParent: tp, CompletedAt: &completed,
		}}
		rows := traceRowsFromRuns(runs, "")
		if len(rows) != 1 {
			t.Fatalf("rows = %d, want 1", len(rows))
		}
		// Positive: trace id is the 32-hex extracted from the traceparent.
		if rows[0].TraceID != "0af7651916cd43dd8448eb211c80319c" {
			t.Fatalf("TraceID = %q, want extracted 32-hex", rows[0].TraceID)
		}
		// Positive: duration is the rounded completed-minus-created span.
		if rows[0].Duration != "1.5s" {
			t.Fatalf("Duration = %q, want %q", rows[0].Duration, "1.5s")
		}
	})

	t.Run("run without traceparent has empty trace id", func(t *testing.T) {
		runs := []dag.WorkflowRun{{
			RunID: "run-y", WorkflowID: "wf", Status: dag.RunStatusCompleted,
			Steps: map[string]dag.StepState{"a": {}}, CreatedAt: created,
			CompletedAt: &completed,
		}}
		rows := traceRowsFromRuns(runs, "")
		// Negative: no traceparent => no fabricated trace id.
		if rows[0].TraceID != "" {
			t.Fatalf("TraceID = %q, want empty", rows[0].TraceID)
		}
	})

	t.Run("running run shows empty duration, never 0s", func(t *testing.T) {
		runs := []dag.WorkflowRun{{
			RunID: "run-z", WorkflowID: "wf", Status: dag.RunStatusRunning,
			Steps: map[string]dag.StepState{"a": {}}, CreatedAt: created,
			TraceParent: tp,
		}}
		rows := traceRowsFromRuns(runs, "")
		// Negative: an in-flight run (CompletedAt nil) reports no duration
		// at all — never a fabricated "0s".
		if rows[0].Duration != "" {
			t.Fatalf("Duration = %q, want empty for running run", rows[0].Duration)
		}
	})
}

func TestTracesListStatusFilter(t *testing.T) {
	fake := newFakeDS()
	fake.runs = seedTraceRuns()
	h := mountWithFakeRO(t, fake, false)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(
		http.MethodGet, "/console/traces?status=failed", nil,
	))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	// Positive: the failed run survives the filter.
	if !strings.Contains(body, "run-bbbbbbbbbbbb-2") {
		t.Errorf("status=failed dropped the failed run")
	}
	// Negative: the completed run is filtered out.
	if strings.Contains(body, "run-aaaaaaaaaaaa-1") {
		t.Errorf("status=failed leaked the completed run")
	}
}

func TestTraceDetailReusesTreeComponent(t *testing.T) {
	fake := newFakeDS()
	fake.runs = seedTraceRuns()
	fake.runTrace = []TraceRow{
		{Depth: 0, Name: "image-pipeline", DurationMs: 120, Status: "ok",
			SpanID: "s1", OffsetPct: 0, WidthPct: 100},
		{Depth: 1, Name: "resize", DurationMs: 40, Status: "ok",
			SpanID: "s2", OffsetPct: 20, WidthPct: 60},
	}
	h := mountWithFakeRO(t, fake, false)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(
		http.MethodGet, "/console/traces/run-aaaaaaaaaaaa-1", nil,
	))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	// Positive: the shared trace-tree renders the span names + durations.
	for _, want := range []string{
		"resize", "120ms", "40ms",
		"image-pipeline",                          // workflow in header
		`run-trace-row-s1`,                        // trace-tree row id contract
		`href="/console/runs/run-aaaaaaaaaaaa-1"`, // cross-link to the run
	} {
		if !strings.Contains(body, want) {
			t.Errorf("detail body missing %q", want)
		}
	}
	// Positive: the geometry-bearing child renders a real waterfall bar
	// with its computed proportions and a clickable span-id handle.
	for _, want := range []string{
		"width:60.0%", "left:20.0%", `data-span-id=`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("detail body missing waterfall geometry %q", want)
		}
	}
}

// TestTraceDetailZeroGeometryOmitsBar feeds one zero-geometry span (no
// honest duration) alongside a geometry-bearing sibling. The body must
// render a timeline bar for the sibling but NOT for the zero span —
// proving the template can emit a bar and honestly omits one, rather than
// being globally bar-less.
func TestTraceDetailZeroGeometryOmitsBar(t *testing.T) {
	fake := newFakeDS()
	fake.runs = seedTraceRuns()
	fake.runTrace = []TraceRow{
		{Depth: 0, Name: "running", DurationMs: 0, Status: "unset",
			SpanID: "zero", OffsetPct: 0, WidthPct: 0},
		{Depth: 0, Name: "done", DurationMs: 50, Status: "ok",
			SpanID: "nonzero", OffsetPct: 10, WidthPct: 40},
	}
	h := mountWithFakeRO(t, fake, false)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(
		http.MethodGet, "/console/traces/run-aaaaaaaaaaaa-1", nil,
	))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	// Positive: the sibling with geometry renders a bar.
	if !strings.Contains(body, "width:40.0%") {
		t.Errorf("geometry-bearing sibling must render a bar; body=%s", body)
	}
	zeroRow := traceBarBetween(body, "run-trace-row-zero")
	if strings.Contains(zeroRow, "timeline-bar") {
		t.Errorf("zero-geometry span must omit its bar; row=%s", zeroRow)
	}
	nonZeroRow := traceBarBetween(body, "run-trace-row-nonzero")
	if !strings.Contains(nonZeroRow, "timeline-bar") {
		t.Errorf("non-zero span must keep its bar; row=%s", nonZeroRow)
	}
}

// TestTraceDetailSpanKV: a span carrying real attributes must surface a
// clickable span-detail block exposing them, and a span missing an
// attribute must omit that KV row entirely rather than print a blank or
// fabricated value.
func TestTraceDetailSpanKV(t *testing.T) {
	fake := newFakeDS()
	fake.runs = seedTraceRuns()
	fake.runTrace = []TraceRow{
		{Depth: 0, Name: "resize", DurationMs: 40, Status: "ok",
			SpanID: "s2", ParentSpanID: "s1", OffsetPct: 20, WidthPct: 60,
			RunID: "run-xyz", StepID: "resize-step", Workflow: "image-pipeline"},
	}
	h := mountWithFakeRO(t, fake, false)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(
		http.MethodGet, "/console/traces/run-aaaaaaaaaaaa-1", nil,
	))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	// Positive: backed KV attributes surface in the span-detail block.
	for _, want := range []string{
		"span_id", "parent_span_id", "run-xyz", "resize-step",
		"image-pipeline",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("span detail missing %q; body=%s", want, body)
		}
	}
	// Negative: task_name was absent on the span, so the task_id/task_name
	// KV label must NOT appear (no fabricated/blank row).
	if strings.Contains(body, "task_name") || strings.Contains(body, "task_id") {
		t.Errorf("absent task attribute must be omitted, not blanked")
	}
}

// traceBarBetween returns the HTML slice for a single trace row keyed on
// its row id, so a per-row assertion can't be fooled by a sibling's bar.
func traceBarBetween(body, rowID string) string {
	start := strings.Index(body, rowID)
	if start < 0 {
		return ""
	}
	rest := body[start:]
	end := strings.Index(rest, "</tr>")
	if end < 0 {
		return rest
	}
	return rest[:end]
}

func TestTraceDetailReadErrorDegrades(t *testing.T) {
	fake := newFakeDS()
	fake.runs = seedTraceRuns()
	fake.runTraceErr = errNotFound("trace", "boom")
	h := mountWithFakeRO(t, fake, false)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(
		http.MethodGet, "/console/traces/run-aaaaaaaaaaaa-1", nil,
	))
	// Positive: degrade to 200 + Note, never 500.
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (degrade-to-note)", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "Trace read failed") {
		t.Errorf("read error must surface an honest Note; got:\n%s", body)
	}
}

func TestTraceDetailNotFound(t *testing.T) {
	fake := newFakeDS()
	h := mountWithFakeRO(t, fake, false)
	for _, path := range []string{"/console/traces/", "/console/traces/a/b"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusNotFound {
			t.Errorf("GET %s status = %d, want 404", path, rec.Code)
		}
	}
}

func TestLogsTraceIDLink(t *testing.T) {
	// A row carrying a trace id renders a link into the traces lookup.
	withID := renderLogRowHTML(LogRow{
		ID: "log-row-1", Level: "info", LevelText: "INFO",
		Message: "did a thing", Source: "engine",
		TraceID: "abc123def456",
	})
	if !strings.Contains(withID, `href="/console/traces?trace_id=abc123def456"`) {
		t.Errorf("trace-id row missing traces link; got:\n%s", withID)
	}
	// Negative: a row with no trace id renders no link.
	noID := renderLogRowHTML(LogRow{
		ID: "log-row-2", Level: "info", LevelText: "INFO",
		Message: "no trace", Source: "engine",
	})
	if strings.Contains(noID, "/console/traces") {
		t.Errorf("row without trace id must not render a traces link")
	}
}

func TestTracesListNoDeadFindAffordance(t *testing.T) {
	// The trace-id -> run reverse index does not exist, so the list
	// cannot find a run by trace id. Honesty rule: no Find control may
	// imply a lookup the code can't perform. The only honest trace-id
	// entry path is the inbound Logs deep-link, which is surfaced as a
	// read-only context callout (no input field, no Find button).
	fake := newFakeDS()
	fake.runs = seedTraceRuns()
	h := mountWithFakeRO(t, fake, false)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(
		http.MethodGet, "/console/traces", nil,
	))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	// Negative: no actionable trace-id Find control (input or button).
	for _, banned := range []string{
		`name="trace_id"`,  // the dead input
		`>Find<`,           // the dead button label
		`Find by trace id`, // the dead field label
	} {
		if strings.Contains(body, banned) {
			t.Errorf("traces list still ships a dead Find affordance: %q", banned)
		}
	}
	// Positive: the working status filter survives.
	if !strings.Contains(body, `name="status"`) {
		t.Errorf("status filter (the one backed control) is missing")
	}
}

func TestTracesListInboundLookupContextChip(t *testing.T) {
	// Arriving from a Logs trace-id link must render the trace id as
	// honest read-only context (not as a populated filter input), with
	// copy that points the operator at opening a run for the span tree.
	fake := newFakeDS()
	fake.runs = seedTraceRuns()
	h := mountWithFakeRO(t, fake, false)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(
		http.MethodGet, "/console/traces?trace_id=abc123def456", nil,
	))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	// Positive: the trace id is echoed as context.
	if !strings.Contains(body, "abc123def456") {
		t.Errorf("inbound trace id not surfaced as context; got:\n%s", body)
	}
	// Negative: it must NOT be echoed into an editable input value.
	if strings.Contains(body, `value="abc123def456"`) {
		t.Errorf("inbound trace id must be context, not a populated input")
	}
}

func TestTracesNavItemPresent(t *testing.T) {
	fake := newFakeDS()
	h := mountWithFake(t, fake)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/console/logs", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `href="/console/traces"`) {
		t.Errorf("observability workspace missing Traces sub-tab link")
	}
	// Negative: no traces nav-count badge (no cheap honest count exists).
	if strings.Contains(body, `data-nav-count="traces"`) {
		t.Errorf("Traces nav must not carry a count badge")
	}
}
