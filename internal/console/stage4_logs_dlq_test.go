// Methodology: red-green unit & httptest coverage for Stage 4 console
// triage workflows: structured run/workflow/step correlation + expandable
// attrs on /console/logs (initial HTML + SSE row), and compact inline
// actions + bulk Retry/Discard bar on /console/dlq. Pure in-process fakes.
package console

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/danmestas/dagnats/internal/api"
)

func TestStage4_LogsCorrelationAndAttrs(t *testing.T) {
	now := time.Date(2026, 12, 8, 17, 0, 0, 0, time.UTC)
	rec := slog.NewRecord(now, slog.LevelError, "step failed", 0)
	rec.AddAttrs(
		slog.String("source", "engine"),
		slog.String("trace_id", "0123456789abcdef0123456789abcdef"),
		slog.String("run_id", "779e824a72f500001111222233334444"),
		slog.String("workflow", "etl-nightly"),
		slog.String("step_id", "load-warehouse"),
		slog.Int("attempt", 3),
	)

	row := projectLogRecord(rec, now.Add(2*time.Second))
	if row.RunID != "779e824a72f500001111222233334444" || row.RunIDShort != "779e824a72f5" {
		t.Fatalf("RunID/RunIDShort = %q/%q", row.RunID, row.RunIDShort)
	}
	if row.WorkflowID != "etl-nightly" || row.StepID != "load-warehouse" {
		t.Fatalf("WorkflowID/StepID = %q/%q", row.WorkflowID, row.StepID)
	}
	if !logRowMatchesFilters(row, "", "", "779e824a72f5") {
		t.Errorf("search filter should match extracted run_id")
	}
	if !logRowMatchesFilters(row, "", "", "load-warehouse") {
		t.Errorf("search filter should match extracted step_id")
	}

	sseHTML := renderLogRowHTML(row)
	for _, want := range []string{
		`href="/console/runs/779e824a72f500001111222233334444"`,
		`href="/console/workflows/etl-nightly"`,
		`step:load-warehouse`,
		`<details class="logs-attrs">`,
		`&#34;attempt&#34;:3`,
	} {
		if !strings.Contains(sseHTML, want) {
			t.Errorf("renderLogRowHTML missing %q\nhtml: %s", want, sseHTML)
		}
	}

	// Negative: plain record has no correlation meta or attrs disclosure,
	// and unsafe characters in step_id are HTML-escaped.
	plain := slog.NewRecord(now, slog.LevelInfo, "engine started", 0)
	plainHTML := renderLogRowHTML(projectLogRecord(plain, now))
	if strings.Contains(plainHTML, `class="logs-meta"`) {
		t.Errorf("plain log row should not render empty logs-meta")
	}
	if strings.Contains(plainHTML, `class="logs-attrs"`) {
		t.Errorf("plain log row should not render empty logs-attrs")
	}
	xssRec := slog.NewRecord(now, slog.LevelWarn, "bad step", 0)
	xssRec.AddAttrs(
		slog.String("run_id", "abc/def?x=1#frag"),
		slog.String("workflow", "wf/sub?q=1"),
		slog.String("step_id", `<script>alert(1)</script>`),
	)
	xssHTML := renderLogRowHTML(projectLogRecord(xssRec, now))
	if strings.Contains(xssHTML, `<script>alert(1)</script>`) {
		t.Errorf("renderLogRowHTML leaked unescaped script tag")
	}

	// Page render via /console/logs includes the same correlation markup
	// and percent-encodes path separators in RunHref / WorkflowHref.
	ring := &fakeLogRing{records: []slog.Record{rec, plain, xssRec}}
	h := mountWithLogRing(t, ring)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/console/logs", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("/console/logs status = %d, want 200", rr.Code)
	}
	body := rr.Body.String()
	for _, want := range []string{
		`href="/console/runs/779e824a72f500001111222233334444"`,
		`href="/console/workflows/etl-nightly"`,
		`href="/console/runs/abc%2Fdef%3Fx=1%23frag"`,
		`href="/console/workflows/wf%2Fsub%3Fq=1"`,
		`<details class="logs-attrs">`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/console/logs page missing %q", want)
		}
	}
}

func TestStage4_DLQCompactActionsAndBulkBar(t *testing.T) {
	fake := newFakeDS()
	now := time.Now().UTC()
	fake.deadLetters = []api.DeadLetterView{
		{
			DeadLetter: api.DeadLetter{
				Sequence:  11,
				Error:     "step timeout after 30s",
				Task:      "order-fulfillment",
				RunID:     "779e824a72f500001111222233334444",
				StepID:    "charge-card",
				Timestamp: now,
				Body:      []byte(`{"order":"ord-1"}`),
			},
			BodyPreserved: true,
		},
		{
			DeadLetter: api.DeadLetter{
				Sequence:  12,
				Error:     "unrecoverable: bad payload",
				Task:      "etl-nightly",
				RunID:     "889e824a72f500001111222233334444",
				StepID:    "load-warehouse",
				Timestamp: now,
				Body:      []byte(`{"batch":1}`),
			},
			BodyPreserved: true,
		},
	}

	h := mountWithFake(t, fake)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/console/dlq", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("/console/dlq status = %d, want 200", rr.Code)
	}
	body := rr.Body.String()
	for _, want := range []string{
		`id="dlq-bulk-bar"`,
		`id="dlq-select-all"`,
		`class="dlq-row-check"`,
		`id="dlq-bulk-retry"`,
		`id="dlq-bulk-discard"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/console/dlq missing %q", want)
		}
	}

	// Physical separation: Inspect and Retry precede Discard inside each row.
	rowIdx := strings.Index(body, `id="dlq-row-11"`)
	if rowIdx < 0 {
		t.Fatalf("missing #dlq-row-11")
	}
	rowSlice := body[rowIdx:]
	if endIdx := strings.Index(rowSlice, "</tr>"); endIdx > 0 {
		rowSlice = rowSlice[:endIdx]
	}
	inspectPos := strings.Index(rowSlice, ">Inspect</button>")
	retryPos := strings.Index(rowSlice, `data-dlq-action="retry"`)
	discardPos := strings.Index(rowSlice, `data-dlq-action="discard"`)
	if inspectPos < 0 || retryPos < 0 || discardPos < 0 ||
		!(inspectPos < retryPos && retryPos < discardPos) {
		t.Errorf("expected Inspect -> Retry -> Discard order, got %d/%d/%d",
			inspectPos, retryPos, discardPos)
	}

	// Negative: read-only mode disables bulk mutation buttons.
	hRO := mountWithFakeRO(t, fake, true)
	rrRO := httptest.NewRecorder()
	hRO.ServeHTTP(rrRO, httptest.NewRequest(http.MethodGet, "/console/dlq", nil))
	if rrRO.Code != http.StatusOK {
		t.Fatalf("RO /console/dlq status = %d, want 200", rrRO.Code)
	}
	roBody := rrRO.Body.String()
	if !strings.Contains(roBody, `id="dlq-bulk-retry"`) ||
		!strings.Contains(roBody, `data-dlq-bulk="retry" disabled`) {
		t.Errorf("read-only /console/dlq must disable bulk retry button")
	}
	if !strings.Contains(roBody, `data-dlq-bulk="discard" disabled`) {
		t.Errorf("read-only /console/dlq must disable bulk discard button")
	}
}
