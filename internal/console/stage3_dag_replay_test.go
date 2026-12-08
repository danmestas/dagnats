// stage3_dag_replay_test.go pins Stage 3: server-rendered SVG DAG
// layout on Run Detail, queue-wait vs execution timing from
// FirstStepStartedAt, correlated Logs link, and POST /console/runs/{id}/replay.
//
// Methodology:
//   - Pure unit tests for buildDAGGraph verify iterative topological
//     layering, node geometry, edge paths, and status propagation on a
//     branching workflow with no NATS server.
//   - HTTP tests mount an in-memory fakeDataSource to assert both
//     positive paths (DAG SVG, timing bar, Logs link, Replay modal and
//     POST replay with default/custom JSON) and negative space (400 on
//     bad JSON, 404 on missing run, 405 in read-only mode).
package console

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/danmestas/dagnats/dag"
)

func TestStage3_buildDAGGraphLayeredLayout(t *testing.T) {
	def := dag.WorkflowDef{
		Name: "notify-fanout",
		Steps: []dag.StepDef{
			{ID: "load", Task: "load-users"},
			{ID: "render", Task: "notify-render", DependsOn: []string{"load"}},
			{ID: "slack", Task: "notify-slack", DependsOn: []string{"load"}},
			{ID: "send", Task: "notify-email", DependsOn: []string{"render", "slack"}},
		},
	}
	run := dag.WorkflowRun{
		RunID:      "779e824a72f500001111222233334444",
		WorkflowID: "notify-fanout",
		Status:     dag.RunStatusFailed,
		Steps: map[string]dag.StepState{
			"load":   {Status: dag.StepStatusCompleted, Attempts: 1},
			"render": {Status: dag.StepStatusFailed, Attempts: 2, Error: "missing period"},
			"slack":  {Status: dag.StepStatusCompleted, Attempts: 1},
			"send":   {Status: dag.StepStatusSkipped},
		},
	}
	g := buildDAGGraph(def, run, nil)
	if len(g.Nodes) != 4 {
		t.Fatalf("nodes = %d, want 4", len(g.Nodes))
	}
	if len(g.Edges) != 4 {
		t.Fatalf("edges = %d, want 4", len(g.Edges))
	}
	byID := make(map[string]DAGNode, len(g.Nodes))
	for _, n := range g.Nodes {
		byID[n.ID] = n
	}
	if byID["load"].Layer != 0 || byID["render"].Layer != 1 ||
		byID["slack"].Layer != 1 || byID["send"].Layer != 2 {
		t.Errorf("unexpected layers: load=%d render=%d slack=%d send=%d",
			byID["load"].Layer, byID["render"].Layer,
			byID["slack"].Layer, byID["send"].Layer)
	}
	if byID["render"].Y == byID["slack"].Y {
		t.Errorf("parallel nodes render and slack must not share Y=%d", byID["render"].Y)
	}
	if !byID["render"].IsFailed || byID["render"].Error != "missing period" {
		t.Errorf("render failure state not captured: %+v", byID["render"])
	}
	if g.Width <= 0 || g.Height <= 0 {
		t.Errorf("graph dimensions = %dx%d, want >0", g.Width, g.Height)
	}
}

func TestStage3_runDetailShowsDAGQueueTimingLogsAndReplay(t *testing.T) {
	created := time.Now().UTC().Add(-2 * time.Second)
	firstStart := created.Add(25 * time.Millisecond)
	completed := created.Add(525 * time.Millisecond)

	fake := newFakeDS()
	fake.workflows = []dag.WorkflowDef{{
		Name: "notify-fanout",
		Steps: []dag.StepDef{
			{ID: "load", Task: "load-users"},
			{ID: "render", Task: "notify-render", DependsOn: []string{"load"}},
		},
	}}
	fake.runs = []dag.WorkflowRun{{
		RunID:              "779e824a72f500001111222233334444",
		WorkflowID:         "notify-fanout",
		Status:             dag.RunStatusFailed,
		Input:              json.RawMessage(`{"template":"weekly"}`),
		CreatedAt:          created,
		FirstStepStartedAt: &firstStart,
		CompletedAt:        &completed,
		Steps: map[string]dag.StepState{
			"load":   {Status: dag.StepStatusCompleted, Attempts: 1},
			"render": {Status: dag.StepStatusFailed, Attempts: 1, Error: "missing period"},
		},
	}}

	h := mountWithFake(t, fake)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet,
		"/console/runs/779e824a72f500001111222233334444", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rr.Code)
	}
	body := rr.Body.String()
	for _, want := range []string{
		`class="run-dag-svg"`,
		`data-dag-step="load"`,
		`data-dag-step="render"`,
		`25ms`,
		`500ms`,
		`/console/logs?`,
		`id="run-replay-btn"`,
		`id="run-replay-modal"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("run detail missing %q", want)
		}
	}

	// Negative space: read-only mode disables Replay.
	hRO := mountWithFakeRO(t, fake, true)
	rrRO := httptest.NewRecorder()
	hRO.ServeHTTP(rrRO, httptest.NewRequest(http.MethodGet,
		"/console/runs/779e824a72f500001111222233334444", nil))
	if !strings.Contains(rrRO.Body.String(), `id="run-replay-btn"`) ||
		!strings.Contains(rrRO.Body.String(), "Console is read-only") {
		t.Errorf("read-only run detail must disable Replay with read-only hint")
	}
}

func TestStage3_handleRunReplayStartsNewRunAndHonorsReadOnly(t *testing.T) {
	fake := newFakeDS()
	fake.startRunID = "99990000111122223333444455556666"
	fake.runs = []dag.WorkflowRun{{
		RunID:      "779e824a72f500001111222233334444",
		WorkflowID: "notify-fanout",
		Status:     dag.RunStatusFailed,
		Input:      json.RawMessage(`{"template":"weekly"}`),
		CreatedAt:  time.Now().UTC(),
	}}

	h := mountWithFake(t, fake)

	// 1. Default replay reuses original input.
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost,
		"/console/runs/779e824a72f500001111222233334444/replay", nil)
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("replay status = %d, want 200; body=%s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), `"/console/runs/99990000111122223333444455556666"`) {
		t.Errorf("replay response missing redirect URL: %s", rr.Body.String())
	}
	if len(fake.startRunCalls) != 1 ||
		string(fake.startRunCalls[0].Input) != `{"template":"weekly"}` {
		t.Errorf("default replay startRunCalls = %+v", fake.startRunCalls)
	}

	// 2. Edited valid JSON input overrides original input.
	okForm := url.Values{"input": []string{`{"template":"weekly","period":"2026-W49"}`}}
	rrEdited := httptest.NewRecorder()
	reqEdited := httptest.NewRequest(http.MethodPost,
		"/console/runs/779e824a72f500001111222233334444/replay",
		strings.NewReader(okForm.Encode()))
	reqEdited.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	h.ServeHTTP(rrEdited, reqEdited)
	if rrEdited.Code != http.StatusOK {
		t.Fatalf("edited replay status = %d, want 200", rrEdited.Code)
	}
	if len(fake.startRunCalls) != 2 ||
		!strings.Contains(string(fake.startRunCalls[1].Input), `"period":"2026-W49"`) {
		t.Errorf("edited replay input not forwarded: %+v", fake.startRunCalls)
	}

	// 2. Edited JSON input is validated and rejected if malformed.
	form := url.Values{"input": []string{"{not-json"}}
	rrBad := httptest.NewRecorder()
	reqBad := httptest.NewRequest(http.MethodPost,
		"/console/runs/779e824a72f500001111222233334444/replay",
		strings.NewReader(form.Encode()))
	reqBad.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	h.ServeHTTP(rrBad, reqBad)
	if rrBad.Code != http.StatusBadRequest {
		t.Fatalf("malformed JSON replay status = %d, want 400", rrBad.Code)
	}

	// 3. Unknown run returns 404.
	rr404 := httptest.NewRecorder()
	h.ServeHTTP(rr404, httptest.NewRequest(http.MethodPost,
		"/console/runs/does-not-exist/replay", nil))
	if rr404.Code != http.StatusNotFound {
		t.Fatalf("unknown run replay status = %d, want 404", rr404.Code)
	}

	// 4. Active (non-terminal) run is rejected with 409 Conflict.
	fake.runs = append(fake.runs, dag.WorkflowRun{
		RunID:      "aaaa1111222233334444555566667777",
		WorkflowID: "report-weekly",
		Status:     dag.RunStatusRunning,
		CreatedAt:  time.Now().UTC(),
	})
	rrConflict := httptest.NewRecorder()
	h.ServeHTTP(rrConflict, httptest.NewRequest(http.MethodPost,
		"/console/runs/aaaa1111222233334444555566667777/replay", nil))
	if rrConflict.Code != http.StatusConflict {
		t.Fatalf("running run replay status = %d, want 409", rrConflict.Code)
	}

	// 5. Read-only mode blocks replay with 405.
	hRO := mountWithFakeRO(t, fake, true)
	rrRO := httptest.NewRecorder()
	hRO.ServeHTTP(rrRO, httptest.NewRequest(http.MethodPost,
		"/console/runs/779e824a72f500001111222233334444/replay", nil))
	if rrRO.Code != http.StatusMethodNotAllowed {
		t.Fatalf("read-only replay status = %d, want 405", rrRO.Code)
	}
}
