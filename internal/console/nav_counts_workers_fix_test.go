// Methodology: red-green unit & httptest regression tests for
// concurrent nav-counts fan-out (slow ListRuns must not starve workers
// or functions badges, and timed-out sources must be omitted rather
// than fabricated as 0) plus compact task-type chips on /console/workers.
package console

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/danmestas/dagnats/dag"
	"github.com/danmestas/dagnats/worker"
)

type slowRunsDS struct {
	*fakeDataSource
}

func (s *slowRunsDS) ListRuns(
	ctx context.Context, _ string,
) ([]dag.WorkflowRun, error) {
	<-ctx.Done()
	// Simulate an adapter that swallows ctx.Err() and returns (nil, nil);
	// nav_counts must still omit the timed-out key rather than emit 0.
	return nil, nil
}

func (s *slowRunsDS) ListWorkerRows(
	ctx context.Context,
) ([]WorkerStatusRow, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return s.fakeDataSource.ListWorkerRows(ctx)
}

func (s *slowRunsDS) AggregateTaskTypes(
	ctx context.Context,
) ([]TaskTypeRow, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return s.fakeDataSource.AggregateTaskTypes(ctx)
}

func TestNavCounts_SlowRunsDoesNotStarveWorkersOrFunctions(t *testing.T) {
	base := newFakeDS()
	base.configSnap = ConfigSnapshot{
		Workers: []worker.WorkerRegistration{
			{WorkerID: "w1", TaskTypes: []string{"notify.send.email", "notify.send.sms"}},
			{WorkerID: "w2", TaskTypes: []string{"lode.lake.compact"}},
		},
	}
	ds := &slowRunsDS{fakeDataSource: base}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	counts := readNavCounts(ctx, Config{Data: ds})

	// Positive: fast sources (workers, functions) succeed in parallel
	// despite ListRuns blocking until the deadline.
	if got, ok := counts["workers"]; !ok || got != 2 {
		t.Errorf("counts[workers] = %d (ok=%v), want 2", got, ok)
	}
	if got, ok := counts["functions"]; !ok || got != 3 {
		t.Errorf("counts[functions] = %d (ok=%v), want 3", got, ok)
	}

	// Negative: the timed-out source (runs) is omitted, never fabricated as 0.
	if got, ok := counts["runs"]; ok {
		t.Errorf("counts[runs] = %d, want omitted on deadline", got)
	}
}

func TestWorkersPage_RendersTaskTypeChipsAndPreservesHost(t *testing.T) {
	fake := newFakeDS()
	fake.configSnap = ConfigSnapshot{
		Workers: []worker.WorkerRegistration{
			{
				WorkerID:  "worker-notify-1",
				TaskTypes: []string{"notify.send.email", "notify.send.sms"},
				Hostname:  "Mac.lan",
				LastSeen:  time.Now().UTC(),
			},
			{
				WorkerID: "worker-empty-2",
				Hostname: "mini.lan",
				LastSeen: time.Now().UTC(),
			},
		},
	}
	h := mountWithFake(t, fake)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/console/workers", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /console/workers: status = %d, want 200", rr.Code)
	}
	body := rr.Body.String()

	// Positive: task types render as compact inline chips and host cell
	// carries the nowrap host class.
	for _, want := range []string{
		`class="worker-task-chips"`,
		`<span class="worker-task-chip">notify.send.email</span>`,
		`<span class="worker-task-chip">notify.send.sms</span>`,
		`<td class="worker-host">Mac.lan</td>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/console/workers missing %q", want)
		}
	}

	// Negative: empty task-type worker row renders em-dash fallback, not
	// an empty chip container.
	emptyRowIdx := strings.Index(body, `id="worker-row-worker-empty-2"`)
	if emptyRowIdx < 0 {
		t.Fatalf("missing row for worker-empty-2")
	}
	emptyRow := body[emptyRowIdx:]
	if end := strings.Index(emptyRow, "</tr>"); end > 0 {
		emptyRow = emptyRow[:end]
	}
	if strings.Contains(emptyRow, `class="worker-task-chips"`) {
		t.Errorf("empty worker row should not render empty .worker-task-chips")
	}
}
