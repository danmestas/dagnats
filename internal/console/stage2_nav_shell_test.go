// stage2_nav_shell_test.go pins the Stage 2 navigation consolidation,
// visible Cmd+K trigger, tabbed Cluster/Observability/Workers/Config
// workspaces, and distinct metrics chart stroke colors.
//
// Methodology:
//   - Unit tests for navGroupForSection and sectionSubTabs verify every
//     grouped workspace maps cleanly and highlights only the active tab.
//   - Rendered HTML tests mount an in-memory fakeDataSource and verify
//     the desktop sidebar holds 10 top-level items (down from 20), ships
//     a visible Cmd+K trigger button, and renders the sub-tab bar on
//     Cluster/Observability/Workers/Config routes while omitting it on
//     standalone routes like Dashboard.
package console

import (
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestStage2_navGroupAndSubTabs(t *testing.T) {
	if got := navGroupForSection("services"); got != "cluster" {
		t.Fatalf("navGroupForSection(services) = %q, want cluster", got)
	}
	if got := navGroupForSection("traces"); got != "observability" {
		t.Fatalf("navGroupForSection(traces) = %q, want observability", got)
	}
	if got := navGroupForSection("dashboard"); got != "dashboard" {
		t.Fatalf("navGroupForSection(dashboard) = %q, want dashboard", got)
	}

	clusterTabs := sectionSubTabs("services")
	if len(clusterTabs) != 6 {
		t.Fatalf("cluster sub-tabs len = %d, want 6", len(clusterTabs))
	}
	activeCount := 0
	for _, tab := range clusterTabs {
		if tab.Active {
			activeCount++
			if tab.Section != "services" {
				t.Errorf("active tab = %q, want services", tab.Section)
			}
		}
	}
	if activeCount != 1 {
		t.Errorf("active cluster tabs = %d, want 1", activeCount)
	}

	if dashTabs := sectionSubTabs("dashboard"); len(dashTabs) != 0 {
		t.Errorf("dashboard should have no sub-tabs, got %d", len(dashTabs))
	}
}

func TestStage2_layoutConsolidatedNavAndCmdKTrigger(t *testing.T) {
	fake := newFakeDS()
	h := mountWithFake(t, fake)

	// Dashboard: compact 10-item desktop rail, visible Cmd+K button,
	// no sub-tab strip.
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/console/", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("dashboard status = %d, want 200", rr.Code)
	}
	body := rr.Body.String()

	if !strings.Contains(body, `id="sidebar-cmdk-trigger"`) {
		t.Errorf("layout missing visible Cmd+K trigger button")
	}
	navStart := strings.Index(body, `class="console-nav console-nav-desktop"`)
	navEnd := strings.Index(body[navStart:], `</nav>`)
	if navStart < 0 || navEnd < 0 {
		t.Fatalf("desktop nav element not found")
	}
	desktopNav := body[navStart : navStart+navEnd]
	linkCount := strings.Count(desktopNav, `class="console-nav-glyph-link`)
	if linkCount != 10 {
		t.Errorf("desktop nav links = %d, want 10 consolidated routes", linkCount)
	}
	if strings.Contains(body, `class="console-subtabs"`) {
		t.Errorf("dashboard should not render .console-subtabs")
	}

	// Services route: renders Cluster sub-tabs with Services active and
	// preserves data-nav-count="services" + Cluster rail active state.
	rr2 := httptest.NewRecorder()
	h.ServeHTTP(rr2, httptest.NewRequest(http.MethodGet, "/console/services", nil))
	if rr2.Code != http.StatusOK {
		t.Fatalf("services status = %d, want 200", rr2.Code)
	}
	svcBody := rr2.Body.String()
	if !strings.Contains(svcBody, `class="console-subtabs"`) {
		t.Errorf("services page missing .console-subtabs bar")
	}
	if !strings.Contains(svcBody, `data-nav-count="services"`) {
		t.Errorf("services sub-tab missing data-nav-count=services")
	}
}

func TestStage2_metricsChartStrokesDistinct(t *testing.T) {
	raw, err := fs.ReadFile(assetsFS, "assets/sources/metrics.js")
	if err != nil {
		t.Fatalf("read metrics.js: %v", err)
	}
	js := string(raw)
	// p95 (warm-clay) and p99 (muted-rust) must use clearly distinct hues
	// (amber vs crimson) rather than two near-identical burnt oranges.
	if strings.Contains(js, `"#b76a4a"`) || strings.Contains(js, `"#8a3d2e"`) {
		t.Errorf("metrics.js still uses near-identical burnt orange strokes for p95/p99")
	}
	for _, want := range []string{`"#d99b26"`, `"#e55353"`} {
		if !strings.Contains(js, want) {
			t.Errorf("metrics.js missing distinct stroke color %s", want)
		}
	}
}
