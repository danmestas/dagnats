// brand_logo_test.go pins the sculpted DagNats SVG brand lockup and
// clean IBM Plex Sans wordmark (matching the Notify family shell),
// verifying the retired green dot and monospace ASCII "dagnats://"
// scheme mark are gone.
//
// Methodology:
//   - In-memory fakeDataSource feeds the layout via console.Mount.
//   - httptest.Recorder renders /console/ and /console/assets/favicon.svg.
//   - Positive + negative assertions; nothing shared across tests.
package console

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestBrandLogo_svgIconAndSansWordmark(t *testing.T) {
	fake := newFakeDS()
	h := mountWithFake(t, fake)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/console/", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /console/: status = %d, want 200", rr.Code)
	}
	body := rr.Body.String()

	// Positive space: sculpted SVG icon + clean sans DagNats wordmark.
	for _, want := range []string{
		`class="console-brand-logo"`,
		`/console/assets/favicon.svg?v=`,
		`<span class="console-brand-name">DagNats</span>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("brand markup missing %q", want)
		}
	}

	// Negative space: retired green dot and ASCII "://" scheme mark are gone.
	for _, retired := range []string{
		`class="console-mark"`,
		`class="console-name-scheme"`,
	} {
		if strings.Contains(body, retired) {
			t.Errorf("brand markup still contains retired %q", retired)
		}
	}

	// SVG favicon asset serves cleanly with image/svg+xml.
	rrSVG := httptest.NewRecorder()
	h.ServeHTTP(rrSVG, httptest.NewRequest(
		http.MethodGet, "/console/assets/favicon.svg", nil,
	))
	if rrSVG.Code != http.StatusOK {
		t.Fatalf("GET favicon.svg: status = %d, want 200", rrSVG.Code)
	}
	if !strings.Contains(rrSVG.Header().Get("Content-Type"), "image/svg+xml") {
		t.Errorf("favicon.svg Content-Type = %q", rrSVG.Header().Get("Content-Type"))
	}
	if !strings.Contains(rrSVG.Body.String(), "<svg") {
		t.Errorf("favicon.svg body missing <svg root")
	}
}
