// nav_counts.go owns the Batch-9 nav-badge count endpoint.
//
// The console nav (layout.html) renders on EVERY page. Putting ten
// ListX scans into every page render would make the nav the most
// expensive thing on the page. Instead the nav ships static badge
// placeholders (`<span data-nav-count="<key>">`) and a small client
// script (assets/sources/nav-counts.js) fetches this one JSON endpoint
// once after load and fills the badges.
//
// Honesty contract: a source that errors or times out is OMITTED from
// the payload entirely. Probes fan out concurrently so one slow scan
// (e.g., 1,000 runs) never starves fast registries (workers, functions,
// dlq) into reporting stale or fabricated 0 badges.
package console

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// navCountsTimeout bounds the concurrent fan-out. Every probe runs in
// parallel under this shared deadline so one slow scan cannot starve
// its siblings; any probe that misses the deadline is omitted.
const (
	navCountsTimeout  = 4 * time.Second
	navCountProbesMax = 32
	dlqCountScanMax   = 500
)

type navCountProbe struct {
	key string
	fn  func(context.Context) (int, error)
}

type navCountSlot struct {
	key string
	val int
	ok  bool
}

// readNavCounts fans out every nav-count probe concurrently and collects
// each confirmed count into a fresh map. Returns an empty (non-nil) map
// when no data source is wired.
func readNavCounts(ctx context.Context, cfg Config) map[string]int {
	if ctx == nil {
		panic("readNavCounts: ctx is nil")
	}
	if navCountsTimeout <= 0 {
		panic("readNavCounts: non-positive timeout")
	}
	counts := make(map[string]int, 12)
	if cfg.Data == nil {
		return counts
	}
	rctx, cancel := context.WithTimeout(ctx, navCountsTimeout)
	defer cancel()
	probes := navCountProbes(cfg.Data)
	results := runNavCountProbes(rctx, probes)
	for i := 0; i < len(results) && i < navCountProbesMax; i++ {
		if results[i].ok {
			counts[results[i].key] = results[i].val
		}
	}
	return counts
}

// navCountProbes builds the fixed bounded list of independent count
// reads for the nav badges and workspace sub-tabs.
func navCountProbes(ds DataSource) []navCountProbe {
	if ds == nil {
		panic("navCountProbes: ds is nil")
	}
	probes := []navCountProbe{
		{"workflows", func(c context.Context) (int, error) {
			v, err := ds.ListWorkflows(c)
			return len(v), err
		}},
		{"runs", func(c context.Context) (int, error) {
			v, err := ds.ListRuns(c, "")
			return len(v), err
		}},
		{"triggers", func(c context.Context) (int, error) {
			v, err := ds.ListTriggers(c)
			return len(v), err
		}},
		{"dlq", func(c context.Context) (int, error) {
			v, err := ds.ListDeadLetters(c, dlqCountScanMax)
			return len(v), err
		}},
		{"consumers", func(c context.Context) (int, error) {
			v, err := ds.ListConsumers(c)
			return len(v), err
		}},
		{"connections", func(c context.Context) (int, error) {
			v, err := ds.ListConnections(c)
			return len(v), err
		}},
		{"kv", func(c context.Context) (int, error) {
			v, err := ds.ListKVBuckets(c)
			return len(v), err
		}},
		{"services", func(c context.Context) (int, error) {
			v, err := ds.ListServiceRows(c)
			return len(v), err
		}},
		{"workers", func(c context.Context) (int, error) {
			v, err := ds.ListWorkerRows(c)
			return len(v), err
		}},
		{"functions", func(c context.Context) (int, error) {
			v, err := ds.AggregateTaskTypes(c)
			return len(v), err
		}},
		{"streams", func(c context.Context) (int, error) {
			snap, err := ds.ConfigSnapshot(c)
			return len(snap.Streams), err
		}},
	}
	if len(probes) == 0 || len(probes) > navCountProbesMax {
		panic("navCountProbes: probe count out of bounds")
	}
	return probes
}

// runNavCountProbes executes every probe concurrently into its own
// disjoint result slot so no mutex is needed and -race stays clean.
func runNavCountProbes(
	ctx context.Context, probes []navCountProbe,
) []navCountSlot {
	if ctx == nil {
		panic("runNavCountProbes: ctx is nil")
	}
	if len(probes) > navCountProbesMax {
		panic("runNavCountProbes: probes exceeds bound")
	}
	results := make([]navCountSlot, len(probes))
	var wg sync.WaitGroup
	for i := 0; i < len(probes); i++ {
		wg.Add(1)
		go func(idx int, p navCountProbe) {
			defer wg.Done()
			n, err := p.fn(ctx)
			if err != nil || ctx.Err() != nil {
				return
			}
			results[idx] = navCountSlot{key: p.key, val: n, ok: true}
		}(i, probes[i])
	}
	wg.Wait()
	return results
}

// serveNavCounts answers GET /console/api/nav-counts with the per-item
// count map. Loopback-trusted via the console mount path. Always 200
// with a (possibly partial) object — the client renders only the keys
// present, so a degraded read surfaces as fewer badges, never an error.
func serveNavCounts(
	w http.ResponseWriter, r *http.Request, cfg Config,
) {
	if w == nil {
		panic("serveNavCounts: w is nil")
	}
	if r == nil {
		panic("serveNavCounts: r is nil")
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	counts := readNavCounts(r.Context(), cfg)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	encoded, err := json.Marshal(counts)
	if err != nil {
		http.Error(w, "encode failed", http.StatusInternalServerError)
		return
	}
	_, _ = w.Write(encoded)
}
