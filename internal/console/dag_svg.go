// dag_svg.go computes a deterministic, server-rendered layered SVG DAG
// layout for /console/runs/<id>. Iterative topological layering (no
// recursion, bounded loops) keeps bundle size at zero JS and gives
// operators immediate visibility into parallel branches and failures.
package console

import (
	"fmt"

	"github.com/danmestas/dagnats/dag"
)

// DAGNode holds geometry and runtime status for one workflow step box.
type DAGNode struct {
	ID       string
	Task     string
	Status   string
	Duration string
	Attempts int
	Error    string
	IsFailed bool
	Layer    int
	Row      int
	X        int
	Y        int
	W        int
	H        int
}

// DAGEdge is one directed dependency connector between two step boxes.
type DAGEdge struct {
	FromID  string
	ToID    string
	Path    string
	Skipped bool
}

// DAGGraph is the complete SVG viewBox and geometry payload rendered by
// templates/run_detail.html.
type DAGGraph struct {
	Width  int
	Height int
	Nodes  []DAGNode
	Edges  []DAGEdge
}

const (
	dagNodeW   = 176
	dagNodeH   = 56
	dagColGap  = 54
	dagRowGap  = 18
	dagPadX    = 16
	dagPadY    = 16
	dagMaxStep = 256
)

// buildDAGGraph lays out def.Steps left-to-right by dependency depth
// and annotates each node with runtime state from run and stepRows.
func buildDAGGraph(
	def dag.WorkflowDef, run dag.WorkflowRun, stepRows []stepRow,
) DAGGraph {
	if dagNodeW <= 0 || dagNodeH <= 0 {
		panic("buildDAGGraph: non-positive node dimensions")
	}
	if len(def.Steps) == 0 {
		return DAGGraph{}
	}
	stepCount := len(def.Steps)
	if stepCount > dagMaxStep {
		stepCount = dagMaxStep
	}
	layers := computeDAGLayers(def.Steps[:stepCount])
	durations := durationByStepID(stepRows)
	nodes, byID, maxLayer, maxRows := placeDAGNodes(
		def.Steps[:stepCount], layers, run, durations,
	)
	edges := buildDAGEdges(def.Steps[:stepCount], byID)
	width := dagPadX*2 + (maxLayer+1)*dagNodeW + maxLayer*dagColGap
	height := dagPadY*2 + maxRows*dagNodeH + max(0, maxRows-1)*dagRowGap
	if width <= 0 || height <= 0 {
		panic("buildDAGGraph: computed non-positive canvas dimensions")
	}
	return DAGGraph{
		Width:  width,
		Height: height,
		Nodes:  nodes,
		Edges:  edges,
	}
}

// computeDAGLayers assigns each step a topological depth iteratively
// (no recursion). Relaxing len(steps) passes guarantees convergence on
// any acyclic graph and safely caps depth if a corrupt def has a cycle.
func computeDAGLayers(steps []dag.StepDef) map[string]int {
	if len(steps) == 0 {
		panic("computeDAGLayers: steps is empty")
	}
	if len(steps) > dagMaxStep {
		panic("computeDAGLayers: steps exceeds dagMaxStep")
	}
	layers := make(map[string]int, len(steps))
	for i := 0; i < len(steps); i++ {
		layers[steps[i].ID] = 0
	}
	for pass := 0; pass < len(steps); pass++ {
		changed := false
		for i := 0; i < len(steps); i++ {
			s := steps[i]
			best := layers[s.ID]
			for j := 0; j < len(s.DependsOn) && j < dagMaxStep; j++ {
				if depL, ok := layers[s.DependsOn[j]]; ok && depL+1 > best {
					best = depL + 1
				}
			}
			if best > layers[s.ID] && best < len(steps) {
				layers[s.ID] = best
				changed = true
			}
		}
		if !changed {
			break
		}
	}
	return layers
}

func placeDAGNodes(
	steps []dag.StepDef,
	layers map[string]int,
	run dag.WorkflowRun,
	durations map[string]string,
) ([]DAGNode, map[string]DAGNode, int, int) {
	if len(steps) == 0 {
		panic("placeDAGNodes: steps is empty")
	}
	if len(steps) > dagMaxStep {
		panic("placeDAGNodes: steps exceeds dagMaxStep")
	}
	if layers == nil {
		panic("placeDAGNodes: layers is nil")
	}
	rowCounts := make(map[int]int)
	nodes := make([]DAGNode, 0, len(steps))
	byID := make(map[string]DAGNode, len(steps))
	maxLayer := 0
	maxRows := 1

	for i := 0; i < len(steps); i++ {
		s := steps[i]
		layer := layers[s.ID]
		row := rowCounts[layer]
		rowCounts[layer] = row + 1
		if layer > maxLayer {
			maxLayer = layer
		}
		if row+1 > maxRows {
			maxRows = row + 1
		}
		st := run.Steps[s.ID]
		statusStr := st.Status.String()
		if _, exists := run.Steps[s.ID]; !exists {
			statusStr = "pending"
		}
		node := DAGNode{
			ID:       s.ID,
			Task:     s.Task,
			Status:   statusStr,
			Duration: durations[s.ID],
			Attempts: st.Attempts,
			Error:    st.Error,
			IsFailed: st.Status == dag.StepStatusFailed,
			Layer:    layer,
			Row:      row,
			X:        dagPadX + layer*(dagNodeW+dagColGap),
			Y:        dagPadY + row*(dagNodeH+dagRowGap),
			W:        dagNodeW,
			H:        dagNodeH,
		}
		nodes = append(nodes, node)
		byID[s.ID] = node
	}
	return nodes, byID, maxLayer, maxRows
}

func buildDAGEdges(
	steps []dag.StepDef, byID map[string]DAGNode,
) []DAGEdge {
	if len(steps) == 0 {
		panic("buildDAGEdges: steps is empty")
	}
	if len(steps) > dagMaxStep {
		panic("buildDAGEdges: steps exceeds dagMaxStep")
	}
	if byID == nil {
		panic("buildDAGEdges: byID is nil")
	}
	edges := make([]DAGEdge, 0, len(steps))
	for i := 0; i < len(steps); i++ {
		to, ok := byID[steps[i].ID]
		if !ok {
			continue
		}
		for j := 0; j < len(steps[i].DependsOn) && j < dagMaxStep; j++ {
			from, ok := byID[steps[i].DependsOn[j]]
			if !ok {
				continue
			}
			x1 := from.X + from.W
			y1 := from.Y + from.H/2
			x2 := to.X
			y2 := to.Y + to.H/2
			mx := (x1 + x2) / 2
			path := fmt.Sprintf("M %d %d C %d %d, %d %d, %d %d",
				x1, y1, mx, y1, mx, y2, x2, y2)
			edges = append(edges, DAGEdge{
				FromID:  from.ID,
				ToID:    to.ID,
				Path:    path,
				Skipped: to.Status == "skipped" || to.Status == "pending",
			})
		}
	}
	return edges
}

func durationByStepID(rows []stepRow) map[string]string {
	if dagMaxStep <= 0 {
		panic("durationByStepID: invalid dagMaxStep")
	}
	out := make(map[string]string, min(len(rows), dagMaxStep))
	for i := 0; i < len(rows) && i < dagMaxStep; i++ {
		if rows[i].Duration != "" && rows[i].Duration != "—" {
			out[rows[i].ID] = rows[i].Duration
		}
	}
	if len(out) > len(rows) {
		panic("durationByStepID: output exceeds input count")
	}
	return out
}
