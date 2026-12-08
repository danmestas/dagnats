package console

// audit_actions.go is the single source of truth for the audit-action
// vocabulary the console emits. Every call site that writes an action
// string passes one of these constants, not a string literal — the
// audit log filter, the audit-log table renderer, and the per-target
// link-back rules all key on the same finite enum.
//
// Outcomes are also constants: "success" / "denied" / "failed". An
// action call site picks one based on the result of the operation.
//
// Adding a new action: declare a constant here, update the audit log
// template's action filter dropdown (templates/audit_log.html), and
// pass the constant to actionAttempt at the call site.

// AuditAction is the short verb tag identifying one operator action.
// String form lives in the AuditEvent.Action field, in the URL query
// parameter that filters the audit log, and in the audit-log table.
type AuditAction string

const (
	// ActionDLQRetry — operator re-injected a dead-letter entry as a
	// fresh run. The replay step is followed by a best-effort discard
	// of the original entry; the discard outcome lands in Data.
	ActionDLQRetry AuditAction = "dlq.retry"

	// ActionDLQDiscard — operator removed a dead-letter entry
	// permanently. No undo by default; see ActionDLQUndoDiscard
	// for the soft-discard variant.
	ActionDLQDiscard AuditAction = "dlq.discard"

	// ActionDLQUndoDiscard — reserved for the soft-discard-with-undo
	// variant the brief mentions. Constant declared so the audit-log
	// filter dropdown can show the action when the soft-discard
	// behaviour lands; emit sites are gated until then.
	ActionDLQUndoDiscard AuditAction = "dlq.undo-discard"

	// ActionTriggerEnable / ActionTriggerDisable — operator flipped a
	// trigger's enabled bit. Target is the trigger id; Data records
	// the kind (cron / webhook / subject / http) so the audit log
	// stays grokkable without joining back to ListTriggers.
	ActionTriggerEnable  AuditAction = "trigger.enable"
	ActionTriggerDisable AuditAction = "trigger.disable"

	// ActionTriggerFireManual — operator clicked Fire-now on a cron
	// or webhook trigger to force one immediate run (#352). Target is
	// the trigger id; Data records the workflow id + the new run id
	// on success, or the rejection reason ("read_only",
	// "rate_limited", "not_fireable", "disabled", "engine_error") on
	// the denied / failed paths.
	ActionTriggerFireManual AuditAction = "trigger.fire.manual"

	// ActionTriggerCreate / ActionTriggerUpdate / ActionTriggerDelete —
	// operator added, edited, or removed a trigger via the console CRUD
	// surface. Target is the trigger id; Data records the kind on
	// create, the patched config fields on update, and the rejection
	// reason ("read_only", "invalid", "not_found", "engine_error") on
	// the denied / failed paths.
	ActionTriggerCreate AuditAction = "trigger.create"
	ActionTriggerUpdate AuditAction = "trigger.update"
	ActionTriggerDelete AuditAction = "trigger.delete"

	// ActionWorkflowRun — operator started a fresh run from the
	// inline Run button on the workflows list. Target is the
	// workflow name; Data carries the new run id on success and
	// the rejection reason ("read_only", "input_required",
	// "engine_error") on the denied / failed paths. Scope is
	// limited to no-input workflows for R8; the typed-input form
	// path remains out of scope.
	ActionWorkflowRun AuditAction = "workflow.run"

	// ActionRunCancel — operator requested cancellation of a
	// non-terminal run. Target is the run id; Data carries the
	// rejection reason ("read_only", "terminal", "not_found",
	// "engine_error") on the denied / failed paths. Cancellation is
	// asynchronous, so a success row means the cancel event was
	// accepted, not that the run has stopped.
	ActionRunCancel AuditAction = "run.cancel"

	// ActionRunSignal — operator sent a named signal to a run. Target
	// is the run id; Data carries the signal name on success, or the
	// rejection reason ("read_only", "invalid", "invalid_json",
	// "terminal", "not_found", "engine_error") on the denied / failed
	// paths.
	ActionRunSignal AuditAction = "run.signal"

	// ActionRunReplay — operator replayed a terminal run (with its
	// original or edited JSON input) as a fresh run. Target is the
	// original run id; Data carries the new run id on success.
	ActionRunReplay AuditAction = "run.replay"

	// ActionGrantControlPlane — the orchestrator stamped (or stripped)
	// the control-plane capability on a dispatched step per the grant
	// policy (#380, ADR-021). Actor is "orchestrator"; Target is the
	// workflow name; Outcome is "success" when granted, "denied" when
	// stripped. Emitted engine-side, not from a console operator action.
	ActionGrantControlPlane AuditAction = "grant.control_plane"

	// ActionRuntimeRegister — a control-plane-bearing run registered a
	// runtime-defined workflow. Actor is "runtime:<owner_run_id>";
	// Target is the scoped workflow name; Data carries root/owner run
	// ids. Outcome "denied" on namespace/quota rejection.
	ActionRuntimeRegister AuditAction = "runtime.register"

	// ActionRuntimeSpawn — a run spawned a child run via the control
	// plane. Same actor/target shape as ActionRuntimeRegister.
	ActionRuntimeSpawn AuditAction = "runtime.spawn"

	// ActionRuntimePromote — a run promoted a runtime-defined workflow
	// to the durable catalog. Governed by the grant policy's promote
	// list (#380); Outcome "denied" when the workflow is not authorized.
	ActionRuntimePromote AuditAction = "runtime.promote"

	// ActionRuntimeBudget — a run queried its tree's quota budget over the
	// control plane. Only the nonce-denied path emits a row (outcome
	// "denied"); a successful read is not audited (it mutates nothing).
	ActionRuntimeBudget AuditAction = "runtime.budget"
)

// String returns the action's wire form. Centralising the cast keeps
// call sites readable: `string(ActionDLQRetry)` is noisy at every
// usage; `ActionDLQRetry.String()` reads as English.
func (a AuditAction) String() string {
	if a == "" {
		panic("AuditAction.String: empty action")
	}
	return string(a)
}

// AuditOutcome is the per-event outcome string. Same single-source-of-
// truth shape as AuditAction; emit sites pass an OutcomeXxx constant
// rather than a literal.
type AuditOutcome string

const (
	OutcomeSuccess AuditOutcome = "success"
	OutcomeDenied  AuditOutcome = "denied"
	OutcomeFailed  AuditOutcome = "failed"
)

// String returns the outcome's wire form. Matches AuditAction.String.
func (o AuditOutcome) String() string {
	if o == "" {
		panic("AuditOutcome.String: empty outcome")
	}
	return string(o)
}

// auditActionsAll is the list the audit-log filter dropdown renders.
// Order matches the dropdown's option order so the rendered HTML
// stays stable between server restarts. Adding a new constant above
// also requires extending this list.
var auditActionsAll = []AuditAction{
	ActionDLQRetry,
	ActionDLQDiscard,
	ActionDLQUndoDiscard,
	ActionTriggerEnable,
	ActionTriggerDisable,
	ActionTriggerFireManual,
	ActionTriggerCreate,
	ActionTriggerUpdate,
	ActionTriggerDelete,
	ActionWorkflowRun,
	ActionRunCancel,
	ActionRunSignal,
	ActionRunReplay,
	ActionGrantControlPlane,
	ActionRuntimeRegister,
	ActionRuntimeSpawn,
	ActionRuntimePromote,
	ActionRuntimeBudget,
}

// AuditActionList returns a defensive copy of the registered action
// constants. Used by the audit-log filter renderer; keeping the
// returned slice independent of the package-level slice prevents
// callers from mutating the source of truth.
func AuditActionList() []AuditAction {
	out := make([]AuditAction, len(auditActionsAll))
	copy(out, auditActionsAll)
	return out
}
