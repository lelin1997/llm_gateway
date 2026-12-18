package kernel

import (
	"fmt"

	"github.com/lelin1997/llm_gateway/internal/core"
)

// ActionKind defines the allowed Kernel control outcomes returned by Hook handlers.
type ActionKind string

const (
	ActionContinue     ActionKind = "Continue"
	ActionReject       ActionKind = "Reject"
	ActionRespondLocal ActionKind = "RespondLocal"
	ActionSuggestRetry ActionKind = "SuggestRetry"
	ActionCancel       ActionKind = "Cancel"
)

// Action is the return value from a Hook handler instructing the Kernel how to proceed.
type Action struct {
	Kind          ActionKind
	Error         *core.GatewayError
	LocalResponse *core.LogicalResponse
	Reason        string
}

func Continue() Action {
	return Action{Kind: ActionContinue}
}

func Reject(err *core.GatewayError) Action {
	if err == nil {
		err = core.NewError(core.CodePolicyViolation, core.SourceComponent, "request rejected", false)
	}
	return Action{Kind: ActionReject, Error: err}
}

func RespondLocal(resp *core.LogicalResponse) Action {
	return Action{Kind: ActionRespondLocal, LocalResponse: resp}
}

func SuggestRetry(reason string) Action {
	return Action{Kind: ActionSuggestRetry, Reason: reason}
}

func Cancel(reason string) Action {
	return Action{Kind: ActionCancel, Reason: reason}
}

// ValidateAction enforces the frozen Hook permission matrix from SPEC.md.
func ValidateAction(hook core.HookID, act Action, committed bool) *core.GatewayError {
	kind := act.Kind
	if kind == "" {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, fmt.Sprintf("empty action returned at %s", hook), false)
	}

	switch hook {
	case core.H01OnRequestHeaders:
		if kind == ActionContinue || kind == ActionReject || kind == ActionCancel {
			return nil
		}
	case core.H02OnRequestReady:
		if kind == ActionContinue || kind == ActionReject || kind == ActionRespondLocal || kind == ActionCancel {
			if kind == ActionRespondLocal && act.LocalResponse == nil {
				return core.NewError(core.CodeIllegalAction, core.SourceKernel, "RespondLocal requires non-nil LocalResponse", false)
			}
			return nil
		}
	case core.H03BeforeUpstreamAttempt:
		if kind == ActionContinue || kind == ActionReject || kind == ActionRespondLocal || kind == ActionCancel {
			if kind == ActionRespondLocal && act.LocalResponse == nil {
				return core.NewError(core.CodeIllegalAction, core.SourceKernel, "RespondLocal requires non-nil LocalResponse", false)
			}
			return nil
		}
	case core.H11OnUpstreamRequestReady:
		if kind == ActionContinue || kind == ActionReject || kind == ActionCancel {
			return nil
		}
	case core.H04OnUpstreamHeaders:
		if kind == ActionContinue || kind == ActionReject || kind == ActionCancel {
			return nil
		}
	case core.H05OnUpstreamData:
		if kind == ActionContinue || kind == ActionCancel {
			return nil
		}
	case core.H06OnUpstreamAttemptEnd:
		if kind == ActionContinue || kind == ActionSuggestRetry {
			return nil
		}
	case core.H07OnResponseHeaders:
		if kind == ActionContinue || kind == ActionCancel {
			return nil
		}
		if kind == ActionReject {
			if committed {
				return core.NewError(core.CodePostCommitMutation, core.SourceKernel, "cannot Reject at H07 after response headers committed", false)
			}
			return nil
		}
	case core.H08OnResponseData:
		if kind == ActionContinue || kind == ActionReject || kind == ActionCancel {
			return nil
		}
	case core.H09OnResponseEnd:
		if kind == ActionContinue || kind == ActionReject || kind == ActionCancel {
			return nil
		}
	case core.H10OnRequestComplete:
		if kind == ActionContinue {
			return nil
		}
	default:
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, fmt.Sprintf("unknown hook %s", hook), false)
	}

	return core.NewError(core.CodeIllegalAction, core.SourceKernel, fmt.Sprintf("action %s is not permitted in hook %s", kind, hook), false)
}
