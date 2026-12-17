package componentsdk

import (
	"fmt"
	"strings"
)

// FieldID identifies a typed data projection field a Worker Handler can declare it needs.
type FieldID string

const (
	FieldRequestHeaders     FieldID = "request_headers"
	FieldLogicalModel       FieldID = "logical_model"
	FieldLogicalMetadata    FieldID = "logical_metadata"
	FieldLogicalRequestBody FieldID = "logical_request_body"
	FieldTarget             FieldID = "target"
	FieldNativeHeaders      FieldID = "native_headers"
	FieldNativeRequestBody  FieldID = "native_request_body"
	FieldUpstreamHeaders    FieldID = "upstream_headers"
	FieldUpstreamEventMeta  FieldID = "upstream_event_meta"
	FieldUpstreamEventRaw   FieldID = "upstream_event_raw"
	FieldAttemptOutcome     FieldID = "attempt_outcome"
	FieldAttemptUsage       FieldID = "attempt_usage"
	FieldResponseHeaders    FieldID = "response_headers"
	FieldResponseEventMeta  FieldID = "response_event_meta"
	FieldResponseEventRaw   FieldID = "response_event_raw"
	FieldElapsedTime        FieldID = "elapsed_time"
)

// FieldMask is a compact O(1) bitset compiled by Master per (worker, hook) from
// Declared ∩ ManifestAllowed ∩ HookLegalFields.
type FieldMask uint32

var fieldBitMap = map[FieldID]FieldMask{
	FieldRequestHeaders:     1 << 0,
	FieldLogicalModel:       1 << 1,
	FieldLogicalMetadata:    1 << 2,
	FieldLogicalRequestBody: 1 << 3,
	FieldTarget:             1 << 4,
	FieldNativeHeaders:      1 << 5,
	FieldNativeRequestBody:  1 << 6,
	FieldUpstreamHeaders:    1 << 7,
	FieldUpstreamEventMeta:  1 << 8,
	FieldUpstreamEventRaw:   1 << 9,
	FieldAttemptOutcome:     1 << 10,
	FieldAttemptUsage:       1 << 11,
	FieldResponseHeaders:    1 << 12,
	FieldResponseEventMeta:  1 << 13,
	FieldResponseEventRaw:   1 << 14,
	FieldElapsedTime:        1 << 15,
}

func IsKnownField(f FieldID) bool {
	_, ok := fieldBitMap[f]
	return ok
}

func (m FieldMask) Has(f FieldID) bool {
	bit, ok := fieldBitMap[f]
	return ok && (m&bit) != 0
}

func (m FieldMask) Set(f FieldID) FieldMask {
	if bit, ok := fieldBitMap[f]; ok {
		return m | bit
	}
	return m
}

func (m FieldMask) CanonicalKey() uint32 {
	return uint32(m)
}

func MaskFromFields(fields []FieldID) (FieldMask, error) {
	var m FieldMask
	for _, f := range fields {
		if !IsKnownField(f) {
			return 0, fmt.Errorf("unknown SDK field %q", f)
		}
		m = m.Set(f)
	}
	return m, nil
}

// HandlerFieldDecl captures the compile-time field requirements declared by one Hook handler.
type HandlerFieldDecl struct {
	Hook           HookID    `json:"hook"`
	RequiredFields []FieldID `json:"required_fields,omitempty"`
	OptionalFields []FieldID `json:"optional_fields,omitempty"`
	Legacy         bool      `json:"legacy,omitempty"`
}

// HandlerOption configures Handler-level data declarations when registering Hook callbacks.
type HandlerOption func(*HandlerFieldDecl)

// WithFields declares required fields for a Hook handler.
// Master verifies Declared ∩ ManifestAllowed ∩ HookLegal at install/compile time.
func WithFields(fields ...FieldID) HandlerOption {
	return func(d *HandlerFieldDecl) {
		d.Legacy = false
		d.RequiredFields = append(d.RequiredFields, fields...)
	}
}

// WithOptionalFields declares optional fields omitted gracefully if disallowed or unavailable.
func WithOptionalFields(fields ...FieldID) HandlerOption {
	return func(d *HandlerFieldDecl) {
		d.Legacy = false
		d.OptionalFields = append(d.OptionalFields, fields...)
	}
}

var hookLegalMask = map[HookID]FieldMask{
	H01OnRequestHeaders: FieldMask(0).
		Set(FieldRequestHeaders).
		Set(FieldElapsedTime),
	H02OnRequestReady: FieldMask(0).
		Set(FieldRequestHeaders).
		Set(FieldLogicalModel).
		Set(FieldLogicalMetadata).
		Set(FieldLogicalRequestBody).
		Set(FieldElapsedTime),
	H03BeforeUpstreamAttempt: FieldMask(0).
		Set(FieldLogicalModel).
		Set(FieldLogicalMetadata).
		Set(FieldLogicalRequestBody).
		Set(FieldTarget).
		Set(FieldElapsedTime),
	H11OnUpstreamRequestReady: FieldMask(0).
		Set(FieldLogicalModel).
		Set(FieldTarget).
		Set(FieldNativeHeaders).
		Set(FieldNativeRequestBody).
		Set(FieldElapsedTime),
	H04OnUpstreamHeaders: FieldMask(0).
		Set(FieldLogicalModel).
		Set(FieldTarget).
		Set(FieldUpstreamHeaders).
		Set(FieldElapsedTime),
	H05OnUpstreamData: FieldMask(0).
		Set(FieldLogicalModel).
		Set(FieldTarget).
		Set(FieldUpstreamEventMeta).
		Set(FieldUpstreamEventRaw).
		Set(FieldElapsedTime),
	H06OnUpstreamAttemptEnd: FieldMask(0).
		Set(FieldLogicalModel).
		Set(FieldTarget).
		Set(FieldAttemptOutcome).
		Set(FieldAttemptUsage).
		Set(FieldElapsedTime),
	H07OnResponseHeaders: FieldMask(0).
		Set(FieldLogicalModel).
		Set(FieldResponseHeaders).
		Set(FieldAttemptOutcome).
		Set(FieldElapsedTime),
	H08OnResponseData: FieldMask(0).
		Set(FieldLogicalModel).
		Set(FieldResponseEventMeta).
		Set(FieldResponseEventRaw).
		Set(FieldElapsedTime),
	H09OnResponseEnd: FieldMask(0).
		Set(FieldLogicalModel).
		Set(FieldResponseEventMeta).
		Set(FieldElapsedTime),
	H10OnRequestComplete: FieldMask(0).
		Set(FieldLogicalModel).
		Set(FieldAttemptOutcome).
		Set(FieldAttemptUsage).
		Set(FieldElapsedTime),
}

// LegacyHookMask preserves bounded v1.2 Hook projections when older Workers omit explicit field declarations.
var legacyHookMask = map[HookID]FieldMask{
	H01OnRequestHeaders:       FieldMask(0).Set(FieldRequestHeaders),
	H02OnRequestReady:         FieldMask(0).Set(FieldLogicalModel).Set(FieldLogicalMetadata).Set(FieldLogicalRequestBody),
	H03BeforeUpstreamAttempt:  FieldMask(0).Set(FieldLogicalModel).Set(FieldLogicalMetadata).Set(FieldLogicalRequestBody).Set(FieldTarget),
	H11OnUpstreamRequestReady: FieldMask(0).Set(FieldLogicalModel).Set(FieldTarget).Set(FieldNativeHeaders).Set(FieldNativeRequestBody),
	H04OnUpstreamHeaders:      FieldMask(0).Set(FieldLogicalModel).Set(FieldTarget).Set(FieldUpstreamHeaders),
	H05OnUpstreamData:         FieldMask(0).Set(FieldLogicalModel).Set(FieldTarget).Set(FieldUpstreamEventMeta).Set(FieldUpstreamEventRaw),
	H06OnUpstreamAttemptEnd:   FieldMask(0).Set(FieldLogicalModel).Set(FieldTarget).Set(FieldAttemptOutcome).Set(FieldAttemptUsage),
	H07OnResponseHeaders:      FieldMask(0).Set(FieldLogicalModel).Set(FieldResponseHeaders),
	H08OnResponseData:         FieldMask(0).Set(FieldLogicalModel).Set(FieldResponseEventMeta).Set(FieldResponseEventRaw),
	H09OnResponseEnd:          FieldMask(0).Set(FieldLogicalModel).Set(FieldResponseEventMeta),
	H10OnRequestComplete:      FieldMask(0).Set(FieldLogicalModel).Set(FieldAttemptOutcome).Set(FieldAttemptUsage),
}

func HookLegalMask(h HookID) (FieldMask, bool) {
	m, ok := hookLegalMask[h]
	return m, ok
}

func LegacyHookMask(h HookID) FieldMask {
	return legacyHookMask[h]
}

// CompileEffectiveFieldMask computes Required/Optional ∩ ManifestAllowed ∩ HookLegalFields.
// Any unknown, hook-illegal, or manifest-disallowed REQUIRED field is rejected fail-closed.
func CompileEffectiveFieldMask(decl HandlerFieldDecl, manifestAllowed []FieldID) (FieldMask, error) {
	legal, ok := hookLegalMask[decl.Hook]
	if !ok {
		return 0, fmt.Errorf("unsupported hook %q in field declaration", decl.Hook)
	}

	hasManifestCap := manifestAllowed != nil
	var manifestMask FieldMask
	if hasManifestCap {
		for _, f := range manifestAllowed {
			if !IsKnownField(f) {
				return 0, fmt.Errorf("hook %s manifest allowed_fields contains unknown field %q", decl.Hook, f)
			}
			manifestMask = manifestMask.Set(f)
		}
	}

	if decl.Legacy {
		eff := legacyHookMask[decl.Hook] & legal
		if hasManifestCap {
			eff &= manifestMask
		}
		return eff, nil
	}

	var eff FieldMask
	for _, f := range decl.RequiredFields {
		if !IsKnownField(f) {
			return 0, fmt.Errorf("hook %s declares unknown required field %q", decl.Hook, f)
		}
		if !legal.Has(f) {
			return 0, fmt.Errorf("hook %s cannot legally provide required field %q", decl.Hook, f)
		}
		if hasManifestCap && !manifestMask.Has(f) {
			return 0, fmt.Errorf("hook %s required field %q is not approved in manifest allowed_fields", decl.Hook, f)
		}
		eff = eff.Set(f)
	}
	for _, f := range decl.OptionalFields {
		if !IsKnownField(f) {
			return 0, fmt.Errorf("hook %s declares unknown optional field %q", decl.Hook, f)
		}
		if !legal.Has(f) {
			return 0, fmt.Errorf("hook %s cannot legally provide optional field %q", decl.Hook, f)
		}
		if hasManifestCap && !manifestMask.Has(f) {
			continue
		}
		eff = eff.Set(f)
	}
	return eff, nil
}

func ParseFieldIDs(raw []string) ([]FieldID, error) {
	out := make([]FieldID, 0, len(raw))
	for _, s := range raw {
		f := FieldID(strings.TrimSpace(s))
		if !IsKnownField(f) {
			return nil, fmt.Errorf("unknown field %q", s)
		}
		out = append(out, f)
	}
	return out, nil
}
