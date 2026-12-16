package components

import "llm-gateway/internal/kernel"

// RegisterAll registers all built-in M0 governance components into the given Registry.
func RegisterAll(reg *kernel.Registry) error {
	if err := reg.Register(MandatoryGuardType, NewMandatoryGuard, MandatoryGuardDescriptor()); err != nil {
		return err
	}
	if err := reg.Register(RouterBasicType, NewRouterBasic, RouterBasicDescriptor()); err != nil {
		return err
	}
	if err := reg.Register(RouterCatalogType, NewRouterCatalog, RouterCatalogDescriptor()); err != nil {
		return err
	}
	if err := reg.Register(ModelRateLimitType, NewModelRateLimit, ModelRateLimitDescriptor()); err != nil {
		return err
	}
	if err := reg.Register(QuotaGuardType, NewQuotaGuard, QuotaGuardDescriptor()); err != nil {
		return err
	}
	if err := reg.Register(CacheMockType, NewCacheMock, CacheMockDescriptor()); err != nil {
		return err
	}
	if err := reg.Register(SSEBufferFilterType, NewSSEBufferFilter, SSEBufferFilterDescriptor()); err != nil {
		return err
	}
	if err := reg.Register(TelemetryAuditType, NewTelemetryAudit, TelemetryAuditDescriptor()); err != nil {
		return err
	}
	if err := reg.Register(RequestCostPredictorType, NewRequestCostPredictor, RequestCostPredictorDescriptor()); err != nil {
		return err
	}
	return nil
}
