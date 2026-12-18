package transport

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
)

type ctxKey string

const (
	allowPrivateCtxKey ctxKey = "allow_private_authorized"
	tenantCtxKey       ctxKey = "credential_tenant_id"
	authHeaderCtxKey   ctxKey = "target_auth_header"
)

// ContextWithAllowPrivate marks whether the Kernel explicitly authorized a private endpoint for this target.
func ContextWithAllowPrivate(ctx context.Context, allow bool) context.Context {
	return context.WithValue(ctx, allowPrivateCtxKey, allow)
}

func isPrivateAllowed(ctx context.Context) bool {
	v, _ := ctx.Value(allowPrivateCtxKey).(bool)
	return v
}

// ContextWithTenant binds the caller's tenant ID to the outbound transport context for credential isolation.
func ContextWithTenant(ctx context.Context, tenantID string) context.Context {
	return context.WithValue(ctx, tenantCtxKey, tenantID)
}

func tenantFromContext(ctx context.Context) string {
	v, _ := ctx.Value(tenantCtxKey).(string)
	return v
}

func contextWithAuthHeader(ctx context.Context, hdr string) context.Context {
	return context.WithValue(ctx, authHeaderCtxKey, hdr)
}

func authHeaderFromContext(ctx context.Context) string {
	v, _ := ctx.Value(authHeaderCtxKey).(string)
	return v
}

// Config configures SafeTransport timeouts and limits.
type Config struct {
	ConnectTimeout          time.Duration
	TTFBTimeout             time.Duration
	IdleTimeout             time.Duration
	MaxResponseBytes        int64
	AllowInsecurePublicHTTP bool
	AllowedPrivateCIDRs     []netip.Prefix
}

// SealedRequest is an immutable snapshot of an UpstreamRequest approved after H11 & PreDispatch checks.
type SealedRequest struct {
	snapshot       *core.UpstreamRequest
	approvedDigest string
}

// ApprovedDigest returns the cryptographic digest computed at Seal time.
func (s *SealedRequest) ApprovedDigest() string {
	if s == nil {
		return ""
	}
	return s.approvedDigest
}

// SafeTransport enforces SSRF protection, redirect validation, post-H11 tamper detection, and credential injection.
type SafeTransport struct {
	client *http.Client
	creds  core.CredentialStore
	cfg    Config
}

// NewSafeTransport creates a controlled outbound HTTP transport.
func NewSafeTransport(creds core.CredentialStore, cfg Config) *SafeTransport {
	if cfg.ConnectTimeout <= 0 {
		cfg.ConnectTimeout = 5 * time.Second
	}
	if cfg.TTFBTimeout <= 0 {
		cfg.TTFBTimeout = 30 * time.Second
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = 60 * time.Second
	}
	if cfg.MaxResponseBytes <= 0 {
		cfg.MaxResponseBytes = 16 << 20
	}

	dialer := &net.Dialer{
		Timeout:   cfg.ConnectTimeout,
		KeepAlive: 30 * time.Second,
	}

	allowedCIDRs := append([]netip.Prefix(nil), cfg.AllowedPrivateCIDRs...)
	rt := &http.Transport{
		Proxy:                 nil, // Never silently bypass SSRF policy via ambient proxy env vars.
		MaxIdleConns:          128,
		IdleConnTimeout:       cfg.IdleTimeout,
		ResponseHeaderTimeout: cfg.TTFBTimeout,
		TLSHandshakeTimeout:   cfg.ConnectTimeout,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
		},
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return ssrfSafeDialContext(ctx, dialer, network, addr, allowedCIDRs)
		},
	}

	st := &SafeTransport{
		creds: creds,
		cfg:   cfg,
	}
	st.cfg.AllowedPrivateCIDRs = allowedCIDRs
	st.client = &http.Client{
		Transport: rt,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return st.checkRedirect(req, via)
		},
	}
	return st
}

// CloseIdleConnections closes any idle keep-alive connections held by the underlying http.Transport.
func (t *SafeTransport) CloseIdleConnections() {
	if t != nil && t.client != nil {
		t.client.CloseIdleConnections()
	}
}

// Do implements core.AuxiliaryClient for bounded, SSRF-safe auxiliary calls (e.g. SecretGuard).
func (t *SafeTransport) Do(ctx context.Context, req core.AuxiliaryHTTPRequest) (int, []byte, error) {
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	actx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if strings.TrimSpace(req.TenantID) != "" {
		actx = ContextWithTenant(actx, strings.TrimSpace(req.TenantID))
	}

	method := req.Method
	if method == "" {
		method = http.MethodPost
	}
	upReq := &core.UpstreamRequest{
		Method:  method,
		URL:     req.URL,
		Headers: req.Headers.Clone(),
		Body:    append([]byte(nil), req.Body...),
		Target: core.Target{
			EndpointURL:            req.URL,
			AllowPrivateAuthorized: req.AllowPrivateAuthorized,
			CredentialRef:          req.CredentialRef,
		},
	}
	sealed, err := t.Seal(upReq)
	if err != nil {
		return 0, nil, err
	}
	resp, err := t.Dispatch(actx, sealed, upReq)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, rerr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if rerr != nil {
		return resp.StatusCode, nil, rerr
	}
	return resp.StatusCode, body, nil
}

// Seal freezes an approved UpstreamRequest immediately before Dispatch.
func (t *SafeTransport) Seal(req *core.UpstreamRequest) (*SealedRequest, error) {
	if req == nil {
		return nil, core.NewError(core.CodeInvalidRequest, core.SourceKernel, "cannot seal nil upstream request", false)
	}
	parsed, err := url.Parse(req.URL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, core.NewError(core.CodeInvalidRequest, core.SourceKernel, "invalid upstream URL scheme or host", false)
	}
	cp := req.Clone()
	return &SealedRequest{
		snapshot:       cp,
		approvedDigest: cp.Digest(),
	}, nil
}

// Dispatch verifies zero tampering since Seal, injects the trusted credential, and sends the request.
func (t *SafeTransport) Dispatch(ctx context.Context, sealed *SealedRequest, originalRef *core.UpstreamRequest) (*http.Response, error) {
	if sealed == nil || sealed.snapshot == nil {
		return nil, core.NewError(core.CodeInvalidRequest, core.SourceKernel, "missing sealed request", false)
	}
	if sealed.snapshot.Digest() != sealed.approvedDigest {
		return nil, core.NewError(core.CodeTamperDetected, core.SourceKernel, "sealed upstream request integrity mismatch", false)
	}
	if originalRef != nil && originalRef.Digest() != sealed.approvedDigest {
		return nil, core.NewError(core.CodeTamperDetected, core.SourceKernel, "upstream request modified after H11/seal", false)
	}

	// Pre-validate URL host/IP before opening TCP socket for crisp SSRF error classification.
	allowPrivate := sealed.snapshot.Target.AllowPrivateAuthorized
	parsed, err := url.Parse(sealed.snapshot.URL)
	if err != nil {
		return nil, core.NewError(core.CodeInvalidRequest, core.SourceKernel, "invalid sealed URL", false)
	}
	if err := validateTargetHost(ctx, parsed.Hostname(), allowPrivate, t.cfg.AllowedPrivateCIDRs); err != nil {
		return nil, err
	}
	if parsed.Scheme == "http" && !allowPrivate && !t.cfg.AllowInsecurePublicHTTP {
		return nil, core.NewError(core.CodeSSRFBlocked, core.SourceKernel, "plaintext HTTP to public upstream is forbidden; use HTTPS", false)
	}

	reqCtx := ContextWithAllowPrivate(ctx, allowPrivate)
	if hdr := strings.TrimSpace(sealed.snapshot.Target.AuthHeader); hdr != "" {
		reqCtx = contextWithAuthHeader(reqCtx, hdr)
	}
	httpReq, err := http.NewRequestWithContext(reqCtx, sealed.snapshot.Method, sealed.snapshot.URL, bytes.NewReader(sealed.snapshot.Body))
	if err != nil {
		return nil, core.NewError(core.CodeInvalidRequest, core.SourceKernel, "failed to construct outbound request", false).WithCause(err)
	}
	httpReq.Header = sealed.snapshot.Headers.Clone()

	// Trusted credential injection happens strictly here, never into originalRef or Component state.
	if ref := sealed.snapshot.Target.CredentialRef; ref != "" {
		if t.creds == nil {
			return nil, core.NewError(core.CodeAuthFailed, core.SourceKernel, "credential store unavailable", false)
		}
		var secret string
		var cerr error
		if tenantID := tenantFromContext(ctx); tenantID != "" {
			if tcs, ok := t.creds.(core.TenantCredentialStore); ok {
				secret, cerr = tcs.ResolveForTenant(tenantID, ref)
			} else {
				secret, cerr = t.creds.Resolve(ref)
			}
		} else {
			secret, cerr = t.creds.Resolve(ref)
		}
		if cerr != nil {
			var gwErr *core.GatewayError
			if errors.As(cerr, &gwErr) && gwErr.Code == core.CodePolicyViolation {
				return nil, gwErr
			}
			return nil, core.NewError(core.CodeAuthFailed, core.SourceKernel, "failed to resolve upstream credential", false).WithCause(cerr)
		}
		hdr := sealed.snapshot.Target.AuthHeader
		if hdr == "" {
			httpReq.Header.Set("Authorization", "Bearer "+secret)
		} else {
			httpReq.Header.Set(hdr, sealed.snapshot.Target.AuthPrefix+secret)
		}
	}

	resp, err := t.client.Do(httpReq)
	if err != nil {
		var gwErr *core.GatewayError
		if errors.As(err, &gwErr) {
			return nil, gwErr
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			return nil, core.NewError(core.CodeRequestCanceled, core.SourceClient, "request canceled during upstream dispatch", false).WithCause(err)
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) || isTimeoutErr(err) {
			return nil, core.NewError(core.CodeUpstreamTimeout, core.SourceUpstream, "upstream request timed out", true).WithCause(err)
		}
		return nil, core.NewError(core.CodeUpstreamError, core.SourceUpstream, "upstream transport failure", true).WithCause(err)
	}

	// Bound response body size via LimitedReader wrapper when non-streaming or safety cap.
	resp.Body = &limitedReadCloser{
		rc:    resp.Body,
		limit: t.cfg.MaxResponseBytes,
	}
	return resp, nil
}

func (t *SafeTransport) checkRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 3 {
		return core.NewError(core.CodeSSRFBlocked, core.SourceKernel, "too many upstream redirects", false)
	}
	if req.URL.Scheme != "http" && req.URL.Scheme != "https" {
		return core.NewError(core.CodeSSRFBlocked, core.SourceKernel, "redirect to disallowed scheme blocked", false)
	}
	if len(via) > 0 && via[0].URL.Scheme == "https" && req.URL.Scheme == "http" {
		return core.NewError(core.CodeSSRFBlocked, core.SourceKernel, "redirect downgrade from https to http blocked", false)
	}
	ctx := req.Context()
	allowPrivate := isPrivateAllowed(ctx)
	if err := validateTargetHost(ctx, req.URL.Hostname(), allowPrivate, t.cfg.AllowedPrivateCIDRs); err != nil {
		return err
	}
	if req.URL.Scheme == "http" && !allowPrivate && !t.cfg.AllowInsecurePublicHTTP {
		return core.NewError(core.CodeSSRFBlocked, core.SourceKernel, "redirect to plaintext public HTTP blocked", false)
	}
	// Never forward Authorization, cookies, or API-key credentials to a redirected host.
	if len(via) > 0 && req.URL.Host != via[0].URL.Host {
		req.Header.Del("Authorization")
		req.Header.Del("x-api-key")
		req.Header.Del("Proxy-Authorization")
		req.Header.Del("Cookie")
		if customHdr := authHeaderFromContext(ctx); customHdr != "" {
			req.Header.Del(customHdr)
		}
	}
	return nil
}

func ssrfSafeDialContext(ctx context.Context, dialer *net.Dialer, network, addr string, allowedPrivateCIDRs []netip.Prefix) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, core.NewError(core.CodeSSRFBlocked, core.SourceKernel, "invalid upstream host:port", false).WithCause(err)
	}
	allowPrivate := isPrivateAllowed(ctx)
	ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, core.NewError(core.CodeUpstreamError, core.SourceUpstream, fmt.Sprintf("DNS lookup failed for %q", host), true).WithCause(err)
	}
	if len(ips) == 0 {
		return nil, core.NewError(core.CodeUpstreamError, core.SourceUpstream, "DNS resolved zero addresses", true)
	}
	var allowedIPs []net.IPAddr
	for _, ipAddr := range ips {
		ip, ok := netip.AddrFromSlice(ipAddr.IP)
		if !ok {
			continue
		}
		ip = ip.Unmap()
		if isBlockedIP(ip, allowPrivate, allowedPrivateCIDRs) {
			return nil, core.NewError(core.CodeSSRFBlocked, core.SourceKernel, fmt.Sprintf("SSRF blocked target IP %s", ip.String()), false)
		}
		allowedIPs = append(allowedIPs, ipAddr)
	}
	if len(allowedIPs) == 0 {
		return nil, core.NewError(core.CodeSSRFBlocked, core.SourceKernel, "no permitted IP addresses for target", false)
	}
	// Dial validated literal IPs directly to prevent DNS rebinding TOCTOU while allowing multi-IP fallback.
	var lastErr error
	for _, ipAddr := range allowedIPs {
		dialAddr := net.JoinHostPort(ipAddr.IP.String(), port)
		conn, derr := dialer.DialContext(ctx, network, dialAddr)
		if derr == nil {
			return conn, nil
		}
		lastErr = derr
	}
	return nil, lastErr
}

func validateTargetHost(ctx context.Context, hostname string, allowPrivate bool, allowedPrivateCIDRs []netip.Prefix) error {
	if hostname == "" {
		return core.NewError(core.CodeSSRFBlocked, core.SourceKernel, "empty target hostname", false)
	}
	if ip, err := netip.ParseAddr(hostname); err == nil {
		if isBlockedIP(ip.Unmap(), allowPrivate, allowedPrivateCIDRs) {
			return core.NewError(core.CodeSSRFBlocked, core.SourceKernel, fmt.Sprintf("SSRF blocked target IP %s", ip.String()), false)
		}
		return nil
	}
	ips, err := net.DefaultResolver.LookupIPAddr(ctx, hostname)
	if err != nil {
		return core.NewError(core.CodeUpstreamError, core.SourceUpstream, fmt.Sprintf("DNS resolution failed for %q", hostname), true).WithCause(err)
	}
	for _, ipAddr := range ips {
		ip, ok := netip.AddrFromSlice(ipAddr.IP)
		if !ok {
			continue
		}
		if isBlockedIP(ip.Unmap(), allowPrivate, allowedPrivateCIDRs) {
			return core.NewError(core.CodeSSRFBlocked, core.SourceKernel, fmt.Sprintf("SSRF blocked resolved IP %s", ip.String()), false)
		}
	}
	return nil
}

func isBlockedIP(ip netip.Addr, allowPrivate bool, allowedPrivateCIDRs []netip.Prefix) bool {
	if !ip.IsValid() || ip.IsUnspecified() || ip.IsMulticast() || ip.IsLinkLocalMulticast() || ip.IsLinkLocalUnicast() {
		return true
	}
	cgnat := netip.MustParsePrefix("100.64.0.0/10")
	if ip.IsLoopback() || ip.IsPrivate() || cgnat.Contains(ip) {
		if !allowPrivate {
			return true
		}
		if len(allowedPrivateCIDRs) > 0 {
			for _, prefix := range allowedPrivateCIDRs {
				if prefix.Contains(ip) {
					return false
				}
			}
			return true
		}
		return false
	}
	return false
}

func isTimeoutErr(err error) bool {
	type netTimeout interface {
		Timeout() bool
	}
	var nt netTimeout
	return errors.As(err, &nt) && nt.Timeout()
}

type limitedReadCloser struct {
	rc    io.ReadCloser
	limit int64
	read  int64
}

func (l *limitedReadCloser) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if l.read >= l.limit {
		var extra [1]byte
		en, err := l.rc.Read(extra[:])
		if en > 0 {
			return 0, core.NewError(core.CodeBodyTooLarge, core.SourceUpstream, "upstream response exceeded max limit", false)
		}
		if err != nil {
			return 0, err
		}
		return 0, io.EOF
	}
	maxRead := int64(len(p))
	if l.read+maxRead > l.limit {
		maxRead = l.limit - l.read
	}
	n, err := l.rc.Read(p[:maxRead])
	l.read += int64(n)
	return n, err
}

func (l *limitedReadCloser) Close() error {
	return l.rc.Close()
}

// ReadBoundedBody reads an HTTP body up to maxBytes, returning CodeBodyTooLarge if exceeded.
func ReadBoundedBody(r io.Reader, maxBytes int64) ([]byte, error) {
	if r == nil {
		return nil, nil
	}
	lr := io.LimitReader(r, maxBytes+1)
	b, err := io.ReadAll(lr)
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > maxBytes {
		return nil, core.NewError(core.CodeBodyTooLarge, core.SourceClient, "request body exceeds maximum allowed size", false)
	}
	if strings.Contains(string(b), "\x00") {
		return nil, core.NewError(core.CodeInvalidRequest, core.SourceClient, "request body contains null bytes", false)
	}
	return b, nil
}
