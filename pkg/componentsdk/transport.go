package componentsdk

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
)

// RequestHandler handles incoming request frames (requiring a correlated response frame) or one-way notices.
type RequestHandler func(ctx context.Context, frame Frame) (Frame, bool, error)

// MuxConn runs full-duplex multiplexed RPC over a single persistent stream connection (UDS).
// Both sides may initiate correlated RPCs concurrently; a dedicated single writer enforces strict
// priority so Control / Hook / State RPCs always take precedence over background Telemetry batches.
type writeReq struct {
	frame Frame
	errCh chan error
}

type MuxConn struct {
	conn        net.Conn
	handler     RequestHandler
	highWriteCh chan writeReq
	lowWriteCh  chan Frame
	pendMu      sync.Mutex
	pending     map[uint64]chan Frame
	nextID      atomic.Uint64
	closeCh     chan struct{}
	closeErr    atomic.Value
	once        sync.Once
}

func NewMuxConn(conn net.Conn, handler RequestHandler) *MuxConn {
	m := &MuxConn{
		conn:        conn,
		handler:     handler,
		highWriteCh: make(chan writeReq, 256),
		lowWriteCh:  make(chan Frame, 64),
		pending:     make(map[uint64]chan Frame),
		closeCh:     make(chan struct{}),
	}
	go m.writeLoop()
	go m.readLoop()
	return m
}

func (m *MuxConn) Close() error {
	m.closeWithErr(errors.New("ipc connection closed"))
	return m.conn.Close()
}

func (m *MuxConn) Done() <-chan struct{} {
	return m.closeCh
}

func (m *MuxConn) closeWithErr(err error) {
	m.once.Do(func() {
		if err != nil {
			m.closeErr.Store(err)
		}
		m.pendMu.Lock()
		for id, ch := range m.pending {
			close(ch)
			delete(m.pending, id)
		}
		m.pendMu.Unlock()
		close(m.closeCh)
	})
}

func (m *MuxConn) writeLoop() {
	for {
		// Always drain high-priority Control / Hook / State frames first.
		select {
		case <-m.closeCh:
			return
		case req := <-m.highWriteCh:
			err := WriteFrame(m.conn, req.frame)
			req.errCh <- err
			if err != nil {
				m.closeWithErr(err)
				return
			}
		default:
			select {
			case <-m.closeCh:
				return
			case req := <-m.highWriteCh:
				err := WriteFrame(m.conn, req.frame)
				req.errCh <- err
				if err != nil {
					m.closeWithErr(err)
					return
				}
			case lf := <-m.lowWriteCh:
				if err := WriteFrame(m.conn, lf); err != nil {
					m.closeWithErr(err)
					return
				}
			}
		}
	}
}

func (m *MuxConn) writeFrame(f Frame) error {
	req := writeReq{frame: f, errCh: make(chan error, 1)}
	select {
	case <-m.closeCh:
		return errors.New("ipc connection closed")
	case m.highWriteCh <- req:
	}
	select {
	case err := <-req.errCh:
		return err
	case <-m.closeCh:
		return errors.New("ipc connection closed")
	}
}

// NotifyLowPriority queues a background telemetry frame without blocking callers or starving business RPCs.
// Returns false immediately when the low-priority channel is saturated or connection is closed.
func (m *MuxConn) NotifyLowPriority(ftype FrameType, ver uint8, payload []byte) bool {
	if m == nil || len(payload) > MaxTelemetryFrameBytes {
		return false
	}
	select {
	case <-m.closeCh:
		return false
	default:
	}
	select {
	case m.lowWriteCh <- Frame{Type: ftype, Version: ver, CallID: 0, Payload: payload}:
		return true
	default:
		return false
	}
}

// Call sends reqType with reqPayload and blocks until correlated response or ctx cancellation.
func (m *MuxConn) Call(ctx context.Context, reqType FrameType, reqPayload any) (Frame, error) {
	select {
	case <-m.closeCh:
		return Frame{}, errors.New("ipc connection closed")
	default:
	}

	raw, err := MarshalPayload(reqPayload)
	if err != nil {
		return Frame{}, err
	}
	id := m.nextID.Add(1)
	ch := make(chan Frame, 1)

	m.pendMu.Lock()
	select {
	case <-m.closeCh:
		m.pendMu.Unlock()
		return Frame{}, errors.New("ipc connection closed")
	default:
	}
	m.pending[id] = ch
	m.pendMu.Unlock()

	if err := m.writeFrame(Frame{Type: reqType, CallID: id, Payload: raw}); err != nil {
		m.pendMu.Lock()
		delete(m.pending, id)
		m.pendMu.Unlock()
		return Frame{}, err
	}

	select {
	case resp, ok := <-ch:
		if !ok {
			if v := m.closeErr.Load(); v != nil {
				return Frame{}, fmt.Errorf("ipc closed during call: %v", v)
			}
			return Frame{}, errors.New("ipc connection closed during call")
		}
		return resp, nil
	case <-ctx.Done():
		m.pendMu.Lock()
		delete(m.pending, id)
		m.pendMu.Unlock()
		return Frame{}, ctx.Err()
	}
}

// CallWithID behaves like Call and also notifies onAssignedID(id) right before dispatching so callers can send CancelCallMsg.
func (m *MuxConn) CallWithID(ctx context.Context, reqType FrameType, buildPayload func(callID uint64) ([]byte, error), onAssignedID func(callID uint64)) (Frame, uint64, error) {
	return m.CallWithIDVersion(ctx, reqType, WireVersion1, buildPayload, onAssignedID)
}

// CallRaw sends raw pre-encoded payload under an explicit wire version (WireVersion1 or WireVersion2).
func (m *MuxConn) CallRaw(ctx context.Context, reqType FrameType, ver uint8, payload []byte) (Frame, error) {
	f, _, err := m.CallWithIDVersion(ctx, reqType, ver, func(uint64) ([]byte, error) {
		return payload, nil
	}, nil)
	return f, err
}

// CallWithIDVersion behaves like CallWithID with an explicit wire version byte in the frame header.
func (m *MuxConn) CallWithIDVersion(ctx context.Context, reqType FrameType, ver uint8, buildPayload func(callID uint64) ([]byte, error), onAssignedID func(callID uint64)) (Frame, uint64, error) {
	select {
	case <-m.closeCh:
		return Frame{}, 0, errors.New("ipc connection closed")
	default:
	}
	id := m.nextID.Add(1)
	raw, err := buildPayload(id)
	if err != nil {
		return Frame{}, id, err
	}
	ch := make(chan Frame, 1)

	m.pendMu.Lock()
	select {
	case <-m.closeCh:
		m.pendMu.Unlock()
		return Frame{}, id, errors.New("ipc connection closed")
	default:
	}
	m.pending[id] = ch
	m.pendMu.Unlock()

	if onAssignedID != nil {
		onAssignedID(id)
	}

	if err := m.writeFrame(Frame{Type: reqType, Version: ver, CallID: id, Payload: raw}); err != nil {
		m.pendMu.Lock()
		delete(m.pending, id)
		m.pendMu.Unlock()
		return Frame{}, id, err
	}

	select {
	case resp, ok := <-ch:
		if !ok {
			if v := m.closeErr.Load(); v != nil {
				return Frame{}, id, fmt.Errorf("ipc closed during call: %v", v)
			}
			return Frame{}, id, errors.New("ipc connection closed during call")
		}
		return resp, id, nil
	case <-ctx.Done():
		m.pendMu.Lock()
		delete(m.pending, id)
		m.pendMu.Unlock()
		return Frame{}, id, ctx.Err()
	}
}

// Notify sends a fire-and-forget frame (e.g. CancelCall).
func (m *MuxConn) Notify(ftype FrameType, payload any) error {
	raw, err := MarshalPayload(payload)
	if err != nil {
		return err
	}
	return m.writeFrame(Frame{Type: ftype, CallID: 0, Payload: raw})
}

func (m *MuxConn) readLoop() {
	for {
		f, err := ReadFrame(m.conn)
		if err != nil {
			m.closeWithErr(err)
			return
		}
		if isResponseFrame(f.Type) {
			m.pendMu.Lock()
			ch, ok := m.pending[f.CallID]
			if ok {
				delete(m.pending, f.CallID)
			}
			m.pendMu.Unlock()
			if ok {
				ch <- f
			}
			continue
		}
		if m.handler != nil {
			go func(req Frame) {
				resp, sendResp, herr := m.handler(context.Background(), req)
				if herr != nil || !sendResp {
					return
				}
				resp.CallID = req.CallID
				_ = m.writeFrame(resp)
			}(f)
		}
	}
}

func isResponseFrame(t FrameType) bool {
	switch t {
	case FrameHandshakeResp, FrameHealthResp, FrameConfigureResp, FrameReleaseResp, FrameHookResp, FrameServiceResp, FrameShutdownResp, FrameStateResp:
		return true
	default:
		return false
	}
}
