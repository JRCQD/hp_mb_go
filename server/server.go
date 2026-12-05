package bus

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"hp_go/broker"
)

// Server accepts TCP connections and runs one Session for each connection.
type Server struct {
	broker  *broker.Broker
	metrics *Metrics
}

func NewServer(b *broker.Broker) *Server {
	return &Server{broker: b, metrics: newMetrics()}
}

func (s *Server) Metrics() MetricsSnapshot {
	return s.metrics.Snapshot()
}

// ListenAndServe listens on addr and serves connections until ctx is canceled.
func (s *Server) ListenAndServe(ctx context.Context, addr string) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	return s.Serve(ctx, listener)
}

// Serve accepts connections from listener until ctx is canceled or the
// listener fails. Active sessions are stopped before Serve returns.
func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	if listener == nil {
		return errors.New("nil listener")
	}

	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	stopListener := context.AfterFunc(serveCtx, func() {
		_ = listener.Close()
	})
	defer stopListener()

	var sessions sync.WaitGroup
	var acceptErr error

	for {
		conn, err := listener.Accept()
		if err != nil {
			if serveCtx.Err() != nil {
				break
			}

			if netErr, ok := err.(net.Error); ok && netErr.Temporary() {
				timer := time.NewTimer(5 * time.Millisecond)
				select {
				case <-serveCtx.Done():
					if !timer.Stop() {
						<-timer.C
					}
				case <-timer.C:
				}
				if serveCtx.Err() != nil {
					break
				}
				continue
			}

			acceptErr = err
			break
		}

		sessions.Add(1)
		go func(conn net.Conn) {
			defer sessions.Done()
			s.metrics.recordAccepted()
			defer s.metrics.recordClosed()
			_ = newSession(conn, s.broker, s.metrics).Run(serveCtx)
		}(conn)
	}

	cancel()
	_ = listener.Close()
	sessions.Wait()

	if ctx.Err() != nil {
		return nil
	}
	return acceptErr
}
