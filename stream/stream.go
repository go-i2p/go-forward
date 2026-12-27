package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-i2p/go-forward/config"
	"github.com/go-i2p/go-forward/metrics"
)

// Forward handles bidirectional forwarding between two stream connections. It
// ends if neither direction carries data for cfg.IdleTimeout. The caller closes
// the connections.
func Forward(ctx context.Context, conn1, conn2 net.Conn, cfg *config.ForwardConfig) error {
	var wg sync.WaitGroup
	var lastData atomic.Pointer[time.Time]
	now := time.Now()
	lastData.Store(&now)
	errc := make(chan error, 2)

	// Start bidirectional copy
	wg.Add(2)
	go func() {
		defer wg.Done()
		errc <- copyStream(ctx, conn1, conn2, cfg, "1->2", &lastData)
	}()

	go func() {
		defer wg.Done()
		errc <- copyStream(ctx, conn2, conn1, cfg, "2->1", &lastData)
	}()

	// Wait for both goroutines and collect errors
	go func() {
		wg.Wait()
		close(errc)
	}()

	// Return first non-nil error or nil if none
	for err := range errc {
		if err == errEnded {
			return nil
		}
		if err != nil && err != io.EOF {
			return err
		}
	}
	return nil
}

// errEnded means that src ended and that only closing dst can tell it.
var errEnded = errors.New("source ended")

// endStream tells dst that src ended. The other direction goes on if dst can
// close its write side alone.
func endStream(dst net.Conn) error {
	if c, ok := dst.(interface{ CloseWrite() error }); ok && c.CloseWrite() == nil {
		return io.EOF
	}
	return errEnded
}

func copyStream(ctx context.Context, dst, src net.Conn, cfg *config.ForwardConfig, label string, lastData *atomic.Pointer[time.Time]) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("stream forwarding panic: %v", r)
		}
	}()

	buffer := make([]byte, cfg.BufferSize)
	var m *metrics.StreamMetrics

	if cfg.EnableMetrics {
		m = metrics.NewStreamMetrics(label)
	}

	for {
		// Check context cancellation
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-cfg.ShutdownSignal:
			return nil
		default:
		}

		// Set read timeout
		if err := src.SetReadDeadline(lastData.Load().Add(cfg.IdleTimeout)); err != nil {
			return err
		}

		n, readErr := src.Read(buffer)
		if n < 0 || n > len(buffer) {
			return fmt.Errorf("invalid read count %d for buffer of length %d", n, len(buffer))
		}

		if n == 0 && readErr != nil {
			var timeout net.Error
			if errors.As(readErr, &timeout) && timeout.Timeout() && time.Since(*lastData.Load()) < cfg.IdleTimeout {
				continue // the other direction carried data
			}
			if readErr == io.EOF {
				return endStream(dst)
			}
			return readErr
		}
		now := time.Now()
		lastData.Store(&now)

		if cfg.EnableMetrics {
			m.AddBytesRead(int64(n))
		}

		// Set write timeout
		if err := dst.SetWriteDeadline(time.Now().Add(cfg.IdleTimeout)); err != nil {
			return err
		}

		_, err = dst.Write(buffer[:n])
		if err != nil {
			return err
		}

		if cfg.EnableMetrics {
			m.AddBytesWritten(int64(n))
		}
	}
}
