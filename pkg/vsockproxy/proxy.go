// Package vsockproxy forwards connections from a listener to a dialled
// destination. A failed Accept or dial costs one connection, never the listener.
package vsockproxy

import (
	"context"
	"errors"
	"io"
	"net"
	"time"
)

const (
	dialTimeout = 10 * time.Second
	// acceptRetryDelay keeps a listener that fails permanently from spinning. It
	// is short because good connections may be queued behind a failed one.
	acceptRetryDelay = 5 * time.Millisecond
)

// DialFunc connects to the destination of one forwarded connection.
type DialFunc func(ctx context.Context) (net.Conn, error)

// LogFunc reports a per-connection error.
type LogFunc func(format string, args ...any)

// Serve accepts connections from ln and forwards each one to the connection
// returned by dial. It returns only once ln is closed. Closing ln does not end
// connections that are already forwarded.
func Serve(ln net.Listener, dial DialFunc, logf LogFunc) {
	for {
		conn, err := ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			logf("vsock proxy: accept on %v: %v", ln.Addr(), err)
			time.Sleep(acceptRetryDelay)
			continue
		}
		go forward(conn, dial, logf)
	}
}

func forward(src net.Conn, dial DialFunc, logf LogFunc) {
	defer src.Close()

	ctx, cancel := context.WithTimeout(context.Background(), dialTimeout)
	dst, err := dial(ctx)
	cancel()
	if err != nil {
		logf("vsock proxy: dial: %v", err)
		return
	}
	defer dst.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		copyHalf(dst, src)
	}()
	copyHalf(src, dst)
	<-done
}

// copyHalf copies one direction until EOF or an error, then passes the end of
// the stream on to dst while the other direction keeps running.
func copyHalf(dst, src net.Conn) {
	// An error ends this direction exactly as EOF does: the peer sees the close.
	_, _ = io.Copy(dst, src)
	if c, ok := dst.(interface{ CloseWrite() error }); ok {
		_ = c.CloseWrite()
	}
	if c, ok := src.(interface{ CloseRead() error }); ok {
		_ = c.CloseRead()
	}
}
