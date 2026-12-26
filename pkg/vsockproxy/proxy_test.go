package vsockproxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testTimeout = 5 * time.Second

// flakyListener fails the first `failures` Accept calls.
type flakyListener struct {
	net.Listener
	failures atomic.Int64
}

func (l *flakyListener) Accept() (net.Conn, error) {
	if l.failures.Add(-1) >= 0 {
		return nil, errors.New("socket connection has an invalid descriptor")
	}
	return l.Listener.Accept()
}

type logCounter struct{ accept, dial atomic.Int64 }

func (l *logCounter) logf(format string, _ ...any) {
	if strings.Contains(format, "accept") {
		l.accept.Add(1)
	} else {
		l.dial.Add(1)
	}
}

// listenUnix uses a short directory: macOS limits socket paths to 104 bytes.
func listenUnix(t *testing.T) (net.Listener, string) {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "vsp")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "s")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	return ln, path
}

func dialUnix(path string) DialFunc {
	return func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", path)
	}
}

func connect(t *testing.T, path string) *net.UnixConn {
	t.Helper()
	c, err := net.DialTimeout("unix", path, testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err := c.SetDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatal(err)
	}
	return c.(*net.UnixConn)
}

// handle runs fn on every connection the upstream accepts.
func handle(ln net.Listener, fn func(*net.UnixConn)) {
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				fn(c.(*net.UnixConn))
			}()
		}
	}()
}

func echo(c *net.UnixConn) { _, _ = io.Copy(c, c) }

func tryRoundTrip(path string) error {
	c, err := net.DialTimeout("unix", path, testTimeout)
	if err != nil {
		return err
	}
	defer c.Close()
	if err := c.SetDeadline(time.Now().Add(testTimeout)); err != nil {
		return err
	}
	if _, err := c.Write([]byte("ping")); err != nil {
		return err
	}
	if err := c.(*net.UnixConn).CloseWrite(); err != nil {
		return err
	}
	got, err := io.ReadAll(c)
	if err != nil {
		return err
	}
	if string(got) != "ping" {
		return fmt.Errorf("got %q, want ping", got)
	}
	return nil
}

func roundTrip(t *testing.T, path string) {
	t.Helper()
	if err := tryRoundTrip(path); err != nil {
		t.Fatal(err)
	}
}

func TestServeSurvivesAcceptErrors(t *testing.T) {
	up, upPath := listenUnix(t)
	handle(up, echo)
	ln, path := listenUnix(t)
	flaky := &flakyListener{Listener: ln}
	flaky.failures.Store(20)
	var logs logCounter
	go Serve(flaky, dialUnix(upPath), logs.logf)

	roundTrip(t, path)
	if n := logs.accept.Load(); n != 20 {
		t.Fatalf("logged %d accept errors, want 20", n)
	}
}

func TestServeSurvivesDialErrors(t *testing.T) {
	up, upPath := listenUnix(t)
	handle(up, echo)
	ln, path := listenUnix(t)
	var calls atomic.Int64
	var logs logCounter
	go Serve(ln, func(ctx context.Context) (net.Conn, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("refused")
		}
		return dialUnix(upPath)(ctx)
	}, logs.logf)

	if got, err := io.ReadAll(connect(t, path)); err != nil || len(got) != 0 {
		t.Fatalf("first connection: got %q, %v; want a plain close", got, err)
	}
	roundTrip(t, path)
	if n := logs.dial.Load(); n != 1 {
		t.Fatalf("logged %d dial errors, want 1", n)
	}
}

func TestServeReturnsWhenListenerCloses(t *testing.T) {
	ln, _ := listenUnix(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		Serve(ln, nil, t.Logf)
	}()
	ln.Close()
	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatal("Serve did not return after Close")
	}
}

// The upstream sends some bytes and closes its writing side. The client must see
// EOF at once although it keeps its own side open (macos-ci#62).
func TestUpstreamHalfCloseReachesClient(t *testing.T) {
	up, upPath := listenUnix(t)
	fromClient := make(chan string, 1)
	handle(up, func(c *net.UnixConn) {
		_, _ = c.Write([]byte("partial"))
		_ = c.CloseWrite()
		b, _ := io.ReadAll(c)
		fromClient <- string(b)
	})
	ln, path := listenUnix(t)
	go Serve(ln, dialUnix(upPath), t.Logf)

	c := connect(t, path)
	got, err := io.ReadAll(c)
	if err != nil || string(got) != "partial" {
		t.Fatalf("got %q, %v", got, err)
	}
	// The other direction still works after the half-close.
	if _, err := c.Write([]byte("late")); err != nil {
		t.Fatal(err)
	}
	if err := c.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	select {
	case s := <-fromClient:
		if s != "late" {
			t.Fatalf("upstream got %q", s)
		}
	case <-time.After(testTimeout):
		t.Fatal("upstream did not see the client's half-close")
	}
}

func TestServeSurvivesConnectionsClosedAtOnce(t *testing.T) {
	up, upPath := listenUnix(t)
	handle(up, echo)
	ln, path := listenUnix(t)
	go Serve(ln, dialUnix(upPath), func(string, ...any) {})

	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			for range 100 {
				if c, err := net.DialTimeout("unix", path, testTimeout); err == nil {
					c.Close()
				}
			}
		})
	}
	wg.Wait()

	// The burst overflows the kernel's listen backlog (128), which refuses single
	// connections until it drains. After that every connection must work.
	deadline := time.Now().Add(testTimeout)
	for err := tryRoundTrip(path); err != nil; err = tryRoundTrip(path) {
		if time.Now().After(deadline) {
			t.Fatalf("no forwarding after the burst: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	for range 50 {
		roundTrip(t, path)
	}
}

// countedConn counts the first Close of a connection. It embeds *net.UnixConn, so
// the half-close methods stay visible to copyHalf.
type countedConn struct {
	*net.UnixConn
	once   sync.Once
	closed *atomic.Int64
}

func (c *countedConn) Close() error {
	c.once.Do(func() { c.closed.Add(1) })
	return c.UnixConn.Close()
}

type countingListener struct {
	net.Listener
	accepted, closed atomic.Int64
}

func (l *countingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.accepted.Add(1)
	return &countedConn{UnixConn: c.(*net.UnixConn), closed: &l.closed}, nil
}

// Every accepted and every dialled connection must be closed, also when the
// client goes away without a clean end.
func TestServeClosesBothConnections(t *testing.T) {
	up, upPath := listenUnix(t)
	handle(up, echo)
	inner, path := listenUnix(t)
	ln := &countingListener{Listener: inner}
	var dialled, dialledClosed atomic.Int64
	go Serve(ln, func(ctx context.Context) (net.Conn, error) {
		c, err := dialUnix(upPath)(ctx)
		if err != nil {
			return nil, err
		}
		dialled.Add(1)
		return &countedConn{UnixConn: c.(*net.UnixConn), closed: &dialledClosed}, nil
	}, t.Logf)

	const rounds = 150
	for range rounds {
		roundTrip(t, path)
		c := connect(t, path)
		if _, err := c.Write([]byte("abrupt")); err != nil {
			t.Fatal(err)
		}
		c.Close()
	}

	deadline := time.Now().Add(testTimeout)
	for {
		a, ac, d, dc := ln.accepted.Load(), ln.closed.Load(), dialled.Load(), dialledClosed.Load()
		if a == 2*rounds && ac == a && d == a && dc == d {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("accepted %d, closed %d; dialled %d, closed %d; want %d each", a, ac, d, dc, 2*rounds)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// brokenListener fails every Accept until it is closed.
type brokenListener struct {
	net.Listener
	calls  atomic.Int64
	closed atomic.Bool
}

func (l *brokenListener) Accept() (net.Conn, error) {
	if l.closed.Load() {
		return nil, net.ErrClosed
	}
	l.calls.Add(1)
	return nil, errors.New("broken")
}

func TestServeDoesNotSpinOnAcceptErrors(t *testing.T) {
	inner, _ := listenUnix(t)
	ln := &brokenListener{Listener: inner}
	done := make(chan struct{})
	start := time.Now()
	go func() {
		defer close(done)
		Serve(ln, nil, func(string, ...any) {})
	}()
	time.Sleep(200 * time.Millisecond)
	ln.closed.Store(true)
	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatal("Serve did not return after Close")
	}
	// Sleep never returns early, so the elapsed time bounds the calls on any host.
	limit := int64(time.Since(start)/acceptRetryDelay) + 1
	if n := ln.calls.Load(); n < 2 || n > limit {
		t.Fatalf("%d Accept calls, want 2 to %d", n, limit)
	}
}

// halfConn is a connection at EOF that records which halves were closed.
type halfConn struct {
	net.Conn
	readClosed, writeClosed int
}

func (c *halfConn) Read([]byte) (int, error) { return 0, io.EOF }
func (c *halfConn) CloseRead() error         { c.readClosed++; return nil }
func (c *halfConn) CloseWrite() error        { c.writeClosed++; return nil }

func TestCopyHalfClosesOnlyItsDirection(t *testing.T) {
	dst, src := &halfConn{}, &halfConn{}
	copyHalf(dst, src)
	if dst.writeClosed != 1 || dst.readClosed != 0 || src.readClosed != 1 || src.writeClosed != 0 {
		t.Fatalf("dst %+v, src %+v; want one CloseWrite on dst and one CloseRead on src", *dst, *src)
	}
}
