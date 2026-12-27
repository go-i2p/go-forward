package stream

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/go-i2p/go-forward/config"
)

// tcpPair returns both ends of a TCP connection.
func tcpPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	a, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	b, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close(); b.Close() })
	return a, b
}

// startForward forwards between two connections, and closes them at the end as
// callers do. It returns the outer ends.
func startForward(t *testing.T, idle time.Duration, wrap func(net.Conn) net.Conn) (client, server net.Conn) {
	t.Helper()
	client, inner1 := tcpPair(t)
	inner2, server := tcpPair(t)
	cfg := config.DefaultConfig()
	cfg.IdleTimeout = idle
	go func() {
		Forward(context.Background(), wrap(inner1), wrap(inner2), cfg)
		inner1.Close()
		inner2.Close()
	}()
	deadline := time.Now().Add(5 * time.Second)
	client.SetDeadline(deadline)
	server.SetDeadline(deadline)
	return client, server
}

func same(c net.Conn) net.Conn { return c }

// onlyConn hides the CloseWrite method.
func onlyConn(c net.Conn) net.Conn { return struct{ net.Conn }{c} }

// TestForwardLongDownload verifies that a transfer in one direction isn't cut
// because the other one is quiet.
func TestForwardLongDownload(t *testing.T) {
	const idle = 200 * time.Millisecond
	client, server := startForward(t, idle, same)
	go func() {
		for range 10 {
			server.Write([]byte("x"))
			time.Sleep(idle / 4)
		}
		server.Close()
	}()
	if got, err := io.ReadAll(client); len(got) != 10 || err != nil {
		t.Errorf("got %d of 10 bytes, error %v", len(got), err)
	}
}

// TestForwardIdle verifies that an unused connection ends.
func TestForwardIdle(t *testing.T) {
	client, _ := startForward(t, 50*time.Millisecond, same)
	if _, err := client.Read(make([]byte, 1)); err != io.EOF {
		t.Errorf("error = %v, want EOF", err)
	}
}

// TestForwardEnd verifies that the client sees the end of the data at once.
func TestForwardEnd(t *testing.T) {
	for name, wrap := range map[string]func(net.Conn) net.Conn{"with CloseWrite": same, "without": onlyConn} {
		t.Run(name, func(t *testing.T) {
			client, server := startForward(t, time.Minute, wrap)
			server.Write([]byte("page"))
			server.Close()
			if got, err := io.ReadAll(client); string(got) != "page" || err != nil {
				t.Errorf("got %q, error %v", got, err)
			}
		})
	}
}

// TestForwardHalfClose verifies that an answer arrives after the client ended
// its request.
func TestForwardHalfClose(t *testing.T) {
	client, server := startForward(t, time.Minute, same)
	client.Write([]byte("request"))
	client.(*net.TCPConn).CloseWrite()
	if got, err := io.ReadAll(server); string(got) != "request" || err != nil {
		t.Fatalf("got %q, error %v", got, err)
	}
	server.Write([]byte("answer"))
	server.Close()
	if got, err := io.ReadAll(client); string(got) != "answer" || err != nil {
		t.Errorf("got %q, error %v", got, err)
	}
}
