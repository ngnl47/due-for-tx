package ws_test

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"github.com/gorilla/websocket"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dobyte/due/network/ws/v2"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/network"
	"github.com/dobyte/due/v2/packet"
)

// TestServerListensOnDualStackForDefaultAddr verifies that the default listen address accepts both
// IPv4 and IPv6 clients.
func TestServerListensOnDualStackForDefaultAddr(t *testing.T) {
	probe, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skip("IPv6 is not available")
	}
	_ = probe.Close()

	server := ws.NewServer(ws.WithServerAddr(":0"), ws.WithServerHeartbeatInterval(0))
	if err := server.Start(); err != nil {
		t.Fatalf("start server failed: %v", err)
	}
	defer func() { _ = server.Stop() }()

	host, port, err := net.SplitHostPort(server.Addr())
	if err != nil {
		t.Fatalf("split listen addr failed: %v", err)
	}
	if host != "::" {
		t.Fatalf("expected a dual-stack listen address, actual: %s", server.Addr())
	}

	for _, ip := range []string{"127.0.0.1", "::1"} {
		conn, err := net.DialTimeout("tcp", net.JoinHostPort(ip, port), time.Second)
		if err != nil {
			t.Fatalf("dial %s failed: %v", ip, err)
		}
		_ = conn.Close()
	}
}

// TestServerListensOnIPv4ForIPv4Wildcard verifies that an explicit IPv4 wildcard address binds an
// IPv4-only socket.
func TestServerListensOnIPv4ForIPv4Wildcard(t *testing.T) {
	server := ws.NewServer(ws.WithServerAddr("0.0.0.0:0"), ws.WithServerHeartbeatInterval(0))
	if err := server.Start(); err != nil {
		t.Fatalf("start server failed: %v", err)
	}
	defer func() { _ = server.Stop() }()

	host, _, err := net.SplitHostPort(server.Addr())
	if err != nil {
		t.Fatalf("split listen addr failed: %v", err)
	}
	if ip := net.ParseIP(host); ip == nil || ip.To4() == nil {
		t.Fatalf("expected an IPv4 listen address, actual: %s", server.Addr())
	}
}

func TestServerStartFailureRollsBackState(t *testing.T) {
	addr := reserveAddr(t)
	server := ws.NewServer(ws.WithServerAddr(addr), ws.WithServerHeartbeatInterval(0))

	if err := server.Start(); err != nil {
		t.Fatalf("start server failed: %v", err)
	}
	if err := server.Stop(); err != nil {
		t.Fatalf("stop server failed: %v", err)
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("occupy addr failed: %v", err)
	}

	if err = server.Start(); err == nil {
		ln.Close()
		defer server.Stop()
		t.Fatal("expected start to fail while addr is occupied")
	}
	if err = ln.Close(); err != nil {
		t.Fatalf("release occupied addr failed: %v", err)
	}

	if err = server.Start(); err != nil {
		t.Fatalf("restart after failed start should succeed: %v", err)
	}
	if err = server.Stop(); err != nil {
		t.Fatalf("stop restarted server failed: %v", err)
	}
}

// TestServerConnectHookBeforeReceive verifies that the connect hook completes before any frame is
// handled.
func TestServerConnectHookBeforeReceive(t *testing.T) {
	addr := reserveAddr(t)
	server := ws.NewServer(ws.WithServerAddr(addr))

	var order atomic.Int32
	server.OnConnect(func(conn network.Conn) {
		time.Sleep(100 * time.Millisecond)
		order.Store(1)
	})

	received := make(chan struct{}, 1)
	server.OnReceive(func(conn network.Conn, buf buffer.Buffer) {
		buf.Release()

		if order.Load() != 1 {
			t.Error("receive ran before the connect hook returned")
		}

		received <- struct{}{}
	})

	if err := server.Start(); err != nil {
		t.Fatalf("start server failed: %v", err)
	}
	defer func() { _ = server.Stop() }()

	client := ws.NewClient(ws.WithClientUrl("ws://" + addr))
	conn, err := client.Dial()
	if err != nil {
		t.Fatalf("dial server failed: %v", err)
	}
	defer conn.Close(true)

	buf, err := packet.PackMessage(1, 1, []byte("ping"))
	if err != nil {
		t.Fatalf("pack message failed: %v", err)
	}
	if err = conn.Push(buf); err != nil {
		t.Fatalf("push message failed: %v", err)
	}

	select {
	case <-received:
	case <-time.After(5 * time.Second):
		t.Fatal("message was not received")
	}
}

func TestStopClosesPendingHTTPUpgrade(t *testing.T) {
	server := ws.NewServer(ws.WithServerAddr("127.0.0.1:0"))
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	conn, err := net.Dial("tcp", server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	// 首次 HTTP 响应确认此连接已被接受；第二次请求停在升级前。
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: "); err != nil {
		t.Fatal(err)
	}
	if err := server.Stop(); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.ReadByte(); err == nil {
		t.Fatal("pending HTTP connection remained open")
	} else if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
		t.Fatal(err)
	}
}

// 原生解析限制正文大小；文本和心跳不进入业务，尾随字节不作为第二帧分派。
func TestNativePacketAdmission(t *testing.T) {
	const limit = 64
	packet.SetPacker(packet.NewPacker(packet.WithBufferBytes(limit)))
	defer packet.SetPacker(packet.NewPacker())
	server := ws.NewServer(ws.WithServerAddr("127.0.0.1:0"), ws.WithServerEnableCompression(true), ws.WithServerHeartbeatInterval(0), ws.WithServerHeartbeatMechanism(ws.TickHeartbeat))
	server.OnReceive(func(conn network.Conn, b buffer.Buffer) {
		if err := conn.Push(b); err != nil {
			b.Release()
		}
	})
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	data, err := packet.PackMessage(10, 1, bytes.Repeat([]byte("a"), limit))
	if err != nil {
		t.Fatal(err)
	}
	defer data.Release()
	for _, kind := range []string{"limit", "text", "heartbeat", "trailing", "oversized header"} {
		t.Run(kind, func(t *testing.T) {
			dialer := websocket.Dialer{EnableCompression: true}
			c, _, err := dialer.Dial("ws://"+server.Addr(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			c.SetReadDeadline(time.Now().Add(2 * time.Second))
			body := append([]byte(nil), data.Bytes()...)
			switch kind {
			case "text":
				if err := c.WriteMessage(websocket.TextMessage, []byte("ignored")); err != nil {
					t.Fatal(err)
				}
			case "heartbeat":
				hb := packet.PackHeartbeat()
				if err := c.WriteMessage(websocket.BinaryMessage, hb.Bytes()); err != nil {
					t.Fatal(err)
				}
				hb.Release()
			case "trailing":
				body = append(body, 1, 2, 3)
			case "oversized header":
				body = body[:5]
				// 原生默认 Route/Seq 各 2 字节：正文上限再加 1。
				binary.BigEndian.PutUint32(body, uint32(1+2+2+limit+1))
			}
			if err := c.WriteMessage(websocket.BinaryMessage, body); err != nil {
				t.Fatal(err)
			}
			_, got, err := c.ReadMessage()
			if kind == "oversized header" {
				if err == nil {
					t.Fatal("超限长度头未拒绝")
				}
				if e, ok := err.(net.Error); ok && e.Timeout() {
					t.Fatal("超限长度头仍等待正文")
				}
			} else if err != nil || !bytes.Equal(got, data.Bytes()) {
				t.Fatalf("业务帧=%x/%v", got, err)
			}
		})
	}
}
