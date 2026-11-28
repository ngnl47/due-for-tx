package gate

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/dobyte/due/v2/core/buffer"

	nodetransport "github.com/dobyte/due/v2/internal/transporter/node"
	"github.com/dobyte/due/v2/packet"
	"github.com/dobyte/due/v2/registry"
)

type deliveryRecord struct {
	gid, nid   string
	cid, uid   int64
	route, seq int32
	body       string
	err        error
}

type deliveryNode struct {
	disconnectNode
	messages chan deliveryRecord
}

func (p *deliveryNode) Deliver(_ context.Context, gid, nid string, cid, uid int64, buf buffer.Buffer) error {
	route, seq, body, err := packet.UnpackMessage(buf)
	record := deliveryRecord{gid: gid, nid: nid, cid: cid, uid: uid, route: route, seq: seq, err: err}
	if err == nil {
		record.body = string(body.Bytes())
		body.Release()
	} else {
		buf.Release()
	}
	p.messages <- record
	return err
}

// 只允许建立一条 TCP 连接；后续发送必须复用它，不能靠重新拨号通过断言。
func singleDeliveryConnection(t *testing.T, target string) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = listener.Close(); <-done })
	go func() {
		defer close(done)
		in, err := listener.Accept()
		if err != nil {
			return
		}
		_ = listener.Close()
		defer in.Close()
		out, err := (&net.Dialer{}).DialContext(ctx, "tcp", target)
		if err != nil {
			t.Error(err)
			return
		}
		defer out.Close()
		stop := context.AfterFunc(ctx, func() { _ = in.Close(); _ = out.Close() })
		defer stop()
		copied := make(chan struct{})
		go func() { _, _ = io.Copy(out, in); _ = out.Close(); close(copied) }()
		_, _ = io.Copy(in, out)
		_ = in.Close()
		<-copied
	}()
	return listener.Addr().String()
}

// 原生收包保留连接身份与连续消息顺序；不再借定向发送扩展绕过路由。
func TestNativeReceiveIdentityAndOrder(t *testing.T) {
	receiver := &deliveryNode{messages: make(chan deliveryRecord, 4)}
	server, err := nodetransport.NewServer(receiver, &nodetransport.ServerOptions{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	if err = server.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Stop() })
	f := newGateFixture(t)
	g := f.gate
	g.opts.linker.connNum = 1
	g.opts.registry = &disconnectRegistry{gateRegistry: f.registry, instance: &registry.ServiceInstance{ID: "native-node", Name: "game", Kind: "node", State: "work", Endpoint: "drpc://" + singleDeliveryConnection(t, server.Endpoint().Address()), Routes: []registry.Route{{ID: 1}, {ID: 2}}}}
	g.proxy = newProxy(g)
	f.start(t)
	waitForCondition(t, time.Second, func() bool { return g.proxy.nodeLinker.HasNode("native-node") }, "未发现 Node")
	conn := newGateConn(11, 22)
	send := func(route int32) {
		full, e := packet.PackMessage(route, route, []byte("payload"))
		if e != nil {
			t.Fatal(e)
		}
		_, _, buf, e := packet.Read(bytes.NewReader(full.Bytes()))
		full.Release()
		if e != nil {
			t.Fatal(e)
		}
		g.handleReceive(conn, buf)
	}
	g.handleConnect(conn)
	t.Cleanup(func() { g.handleDisconnect(conn); g.wg.Wait() })
	for _, route := range []int32{1, 2} {
		send(route)
		select {
		case r := <-receiver.messages:
			if r.gid != g.opts.id || r.nid != "" || r.cid != 11 || r.uid != 22 || r.route != route || r.seq != route || r.body != "payload" || r.err != nil {
				t.Fatalf("原生投递=%+v", r)
			}
		case <-time.After(time.Second):
			t.Fatal("原生消息未到达")
		}
	}

	g.handleDisconnect(conn)
	g.wg.Wait()
	g.Close()
	send(1)
	if len(receiver.messages) != 0 {
		t.Fatal("关闭后仍转发业务消息")
	}

}
