package drpc

import (
	"net"
	"testing"
)

// 构造与 Start 之间有其他服务监听时，动态端口不能依赖已释放的临时预留。
func TestDynamicPortAllocatedByListener(t *testing.T) {
	s, err := NewServer(&ServerOptions{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	other, err := net.Listen("tcp", s.ListenAddr())
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if err = s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	_, port, err := net.SplitHostPort(s.Endpoint().Address())
	if err != nil || port == "0" {
		t.Fatalf("未公布实际端口: %s %v", s.Endpoint(), err)
	}
	if s.Endpoint().Address() == other.Addr().String() {
		t.Fatal("复用了已占用端口")
	}
}
