package server

import (
	"net"
	"testing"
)

// due 在异步 Start 后立即发布 gRPC 端点；NewServer 返回的端口必须已被实际监听保留。
func TestDynamicEndpointReservedUntilStop(t *testing.T) {
	s, err := NewServer(&Options{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	other, err := net.Listen("tcp", s.Endpoint().Address())
	if err == nil {
		other.Close()
		t.Fatal("已公布端口仍可被其他监听抢占")
	}
	if err = s.Stop(); err != nil {
		t.Fatal(err)
	}
	other, err = net.Listen("tcp", s.Endpoint().Address())
	if err != nil {
		t.Fatalf("Stop 未释放监听: %v", err)
	}
	other.Close()
}
