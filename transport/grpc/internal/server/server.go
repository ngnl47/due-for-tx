package server

import (
	"net"
	"strconv"

	"github.com/dobyte/due/v2/core/endpoint"
	xnet "github.com/dobyte/due/v2/core/net"
	"github.com/dobyte/due/v2/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

const scheme = "grpc"

// Server is a microservice server that wraps a gRPC server and exposes generic start, stop and
// registration capabilities.
type Server struct {
	listenAddr string
	exposeAddr string
	endpoint   *endpoint.Endpoint
	server     *grpc.Server
	listener   net.Listener
}

// Options holds the server options.
type Options struct {
	Addr       string
	Expose     bool
	KeyFile    string
	CertFile   string
	ServerOpts []grpc.ServerOption
}

// NewServer returns a new microservice server.
//
// 解析地址和 TLS 后建立监听，返回时端口已保留；即使未调用 Start，也必须调用 Stop。
func NewServer(opts *Options) (*Server, error) {
	listenAddr, exposeAddr, err := xnet.ParseListenAddr(opts.Addr, opts.Expose)
	if err != nil {
		return nil, err
	}

	isSecure := false
	serverOpts := make([]grpc.ServerOption, 0, len(opts.ServerOpts)+2)
	serverOpts = append(serverOpts, grpc.ChainUnaryInterceptor(recoverInterceptor))
	serverOpts = append(serverOpts, opts.ServerOpts...)
	if opts.CertFile != "" && opts.KeyFile != "" {
		cred, err := credentials.NewServerTLSFromFile(opts.CertFile, opts.KeyFile)
		if err != nil {
			return nil, err
		}
		serverOpts = append(serverOpts, grpc.Creds(cred))
		isSecure = true
	}

	// Node 在异步 Start 后即登记端点；这里保留真实监听，确保端口不会被抢占。
	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, err
	}
	host, _, _ := net.SplitHostPort(exposeAddr)
	exposeAddr = net.JoinHostPort(host, strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
	s := &Server{listenAddr: listener.Addr().String(), exposeAddr: exposeAddr, listener: listener,
		server: grpc.NewServer(serverOpts...), endpoint: endpoint.NewEndpoint(scheme, exposeAddr, isSecure)}

	return s, nil
}

// Addr returns the server listening address.
func (s *Server) Addr() string {
	return s.listenAddr
}

// Scheme returns the server protocol scheme.
func (s *Server) Scheme() string {
	return scheme
}

// Endpoint returns the service endpoint.
func (s *Server) Endpoint() *endpoint.Endpoint {
	return s.endpoint
}

// Start starts the server.
//
// 使用已绑定的监听器进入 gRPC 服务循环。
func (s *Server) Start() error {
	return s.server.Serve(s.listener)
}

// Stop stops the server.
func (s *Server) Stop() error {
	s.server.GracefulStop()
	// 尚未进入 Serve 时 GracefulStop 不接管 listener，仍需释放构造时的监听。
	err := s.listener.Close()
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

// RegisterService registers a service.
//
// It accepts a grpc.ServiceDesc or a pointer to one.
func (s *Server) RegisterService(desc, service any) error {
	switch sd := desc.(type) {
	case grpc.ServiceDesc:
		s.server.RegisterService(&sd, service)
	case *grpc.ServiceDesc:
		s.server.RegisterService(sd, service)
	default:
		return errors.ErrInvalidServiceDesc
	}

	return nil
}
