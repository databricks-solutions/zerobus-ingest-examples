// Package fakezerobus is an in-process fake of the Zerobus Ingest stream
// service and its OAuth token endpoint, for tests. It is driven by the real
// pure-Go SDK: the SDK dials it over TLS and mints tokens from it.
//
// The SDK's generated service types are internal to the SDK module, so the
// fake does not import them. It looks the same message types up in the global
// protobuf registry, where the SDK registers them, and uses them through
// protoreflect.
package fakezerobus // import "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/fakezerobus"

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	_ "github.com/databricks/zerobus-sdk/purego/zerobus" // registers the service descriptors
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

const (
	serviceName = "databricks.zerobus.Zerobus"
	methodName  = "EphemeralStream"
)

// Batch is one record batch as the server received it.
type Batch struct {
	Stream  int // 1-based number of the stream that carried it
	Table   string
	Offset  int64
	Records [][]byte
}

// Hooks change the server's behavior. Each may be nil.
type Hooks struct {
	// Open runs when a stream opens (n is the 1-based count of opens). A
	// non-nil error, such as status.Error(codes.Unauthenticated, ...), ends
	// the stream with that status.
	Open func(n int, table string) error
	// BeforeAck runs for each batch before it is acknowledged. It may sleep or
	// block to delay the ack. A non-nil error ends the stream with that status
	// and the batch is not acknowledged.
	BeforeAck func(b Batch) error
}

// Server is a running fake.
type Server struct {
	// Endpoint is the gRPC endpoint, https://127.0.0.1:<port>.
	Endpoint string
	// WorkspaceURL is the OAuth base URL, http://127.0.0.1:<port>.
	WorkspaceURL string
	// ClientTLS trusts the server's certificate.
	ClientTLS *tls.Config

	hooks  Hooks
	grpc   *grpc.Server
	oauth  *httptest.Server
	mu     sync.Mutex
	opens  int
	mints  int
	tokens map[string]bool
	acked  map[string][][]byte
	recvd  int
	reqT   protoreflect.MessageType
	respT  protoreflect.MessageType
	wg     sync.WaitGroup
	closed bool
	// RejectMint makes the token endpoint answer 401.
	rejectMint bool
}

// Start runs a fake on loopback ports.
func Start(h Hooks) (*Server, error) {
	reqT, err := protoregistry.GlobalTypes.FindMessageByName("databricks.zerobus.EphemeralStreamRequest")
	if err != nil {
		return nil, fmt.Errorf("fakezerobus: SDK descriptors not registered: %w", err)
	}
	respT, err := protoregistry.GlobalTypes.FindMessageByName("databricks.zerobus.EphemeralStreamResponse")
	if err != nil {
		return nil, fmt.Errorf("fakezerobus: SDK descriptors not registered: %w", err)
	}
	cert, pool, err := selfSigned()
	if err != nil {
		return nil, err
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	s := &Server{
		hooks: h, tokens: map[string]bool{}, acked: map[string][][]byte{}, reqT: reqT, respT: respT,
		ClientTLS: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
	}
	s.grpc = grpc.NewServer(grpc.Creds(credentials.NewServerTLSFromCert(&cert)))
	s.grpc.RegisterService(&grpc.ServiceDesc{
		ServiceName: serviceName,
		HandlerType: (*any)(nil),
		Streams: []grpc.StreamDesc{{
			StreamName: methodName, ServerStreams: true, ClientStreams: true,
			Handler: func(_ any, st grpc.ServerStream) error { return s.handle(st) },
		}},
	}, struct{}{})
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		_ = s.grpc.Serve(lis)
	}()
	s.oauth = httptest.NewServer(http.HandlerFunc(s.token))
	s.Endpoint = "https://" + lis.Addr().String()
	s.WorkspaceURL = s.oauth.URL
	return s, nil
}

// Close stops the fake.
func (s *Server) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.mu.Unlock()
	s.grpc.Stop()
	s.oauth.Close()
	s.wg.Wait()
}

// RejectMints makes the token endpoint answer 401 from now on.
func (s *Server) RejectMints() {
	s.mu.Lock()
	s.rejectMint = true
	s.mu.Unlock()
}

// Acked returns the acknowledged records of a table, in order.
func (s *Server) Acked(table string) [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([][]byte(nil), s.acked[table]...)
}

// Opens is the number of streams opened so far.
func (s *Server) Opens() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.opens
}

// Mints is the number of tokens minted so far.
func (s *Server) Mints() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mints
}

// Received is the number of batches received, acknowledged or not.
func (s *Server) Received() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recvd
}

func (s *Server) token(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/oidc/v1/token" || r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}
	_ = r.ParseForm()
	id, secret, ok := r.BasicAuth()
	s.mu.Lock()
	reject := s.rejectMint
	s.mu.Unlock()
	if !ok || id == "" || secret == "" || reject || r.PostForm.Get("grant_type") != "client_credentials" ||
		r.PostForm.Get("authorization_details") == "" {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":"invalid_client","error_description":"rejected by fake"}`)
		return
	}
	s.mu.Lock()
	s.mints++
	tok := fmt.Sprintf("fake-token-%d", s.mints)
	s.tokens[tok] = true
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"access_token": tok, "token_type": "Bearer", "expires_in": 3600})
}

func (s *Server) handle(st grpc.ServerStream) error {
	md, _ := metadata.FromIncomingContext(st.Context())
	auth := strings.TrimPrefix(first(md.Get("authorization")), "Bearer ")
	header := first(md.Get("x-databricks-zerobus-table-name"))

	req := s.reqT.New()
	if err := st.RecvMsg(req.Interface()); err != nil {
		return err
	}
	create := get(req, "create_stream")
	if create == nil {
		return status.Error(codes.InvalidArgument, "first message must be create_stream")
	}
	table := create.Get(fd(create, "table_name")).String()

	s.mu.Lock()
	s.opens++
	n := s.opens
	known := s.tokens[auth]
	s.mu.Unlock()
	if !known {
		return status.Error(codes.Unauthenticated, "fake: unknown token")
	}
	if header != table {
		return status.Error(codes.InvalidArgument, "fake: table header does not match create_stream")
	}
	if s.hooks.Open != nil {
		if err := s.hooks.Open(n, table); err != nil {
			return err
		}
	}
	resp := s.respT.New()
	csr := resp.Mutable(fd(resp, "create_stream_response")).Message()
	csr.Set(fd(csr, "stream_id"), protoreflect.ValueOfString(fmt.Sprintf("fake-stream-%d", n)))
	if err := st.SendMsg(resp.Interface()); err != nil {
		return err
	}

	for {
		req := s.reqT.New()
		if err := st.RecvMsg(req.Interface()); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		b := Batch{Stream: n, Table: table}
		if batch := get(req, "ingest_record_batch"); batch != nil {
			b.Offset = batch.Get(fd(batch, "offset_id")).Int()
			if pe := get(batch, "proto_encoded_batch"); pe != nil {
				recs := pe.Get(fd(pe, "records")).List()
				for i := 0; i < recs.Len(); i++ {
					b.Records = append(b.Records, append([]byte(nil), recs.Get(i).Bytes()...))
				}
			}
		} else if one := get(req, "ingest_record"); one != nil {
			b.Offset = one.Get(fd(one, "offset_id")).Int()
			b.Records = [][]byte{append([]byte(nil), one.Get(fd(one, "proto_encoded_record")).Bytes()...)}
		} else {
			continue
		}
		s.mu.Lock()
		s.recvd++
		s.mu.Unlock()
		if s.hooks.BeforeAck != nil {
			if err := s.hooks.BeforeAck(b); err != nil {
				return err
			}
		}
		s.mu.Lock()
		s.acked[table] = append(s.acked[table], b.Records...)
		s.mu.Unlock()
		ack := s.respT.New()
		irr := ack.Mutable(fd(ack, "ingest_record_response")).Message()
		irr.Set(fd(irr, "durability_ack_up_to_offset"), protoreflect.ValueOfInt64(b.Offset))
		if err := st.SendMsg(ack.Interface()); err != nil {
			return err
		}
	}
}

func fd(m protoreflect.Message, name string) protoreflect.FieldDescriptor {
	f := m.Descriptor().Fields().ByName(protoreflect.Name(name))
	if f == nil {
		panic("fakezerobus: no field " + name + " in " + string(m.Descriptor().FullName()))
	}
	return f
}

// get returns the set message field name of m, or nil.
func get(m protoreflect.Message, name string) protoreflect.Message {
	f := fd(m, name)
	if !m.Has(f) {
		return nil
	}
	return m.Get(f).Message()
}

func first(v []string) string {
	if len(v) == 0 {
		return ""
	}
	return v[0]
}

func selfSigned() (tls.Certificate, *x509.CertPool, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "fakezerobus"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IsCA:         true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, pool, nil
}

// WaitFor polls cond until it holds or ctx ends.
func WaitFor(ctx context.Context, cond func() bool) bool {
	t := time.NewTicker(5 * time.Millisecond)
	defer t.Stop()
	for !cond() {
		select {
		case <-ctx.Done():
			return false
		case <-t.C:
		}
	}
	return true
}
