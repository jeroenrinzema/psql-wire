package wire

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jeroenrinzema/psql-wire/pkg/mock"
	"github.com/jeroenrinzema/psql-wire/pkg/types"
	"github.com/neilotoole/slogt"
	"github.com/stretchr/testify/require"
)

const testPrincipal = "alice@EXAMPLE.COM"

// The test GSSAPI mechanism establishes a context in two round trips. The
// client announces the principal inside its second token.
var (
	testGSSInit     = []byte("init")
	testGSSContinue = []byte("continue")
	testGSSDone     = []byte("done")
	testGSSIdentity = []byte("principal=")
)

// testGSSOverhead is the size of the header of a test wrap token: a byte
// reporting whether the token is sealed followed by its sequence number.
const testGSSOverhead = 9

// testGSSContext implements a GSSAPI mechanism which is only suitable for
// tests. Sealed tokens are obfuscated and carry a sequence number per
// direction.
type testGSSContext struct {
	round     int
	principal string
	sendSeq   uint64
	recvSeq   uint64
}

func (ctx *testGSSContext) Accept(token []byte) ([]byte, bool, error) {
	switch {
	case ctx.round == 0 && bytes.Equal(token, testGSSInit):
		ctx.round++
		return testGSSContinue, false, nil
	case ctx.round == 1 && bytes.HasPrefix(token, testGSSIdentity):
		ctx.round++
		ctx.principal = string(token[len(testGSSIdentity):])
		return testGSSDone, true, nil
	default:
		return nil, false, fmt.Errorf("unexpected token %q", token)
	}
}

func (ctx *testGSSContext) Principal() string {
	return ctx.principal
}

func (ctx *testGSSContext) Wrap(plaintext []byte) ([]byte, error) {
	token := make([]byte, testGSSOverhead, testGSSOverhead+len(plaintext))
	token[0] = 'S'
	binary.BigEndian.PutUint64(token[1:], ctx.sendSeq)
	for _, b := range plaintext {
		token = append(token, b^0x5a)
	}

	ctx.sendSeq++
	return token, nil
}

func (ctx *testGSSContext) Unwrap(token []byte) ([]byte, error) {
	if len(token) < testGSSOverhead || token[0] != 'S' {
		return nil, errors.New("token is not sealed")
	}

	if seq := binary.BigEndian.Uint64(token[1:]); seq != ctx.recvSeq {
		return nil, fmt.Errorf("unexpected sequence number %d", seq)
	}

	ctx.recvSeq++
	plaintext := token[testGSSOverhead:]
	for i := range plaintext {
		plaintext[i] ^= 0x5a
	}

	return plaintext, nil
}

func (ctx *testGSSContext) WrapSizeLimit(size int) int {
	return size - testGSSOverhead
}

type testGSSAcceptor struct{}

func (testGSSAcceptor) NewContext() (GSSContext, error) {
	return &testGSSContext{}, nil
}

// gssClientConn is the client side of a GSSAPI encrypted connection using the
// test mechanism. It records the size of the largest packet sent by the
// server.
type gssClientConn struct {
	net.Conn
	gss          *testGSSContext
	maxPlaintext int

	mu            sync.Mutex
	plaintext     []byte
	maxPacketSeen int
}

func (conn *gssClientConn) Read(p []byte) (int, error) {
	for len(conn.plaintext) == 0 {
		packet, err := readGSSPacket(conn.Conn)
		if err != nil {
			return 0, err
		}

		conn.mu.Lock()
		conn.maxPacketSeen = max(conn.maxPacketSeen, len(packet)+4)
		conn.mu.Unlock()

		conn.plaintext, err = conn.gss.Unwrap(packet)
		if err != nil {
			return 0, err
		}
	}

	n := copy(p, conn.plaintext)
	conn.plaintext = conn.plaintext[n:]
	return n, nil
}

func (conn *gssClientConn) Write(p []byte) (int, error) {
	for written := 0; written < len(p); {
		size := min(len(p)-written, conn.maxPlaintext)
		token, err := conn.gss.Wrap(p[written : written+size])
		if err != nil {
			return written, err
		}

		err = writeGSSPacket(conn.Conn, token)
		if err != nil {
			return written, err
		}

		written += size
	}

	return len(p), nil
}

func (conn *gssClientConn) MaxPacketSeen() int {
	conn.mu.Lock()
	defer conn.mu.Unlock()
	return conn.maxPacketSeen
}

func writeGSSPacket(conn io.Writer, token []byte) error {
	_, err := conn.Write(binary.BigEndian.AppendUint32(nil, uint32(len(token))))
	if err != nil {
		return err
	}

	_, err = conn.Write(token)
	return err
}

func readGSSPacket(conn io.Reader) ([]byte, error) {
	var header [4]byte
	_, err := io.ReadFull(conn, header[:])
	if err != nil {
		return nil, err
	}

	packet := make([]byte, binary.BigEndian.Uint32(header[:]))
	_, err = io.ReadFull(conn, packet)
	return packet, err
}

// dialGSS opens a connection to the given address and requests GSSAPI
// encryption without establishing a security context.
func dialGSS(t *testing.T, address net.Addr) net.Conn {
	t.Helper()

	conn, err := net.Dial("tcp", address.String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(10*time.Second)))

	_, err = conn.Write(encryptionRequest(types.VersionGSSENC))
	require.NoError(t, err)

	response := make([]byte, 1)
	_, err = io.ReadFull(conn, response)
	require.NoError(t, err)
	require.Equal(t, byte('G'), response[0])

	return conn
}

// establishGSS establishes a security context using the test mechanism over
// the given connection, as gss_init_sec_context would.
func establishGSS(t *testing.T, conn net.Conn) *gssClientConn {
	t.Helper()

	require.NoError(t, writeGSSPacket(conn, testGSSInit))
	token, err := readGSSPacket(conn)
	require.NoError(t, err)
	require.Equal(t, testGSSContinue, token)

	require.NoError(t, writeGSSPacket(conn, append(testGSSIdentity, testPrincipal...)))
	token, err = readGSSPacket(conn)
	require.NoError(t, err)
	require.Equal(t, testGSSDone, token)

	return &gssClientConn{
		Conn:         conn,
		gss:          &testGSSContext{},
		maxPlaintext: 8192,
	}
}

// expectClosed asserts that the server closes the connection without sending
// any more data.
func expectClosed(t *testing.T, conn net.Conn) {
	t.Helper()

	_, err := conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
}

// simpleQuery sends a simple query over the given client connection.
func simpleQuery(t *testing.T, client *mock.Client, query string) {
	t.Helper()

	client.Start(types.ClientSimpleQuery)
	client.AddString(query)
	client.AddNullTerminate()
	require.NoError(t, client.End())
}

// gssEchoHandler returns the received query together with the GSSAPI state of
// the connection.
func gssEchoHandler(ctx context.Context, query Query) (PreparedStatements, error) {
	columns := Columns{
		{Name: "query", Oid: pgtype.TextOID},
		{Name: "principal", Oid: pgtype.TextOID},
		{Name: "encrypted", Oid: pgtype.BoolOID},
	}

	statement := NewStatement(func(ctx context.Context, writer DataWriter, parameters []Parameter) error {
		principal, _ := GSSPrincipal(ctx)
		err := writer.Row([]any{query.Query, principal, GSSEncrypted(ctx)})
		if err != nil {
			return err
		}

		return writer.Complete("SELECT 1")
	}, WithColumns(columns))

	return Prepared(statement), nil
}

func TestGSSEncryption(t *testing.T) {
	t.Parallel()

	server, err := NewServer(gssEchoHandler, Logger(slogt.New(t)), GSSEncryption(testGSSAcceptor{}))
	require.NoError(t, err)
	address := TListenAndServe(t, server)

	t.Run("query", func(t *testing.T) {
		t.Parallel()

		conn := establishGSS(t, dialGSS(t, address))
		client := mock.NewClient(t, conn)
		client.Handshake(t)
		client.Authenticate(t)
		client.ReadyForQuery(t, types.ServerIdle)

		simpleQuery(t, client, "SELECT 1")
		client.ExpectMsg(t, types.ServerRowDescription)
		row := client.ExpectDataRow(t)
		require.Equal(t, [][]byte{[]byte("SELECT 1"), []byte(testPrincipal), []byte("t")}, row)
		require.Equal(t, "SELECT 1", client.ExpectCommandComplete(t))
		client.ReadyForQuery(t, types.ServerIdle)
		client.Close(t)
	})

	t.Run("messages larger than a packet", func(t *testing.T) {
		t.Parallel()

		conn := establishGSS(t, dialGSS(t, address))
		client := mock.NewClient(t, conn)
		client.Handshake(t)
		client.Authenticate(t)
		client.ReadyForQuery(t, types.ServerIdle)

		// The query is split by the client into multiple packets, the echoed
		// row has to be split by the server.
		query := "SELECT '" + strings.Repeat("x", 3*gssMaxPacketSize) + "'"
		simpleQuery(t, client, query)
		client.ExpectMsg(t, types.ServerRowDescription)
		row := client.ExpectDataRow(t)
		require.Equal(t, query, string(row[0]))
		client.ExpectCommandComplete(t)
		client.ReadyForQuery(t, types.ServerIdle)

		require.Equal(t, gssMaxPacketSize, conn.MaxPacketSeen())
		client.Close(t)
	})

	t.Run("cancel request", func(t *testing.T) {
		t.Parallel()

		cancelled := make(chan [2]int32, 1)
		server, err := NewServer(gssEchoHandler, Logger(slogt.New(t)), GSSEncryption(testGSSAcceptor{}),
			CancelRequest(func(ctx context.Context, processID, secretKey int32) error {
				cancelled <- [2]int32{processID, secretKey}
				return nil
			}))
		require.NoError(t, err)
		address := TListenAndServe(t, server)

		conn := establishGSS(t, dialGSS(t, address))
		request := make([]byte, 16)
		binary.BigEndian.PutUint32(request[0:4], 16)
		binary.BigEndian.PutUint32(request[4:8], uint32(types.VersionCancel))
		binary.BigEndian.PutUint32(request[8:12], 42)
		binary.BigEndian.PutUint32(request[12:16], 1337)
		_, err = conn.Write(request)
		require.NoError(t, err)

		require.Equal(t, [2]int32{42, 1337}, <-cancelled)
		expectClosed(t, conn)
	})

	t.Run("ssl request after encryption", func(t *testing.T) {
		t.Parallel()

		// TLS cannot be negotiated once the connection is encrypted, the
		// request is rejected as an unsupported protocol version.
		conn := establishGSS(t, dialGSS(t, address))
		client := mock.NewClient(t, conn)
		_, err := conn.Write(encryptionRequest(types.VersionSSLRequest))
		require.NoError(t, err)
		client.Error(t, `unsupported frontend protocol 1234\.5679`)
	})

	t.Run("unencrypted data after request", func(t *testing.T) {
		t.Parallel()

		conn, err := net.Dial("tcp", address.String())
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		require.NoError(t, conn.SetDeadline(time.Now().Add(10*time.Second)))

		request := encryptionRequest(types.VersionGSSENC)
		request = binary.BigEndian.AppendUint32(request, uint32(len(testGSSInit)))
		request = append(request, testGSSInit...)
		_, err = conn.Write(request)
		require.NoError(t, err)
		expectClosed(t, conn)
	})

	t.Run("invalid context token", func(t *testing.T) {
		t.Parallel()

		conn := dialGSS(t, address)
		require.NoError(t, writeGSSPacket(conn, []byte("invalid")))
		expectClosed(t, conn)
	})

	t.Run("oversize context token", func(t *testing.T) {
		t.Parallel()

		conn := dialGSS(t, address)
		_, err := conn.Write(binary.BigEndian.AppendUint32(nil, gssAuthPacketSize-3))
		require.NoError(t, err)
		expectClosed(t, conn)
	})

	t.Run("oversize packet", func(t *testing.T) {
		t.Parallel()

		conn := establishGSS(t, dialGSS(t, address))
		token, err := conn.gss.Wrap(make([]byte, gssMaxPacketSize))
		require.NoError(t, err)
		require.NoError(t, writeGSSPacket(conn.Conn, token))
		expectClosed(t, conn.Conn)
	})

	t.Run("unsealed packet", func(t *testing.T) {
		t.Parallel()

		conn := establishGSS(t, dialGSS(t, address))
		token, err := conn.gss.Wrap([]byte("unprotected"))
		require.NoError(t, err)
		token[0] = 'P'
		require.NoError(t, writeGSSPacket(conn.Conn, token))
		expectClosed(t, conn.Conn)
	})
}

func TestGSSAuth(t *testing.T) {
	t.Parallel()

	validate := func(ctx context.Context, database, username, principal string) (context.Context, bool, error) {
		return ctx, principal == username+"@EXAMPLE.COM", nil
	}

	// expectGSSAuthRequest reads an authentication request of the given type
	// and returns the GSSAPI token it carries.
	expectGSSAuthRequest := func(t *testing.T, client *mock.Client, expected authType) []byte {
		t.Helper()

		client.ExpectMsg(t, types.ServerAuth)
		status, err := client.GetUint32()
		require.NoError(t, err)
		require.Equal(t, expected, authType(status))
		return client.Msg
	}

	gssResponse := func(t *testing.T, client *mock.Client, token []byte) {
		t.Helper()

		client.Start(types.ClientPassword)
		client.AddBytes(token)
		require.NoError(t, client.End())
	}

	t.Run("encrypted connection", func(t *testing.T) {
		t.Parallel()

		server, err := NewServer(gssEchoHandler, Logger(slogt.New(t)),
			GSSEncryption(testGSSAcceptor{}),
			SessionAuthStrategy(GSSAuth(nil, validate)))
		require.NoError(t, err)
		address := TListenAndServe(t, server)

		conn := establishGSS(t, dialGSS(t, address))
		client := mock.NewClient(t, conn)
		client.HandshakeProtocol(t, types.Version30, "user", "alice")
		client.Authenticate(t)
		client.ReadyForQuery(t, types.ServerIdle)

		conn = establishGSS(t, dialGSS(t, address))
		client = mock.NewClient(t, conn)
		client.HandshakeProtocol(t, types.Version30, "user", "bob")
		client.Error(t, `GSSAPI authentication failed for user "bob"`)
	})

	t.Run("unencrypted connection without acceptor", func(t *testing.T) {
		t.Parallel()

		server, err := NewServer(gssEchoHandler, Logger(slogt.New(t)),
			GSSEncryption(testGSSAcceptor{}),
			SessionAuthStrategy(GSSAuth(nil, validate)))
		require.NoError(t, err)
		address := TListenAndServe(t, server)

		conn, err := net.Dial("tcp", address.String())
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		client := mock.NewClient(t, conn)
		client.HandshakeProtocol(t, types.Version30, "user", "alice")
		client.Error(t, `GSSAPI authentication requires a GSSAPI encrypted connection`)
	})

	t.Run("authentication exchange", func(t *testing.T) {
		t.Parallel()

		server, err := NewServer(gssEchoHandler, Logger(slogt.New(t)),
			SessionAuthStrategy(GSSAuth(testGSSAcceptor{}, validate)))
		require.NoError(t, err)
		address := TListenAndServe(t, server)

		conn, err := net.Dial("tcp", address.String())
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		client := mock.NewClient(t, conn)
		client.HandshakeProtocol(t, types.Version30, "user", "alice")
		require.Empty(t, expectGSSAuthRequest(t, client, authGSS))
		gssResponse(t, client, testGSSInit)
		require.Equal(t, testGSSContinue, expectGSSAuthRequest(t, client, authGSSContinue))
		gssResponse(t, client, append(testGSSIdentity, testPrincipal...))
		require.Equal(t, testGSSDone, expectGSSAuthRequest(t, client, authGSSContinue))
		client.Authenticate(t)
		client.ReadyForQuery(t, types.ServerIdle)

		simpleQuery(t, client, "SELECT 1")
		client.ExpectMsg(t, types.ServerRowDescription)
		row := client.ExpectDataRow(t)
		require.Equal(t, [][]byte{[]byte("SELECT 1"), []byte(testPrincipal), []byte("f")}, row)
	})

	t.Run("failed authentication exchange", func(t *testing.T) {
		t.Parallel()

		server, err := NewServer(gssEchoHandler, Logger(slogt.New(t)),
			SessionAuthStrategy(GSSAuth(testGSSAcceptor{}, validate)))
		require.NoError(t, err)
		address := TListenAndServe(t, server)

		conn, err := net.Dial("tcp", address.String())
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		client := mock.NewClient(t, conn)
		client.HandshakeProtocol(t, types.Version30, "user", "alice")
		expectGSSAuthRequest(t, client, authGSS)
		gssResponse(t, client, []byte("invalid"))
		client.Error(t, `GSSAPI authentication failed for user "alice": unexpected token "invalid"`)
	})
}
