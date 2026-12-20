package wire

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"

	"github.com/jeroenrinzema/psql-wire/codes"
	psqlerr "github.com/jeroenrinzema/psql-wire/errors"
	"github.com/jeroenrinzema/psql-wire/pkg/buffer"
	"github.com/jeroenrinzema/psql-wire/pkg/types"
)

const (
	// gssMaxPacketSize is the largest packet, including its 4-byte length
	// word, that may be exchanged once GSSAPI encryption has been established.
	// The limit is part of the PostgreSQL protocol and shared by the frontend
	// and backend.
	gssMaxPacketSize = 16384

	// gssAuthPacketSize is the largest packet, including its 4-byte length
	// word, that may be exchanged while the GSSAPI security context of an
	// encrypted connection is being established.
	gssAuthPacketSize = 65536

	// gssFlushSize is the amount of encrypted data that is buffered before it
	// is written to the underlying connection.
	gssFlushSize = 4 * gssMaxPacketSize
)

// gssSupported and gssUnsupported are the single byte responses to a
// GSSENCRequest.
var (
	gssSupported   = []byte{'G'}
	gssUnsupported = []byte{'N'}
)

// GSSContext is a GSSAPI security context established between the server,
// acting as the context acceptor, and a single client. Its methods mirror the
// GSSAPI C bindings described in RFC 2744. A context is used by a single
// connection. Wrap and Unwrap may be called concurrently with each other, all
// other calls are made sequentially.
type GSSContext interface {
	// Accept processes a context token received from the client, like
	// gss_accept_sec_context. It returns the token, if any, to send back to
	// the client and reports whether the context has been established.
	// A non-empty output token is sent even when Accept returns an error.
	Accept(token []byte) (output []byte, established bool, err error)
	// Principal returns the name of the authenticated client principal, such
	// as "alice@EXAMPLE.COM". It is only called once the context has been
	// established.
	Principal() string
	// Wrap encrypts and integrity protects the given plaintext, like gss_wrap
	// with confidentiality requested.
	Wrap(plaintext []byte) ([]byte, error)
	// Unwrap verifies and decrypts a token produced by the client's gss_wrap,
	// like gss_unwrap. Tokens that were not protected with confidentiality
	// must be rejected. The returned plaintext may share memory with token.
	Unwrap(token []byte) ([]byte, error)
	// WrapSizeLimit returns the largest plaintext that results in a wrapped
	// token of at most size bytes, like gss_wrap_size_limit.
	WrapSizeLimit(size int) int
}

// GSSAcceptor constructs GSSAPI security contexts for incoming connections.
// A new context is constructed for every connection that negotiates GSSAPI
// encryption or authentication.
type GSSAcceptor interface {
	NewContext() (GSSContext, error)
}

// GSSPrincipal returns the authenticated GSSAPI principal of the connection.
// A principal is set once a connection has negotiated GSSAPI encryption or
// has been authenticated through [GSSAuth]. The boolean reports whether a
// principal is set.
func GSSPrincipal(ctx context.Context) (string, bool) {
	principal, ok := ctx.Value(ctxGSSPrincipal).(string)
	return principal, ok
}

// GSSEncrypted reports whether the connection is encrypted using GSSAPI.
func GSSEncrypted(ctx context.Context) bool {
	encrypted, _ := ctx.Value(ctxGSSEncrypted).(bool)
	return encrypted
}

func setGSSPrincipal(ctx context.Context, principal string) context.Context {
	return context.WithValue(ctx, ctxGSSPrincipal, principal)
}

// setGSSConnInfo stores the GSSAPI state of an encrypted connection in the
// given context. The context is returned unchanged for other connections.
func setGSSConnInfo(ctx context.Context, conn net.Conn) context.Context {
	gss, ok := conn.(*gssConn)
	if !ok {
		return ctx
	}

	ctx = context.WithValue(ctx, ctxGSSEncrypted, true)
	return setGSSPrincipal(ctx, gss.gss.Principal())
}

// potentialGSSEncryption answers a GSSENCRequest and establishes a GSSAPI
// encrypted connection when the server has been configured with a
// [GSSAcceptor]. The request is declined otherwise.
func (srv *Server) potentialGSSEncryption(conn net.Conn, reader *buffer.Reader) (_ net.Conn, _ *buffer.Reader, encrypted bool, err error) {
	if srv.GSSAcceptor == nil {
		srv.logger.Debug("no GSSAPI acceptor configured, declining GSSAPI encryption")
		_, err = conn.Write(gssUnsupported)
		return conn, reader, false, err
	}

	// The client has to wait for our response before it starts the GSSAPI
	// handshake. Data that has already been received was not encrypted and
	// might have been injected by a man-in-the-middle (CVE-2021-23222).
	if buffered, ok := reader.Buffer.(interface{ Buffered() int }); ok && buffered.Buffered() > 0 {
		return conn, reader, false, psqlerr.WithCode(errors.New("received unencrypted data after GSSAPI encryption request"), codes.ProtocolViolation)
	}

	gss, err := srv.GSSAcceptor.NewContext()
	if err != nil {
		return conn, reader, false, fmt.Errorf("failed to construct a GSSAPI security context: %w", err)
	}

	_, err = conn.Write(gssSupported)
	if err != nil {
		return conn, reader, false, err
	}

	srv.logger.Debug("establishing a GSSAPI security context")

	err = acceptGSSContext(conn, reader.Buffer, gss)
	if err != nil {
		return conn, reader, false, err
	}

	encryptedConn, err := newGSSConn(conn, reader.Buffer, gss)
	if err != nil {
		return conn, reader, false, err
	}

	srv.logger.Debug("connection has been encrypted using GSSAPI")
	return encryptedConn, buffer.NewReader(srv.logger, encryptedConn, srv.BufferedMsgSize), true, nil
}

// acceptGSSContext establishes the given security context. The client sends
// the output of each gss_init_sec_context call prefixed with its length as a
// 4-byte integer in network byte order. Tokens returned by the acceptor are
// framed the same way.
func acceptGSSContext(conn io.Writer, reader io.Reader, gss GSSContext) error {
	var header [4]byte
	var token, packet []byte

	for {
		_, err := io.ReadFull(reader, header[:])
		if err != nil {
			return err
		}

		size := binary.BigEndian.Uint32(header[:])
		if size > gssAuthPacketSize-4 {
			return fmt.Errorf("oversize GSSAPI packet sent by the client (%d > %d)", size, gssAuthPacketSize-4)
		}

		if cap(token) < int(size) {
			token = make([]byte, size)
		}

		token = token[:size]
		_, err = io.ReadFull(reader, token)
		if err != nil {
			return err
		}

		output, established, acceptErr := gss.Accept(token)

		if len(output) > 0 {
			if len(output) > gssAuthPacketSize-4 {
				return fmt.Errorf("server tried to send oversize GSSAPI packet (%d > %d)", len(output), gssAuthPacketSize-4)
			}

			packet = binary.BigEndian.AppendUint32(packet[:0], uint32(len(output)))
			packet = append(packet, output...)
			_, err = conn.Write(packet)
			if err != nil {
				return err
			}
		}

		if acceptErr != nil {
			return fmt.Errorf("could not accept GSSAPI security context: %w", acceptErr)
		}
		if established {
			return nil
		}
	}
}

// gssConn is a GSSAPI encrypted connection. Data is exchanged in packets
// consisting of the length of a wrapped token as a 4-byte integer in network
// byte order followed by the token itself.
type gssConn struct {
	net.Conn
	gss GSSContext

	// maxPlaintext is the largest amount of data wrapped into a single packet.
	maxPlaintext int

	rmu       sync.Mutex
	source    io.Reader // the encrypted data stream
	packet    []byte    // header and token bytes received so far
	plaintext []byte    // decrypted data that has not been read yet

	wmu      sync.Mutex
	out      []byte // encrypted packets waiting to be written
	writeErr error
}

// newGSSConn constructs a GSSAPI encrypted connection reading the encrypted
// data stream from source and writing to conn.
func newGSSConn(conn net.Conn, source io.Reader, gss GSSContext) (*gssConn, error) {
	maxPlaintext := gss.WrapSizeLimit(gssMaxPacketSize - 4)
	if maxPlaintext <= 0 {
		return nil, fmt.Errorf("GSSAPI security context cannot wrap data within %d bytes", gssMaxPacketSize-4)
	}

	return &gssConn{
		Conn:         conn,
		gss:          gss,
		maxPlaintext: maxPlaintext,
		source:       source,
	}, nil
}

// Read reads decrypted data from the connection.
func (conn *gssConn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}

	conn.rmu.Lock()
	defer conn.rmu.Unlock()

	for len(conn.plaintext) == 0 {
		err := conn.readPacket()
		if err != nil {
			return 0, err
		}
	}

	n := copy(p, conn.plaintext)
	conn.plaintext = conn.plaintext[n:]
	return n, nil
}

// readPacket reads and decrypts the next packet sent by the client.
func (conn *gssConn) readPacket() error {
	if conn.packet == nil {
		conn.packet = make([]byte, 0, gssMaxPacketSize)
	}

	if len(conn.packet) < 4 {
		if err := conn.readTo(4); err != nil {
			return err
		}
	}

	size := binary.BigEndian.Uint32(conn.packet)
	if size > gssMaxPacketSize-4 {
		return fmt.Errorf("oversize GSSAPI packet sent by the client (%d > %d)", size, gssMaxPacketSize-4)
	}

	if err := conn.readTo(4 + int(size)); err != nil {
		return err
	}

	plaintext, err := conn.gss.Unwrap(conn.packet[4:])
	conn.packet = conn.packet[:0]
	if err != nil {
		return fmt.Errorf("GSSAPI unwrap error: %w", err)
	}

	conn.plaintext = plaintext
	return nil
}

// Keep partial frames across deadlines so the next Read resumes at the
// first unread byte, even if the length word itself was interrupted.
func (conn *gssConn) readTo(size int) error {
	n, err := io.ReadFull(conn.source, conn.packet[len(conn.packet):size])
	conn.packet = conn.packet[:len(conn.packet)+n]
	return err
}

// Write encrypts the given data and writes it to the connection. Data that
// does not fit inside a single packet is split across multiple packets.
func (conn *gssConn) Write(p []byte) (int, error) {
	conn.wmu.Lock()
	defer conn.wmu.Unlock()

	if conn.writeErr != nil {
		return 0, conn.writeErr
	}

	// Wrap advances the mechanism's sequence number. Once a packet fails
	// we cannot retry it or send a later packet on this stream.
	n, err := conn.write(p)
	if err != nil {
		conn.out = nil
		conn.writeErr = err
	}
	return n, err
}

func (conn *gssConn) write(p []byte) (int, error) {
	var written, flushed int
	for written < len(p) {
		size := min(len(p)-written, conn.maxPlaintext)
		token, err := conn.gss.Wrap(p[written : written+size])
		if err != nil {
			return flushed, fmt.Errorf("GSSAPI wrap error: %w", err)
		}

		if len(token) > gssMaxPacketSize-4 {
			return flushed, fmt.Errorf("server tried to send oversize GSSAPI packet (%d > %d)", len(token), gssMaxPacketSize-4)
		}

		conn.out = binary.BigEndian.AppendUint32(conn.out, uint32(len(token)))
		conn.out = append(conn.out, token...)
		written += size

		if len(conn.out) >= gssFlushSize || written == len(p) {
			n, err := conn.Conn.Write(conn.out)
			if err != nil {
				// Count only complete frames. All but the last carry
				// maxPlaintext bytes, regardless of the token overhead.
				for sent := conn.out[:n]; len(sent) >= 4; {
					frame := 4 + int(binary.BigEndian.Uint32(sent))
					if len(sent) < frame {
						break
					}
					flushed += min(conn.maxPlaintext, written-flushed)
					sent = sent[frame:]
				}
				return flushed, err
			}

			conn.out = conn.out[:0]
			flushed = written
		}
	}

	return written, nil
}

// GSSValidateFn decides whether the given GSSAPI principal is allowed to
// connect to the given database as the given user. The returned context is
// used for the remainder of the connection.
type GSSValidateFn func(ctx context.Context, database, username, principal string) (context.Context, bool, error)

// GSSAuth authenticates clients using GSSAPI, like the PostgreSQL "gss"
// authentication method. When the connection is GSSAPI encrypted the client
// principal has already been authenticated while establishing the encryption
// and no further exchange is needed. Otherwise the client is asked to perform
// a GSSAPI authentication exchange using a context constructed by the given
// acceptor. A nil acceptor rejects clients whose connection is not GSSAPI
// encrypted.
//
// The authenticated principal is passed to validate, which decides whether
// the principal may connect as the requested user. The principal is available
// through [GSSPrincipal] for the remainder of the connection.
func GSSAuth(acceptor GSSAcceptor, validate GSSValidateFn) AuthStrategy {
	return func(ctx context.Context, writer *buffer.Writer, reader *buffer.Reader) (_ context.Context, err error) {
		params := ClientParameters(ctx)
		principal, ok := GSSPrincipal(ctx)
		if !GSSEncrypted(ctx) || !ok {
			if acceptor == nil {
				return ctx, writeAuthError(writer, fmt.Errorf("GSSAPI authentication requires a GSSAPI encrypted connection"))
			}

			principal, err = gssAuthExchange(writer, reader, acceptor)
			if err != nil {
				return ctx, writeAuthError(writer, fmt.Errorf("GSSAPI authentication failed for user %q: %w", params[ParamUsername], err))
			}

			ctx = setGSSPrincipal(ctx, principal)
		}

		ctx, valid, err := validate(ctx, params[ParamDatabase], params[ParamUsername], principal)
		if err != nil {
			return ctx, err
		}

		if !valid {
			return ctx, writeAuthError(writer, fmt.Errorf("GSSAPI authentication failed for user %q", params[ParamUsername]))
		}

		return ctx, writeAuthType(writer, authOK)
	}
}

// gssAuthExchange performs a GSSAPI authentication exchange inside the
// PostgreSQL protocol and returns the authenticated principal. Tokens sent by
// the client are carried in GSSResponse messages, tokens returned by the
// acceptor in AuthenticationGSSContinue messages.
func gssAuthExchange(writer *buffer.Writer, reader *buffer.Reader, acceptor GSSAcceptor) (string, error) {
	gss, err := acceptor.NewContext()
	if err != nil {
		return "", err
	}

	err = writeAuthType(writer, authGSS)
	if err != nil {
		return "", err
	}

	for {
		t, _, err := reader.ReadTypedMsg()
		if err != nil {
			return "", err
		}

		if t != types.ClientPassword {
			return "", fmt.Errorf("expected GSS response, got message type %q", t)
		}

		output, established, acceptErr := gss.Accept(reader.Msg)

		if len(output) > 0 {
			writer.Start(types.ServerAuth)
			writer.AddInt32(int32(authGSSContinue))
			writer.AddBytes(output)
			err = writer.End()
			if err != nil {
				return "", err
			}
		}

		if acceptErr != nil {
			return "", acceptErr
		}
		if established {
			return gss.Principal(), nil
		}
	}
}

// writeAuthError writes the given authentication failure to the client as a
// fatal error and returns it.
func writeAuthError(writer *buffer.Writer, err error) error {
	err = psqlerr.WithSeverity(psqlerr.WithCode(err, codes.InvalidAuthorizationSpecification), psqlerr.LevelFatal)
	if werr := WriteUnterminatedError(writer, err); werr != nil {
		return werr
	}

	return err
}
