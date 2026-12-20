package wire

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jeroenrinzema/psql-wire/pkg/buffer"
	"github.com/jeroenrinzema/psql-wire/pkg/types"
)

type contextKey string

const sessionKey contextKey = "pgsession"

// GetSession retrieves the session from the context.
// The first return value is the session object, which can be used to access all session data.
// The second return value indicates whether the session was found in the context.
func GetSession(ctx context.Context) (*Session, bool) {
	session, ok := ctx.Value(sessionKey).(*Session)
	return session, ok
}

// GetAttribute retrieves a custom attribute from the session by key.
// The first return value is the attribute value, which will be nil if the attribute doesn't exist.
// The second return value indicates whether the attribute was found.
//
// Example:
//
//	tenantID, ok := wire.GetAttribute(ctx, "tenant_id")
//	if ok {
//	    // Use tenantID
//	}
func GetAttribute(ctx context.Context, key string) (interface{}, bool) {
	session, ok := GetSession(ctx)
	if !ok {
		return nil, false
	}

	value, exists := session.Attributes[key]
	return value, exists
}

// SetAttribute sets a custom attribute in the session.
// The key is the attribute name, and value can be any type.
// Returns true if the attribute was set successfully, false if the session wasn't found.
//
// Example:
//
//	wire.SetAttribute(ctx, "tenant_id", "tenant-123")
func SetAttribute(ctx context.Context, key string, value interface{}) bool {
	session, ok := GetSession(ctx)
	if !ok {
		return false
	}

	session.Attributes[key] = value
	return true
}

// ListenAndServe opens a new Postgres server using the given address and
// default configurations. The given handler function is used to handle simple
// queries. This method should be used to construct a simple Postgres server for
// testing purposes or simple use cases.
func ListenAndServe(address string, handler ParseFn) error {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))

	server, err := NewServer(handler, Logger(logger))
	if err != nil {
		return err
	}

	return server.ListenAndServe(address)
}

// NewServer constructs a new Postgres server using the given address and server options.
func NewServer(parse ParseFn, options ...OptionFn) (*Server, error) {
	srv := &Server{
		parse:           parse,
		logger:          slog.Default(),
		closer:          make(chan struct{}),
		ClientAuth:      tls.NoClientCert,
		Statements:      DefaultStatementCacheFn,
		Portals:         DefaultPortalCacheFn,
		Session:         func(ctx context.Context) (context.Context, error) { return ctx, nil },
		ShutdownTimeout: 1 * time.Second,
	}

	for _, option := range options {
		err := option(srv)
		if err != nil {
			return nil, fmt.Errorf("unexpected error while attempting to configure a new server: %w", err)
		}
	}

	return srv, nil
}

// Server contains options for listening to an address.
type Server struct {
	closing atomic.Bool
	// Used to make reading closing and calling wg.Add be a single atomic operation.
	closingMu sync.RWMutex
	// This WaitGroup tracks the number of connections that are actively
	// serving a request. Idle connections are not counted. This is used during
	// Shutdown and Close to wait for outstanding requests to finish.
	//
	// Additionally it also waits for the Serve loop to stop listening for new
	// connections.
	wg sync.WaitGroup
	// Tracks total number of connection-serving goroutines, so tests can wait
	// for them to exit before the test's `t` becomes invalid.
	//
	// Additionally it also waits for the Go routine
	connWg           sync.WaitGroup
	logger           *slog.Logger
	Auth             AuthStrategy
	BackendKeyData   BackendKeyDataFunc
	CancelRequest    CancelRequestFn
	BufferedMsgSize  int
	Parameters       Parameters
	TLSConfig        *tls.Config
	ClientAuth       tls.ClientAuthType
	WrapConn         WrapConnFn
	GSSAcceptor      GSSAcceptor
	parse            ParseFn
	Session          SessionHandler
	Statements       func() StatementCache
	Portals          func() PortalCache
	CloseConn        CloseFn
	TerminateConn    CloseFn
	FlushConn        FlushFn
	SyncConn         SyncFn
	ParallelPipeline ParallelPipelineConfig
	ErrorSanitizer   func(error) error
	TxStatus         TxStatusFn
	Version          string
	ShutdownTimeout  time.Duration
	typeExtension    func(*pgtype.Map)
	closer           chan struct{}
}

// ListenAndServe opens a new Postgres server on the preconfigured address and
// starts accepting and serving incoming client connections.
func (srv *Server) ListenAndServe(address string) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}

	return srv.Serve(listener)
}

// Serve accepts and serves incoming Postgres client connections using the
// preconfigured configurations. The given listener will be closed once the
// server is gracefully closed.
func (srv *Server) Serve(listener net.Listener) error {
	srv.closingMu.RLock()
	if srv.closing.Load() {
		// Don't start serving if we're already shutting down or shut down.
		srv.closingMu.RUnlock()
		return nil
	}
	srv.wg.Add(1)
	srv.closingMu.RUnlock()

	defer srv.wg.Done()

	srv.logger.Info("serving incoming connections", slog.String("addr", listener.Addr().String()))
	srv.wg.Go(func() {
		<-srv.closer

		srv.logger.Info("closing server")

		err := listener.Close()
		if err != nil {
			srv.logger.Error("unexpected error while attempting to close the net listener", "err", err)
		}
	})

	for {
		conn, err := listener.Accept()
		if errors.Is(err, net.ErrClosed) {
			return nil
		}

		if err != nil {
			return err
		}

		// If shutdown has started, close the connection immediately
		if srv.closing.Load() {
			_ = conn.Close()
			continue
		}

		srv.connWg.Go(func() {
			ctx := context.Background()
			err = srv.serve(ctx, conn)
			if err != nil {
				if srv.isNormalConnectionClosure(err) {
					srv.logger.Debug("client connection closed", "err", err)
				} else {
					srv.logger.Error("an unexpected error got returned while serving a client connection", "err", err)
				}
			}
		})
	}
}

// newTypeMap creates a fresh pgtype.Map with any configured type extensions applied.
func (srv *Server) newTypeMap() *pgtype.Map {
	m := pgtype.NewMap()
	if srv.typeExtension != nil {
		srv.typeExtension(m)
	}
	return m
}

func (srv *Server) serve(ctx context.Context, conn net.Conn) error {
	// Create a per-connection pgx Map to avoid concurrent map writes
	// Each connection gets its own type map instance to prevent race conditions
	// when multiple goroutines access the same map concurrently during query execution
	ctx = setTypeInfo(ctx, srv.newTypeMap())
	ctx = setRemoteAddress(ctx, conn.RemoteAddr())
	defer conn.Close() //nolint:errcheck

	srv.logger.Debug("serving a new client connection")

	conn, version, reader, err := srv.Handshake(conn)
	if err != nil {
		return err
	}

	if version == types.VersionCancel {
		return conn.Close()
	}

	if tlsConn, ok := conn.(*tls.Conn); ok {
		state := tlsConn.ConnectionState()
		ctx = setTLSConnectionState(ctx, &state)
	}

	ctx = setGSSConnInfo(ctx, conn)

	if srv.WrapConn != nil {
		conn, err = srv.WrapConn(ctx, conn)
		if err != nil {
			return err
		}
		if conn == nil {
			return errors.New("WrapConn returned a nil connection")
		}
		// The terminate handler and this function both close the
		// connection; the wrapped connection is closed only once.
		conn = &closeOnceConn{Conn: conn}
		defer conn.Close() //nolint:errcheck
	}

	srv.logger.Debug("handshake successful, validating authentication")

	writer := buffer.NewWriter(srv.logger, conn)
	writer.ErrorSanitizer = srv.ErrorSanitizer

	// A differing major protocol version cannot be negotiated down, so reject
	// it before consuming the rest of the startup packet. Only the minor
	// version is negotiable (handled below).
	err = srv.checkProtocolVersion(writer, version)
	if err != nil {
		return err
	}

	ctx, unrecognizedOptions, err := srv.readClientParameters(ctx, reader)
	if err != nil {
		return err
	}

	// A NegotiateProtocolVersion message must be sent (when applicable) after
	// the startup packet has been consumed but before the authentication
	// request, matching the message ordering used by the PostgreSQL backend.
	err = srv.writeProtocolVersionNegotiation(writer, version, unrecognizedOptions)
	if err != nil {
		return err
	}

	ctx, err = srv.handleAuth(ctx, reader, writer)
	if err != nil {
		return err
	}

	// Send BackendKeyData if a BackendKeyDataFunc is configured
	if srv.BackendKeyData != nil {
		srv.logger.Debug("sending backend key data")
		processID, secretKey := srv.BackendKeyData(ctx)
		err = writeBackendKeyData(writer, processID, secretKey)
		if err != nil {
			return err
		}
	}

	srv.logger.Debug("connection authenticated, writing server parameters")

	ctx, err = srv.writeParameters(ctx, writer, srv.Parameters)
	if err != nil {
		return err
	}

	ctx, err = srv.Session(ctx)
	if err != nil {
		return err
	}

	if srv.CloseConn != nil {
		defer func() {
			if err := srv.CloseConn(ctx); err != nil {
				srv.logger.Error("unexpected error while attempting to close connection", "err", err)
			}
		}()
	}

	session := &Session{
		Server:           srv,
		Statements:       srv.Statements(),
		Portals:          srv.Portals(),
		Attributes:       make(map[string]interface{}),
		ParallelPipeline: srv.ParallelPipeline,
	}

	if srv.ParallelPipeline.Enabled {
		session.ResponseQueue = NewResponseQueue()
	}

	ctx = context.WithValue(ctx, sessionKey, session)

	return session.consumeCommands(ctx, conn, reader, writer)
}

// closeOnceConn closes the embedded connection at most once and returns the
// result of that close to every caller.
type closeOnceConn struct {
	net.Conn
	once sync.Once
	err  error
}

func (c *closeOnceConn) Close() error {
	c.once.Do(func() { c.err = c.Conn.Close() })
	return c.err
}

// Close gracefully closes the underlaying Postgres server.
func (srv *Server) Close() error {
	srv.closingMu.Lock()
	if !srv.closing.CompareAndSwap(false, true) {
		srv.closingMu.Unlock()
		srv.wg.Wait()
		return nil
	}
	srv.closingMu.Unlock()

	close(srv.closer)
	srv.wg.Wait()
	return nil
}

// Shutdown gracefully shuts down the server with context and timeout support.
// It stops accepting new connections and waits for active connections to finish
// within the shorter of the context deadline or the server's configured ShutdownTimeout.
// If the context has no deadline, the server's ShutdownTimeout is used.
func (srv *Server) Shutdown(ctx context.Context) error {
	// Check if already shutting down or shut down
	srv.closingMu.Lock()
	if !srv.closing.CompareAndSwap(false, true) {
		// If already closing, just wait for existing shutdown to complete
		srv.closingMu.Unlock()
		srv.wg.Wait()
		return nil
	}
	srv.closingMu.Unlock()

	// Use the shorter of context deadline or server timeout
	var shutdownCtx context.Context
	var cancel context.CancelFunc

	timeout := srv.ShutdownTimeout
	// Add our own timeout on top of the provided context. The earliest
	// deadline will win.
	if timeout == 0 {
		// Zero timeout means wait indefinitely
		shutdownCtx, cancel = context.WithCancel(ctx)
	} else {
		shutdownCtx, cancel = context.WithTimeout(ctx, timeout)
	}
	defer cancel()

	srv.logger.Info("starting graceful shutdown")

	// Close the closer channel (we're the first/only one to get here)
	close(srv.closer)

	// Wait for active connections to finish or timeout
	done := make(chan struct{})
	go func() {
		srv.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		srv.logger.Info("graceful shutdown completed")
		return nil
	case <-shutdownCtx.Done():
		srv.logger.Warn("graceful shutdown timed out, some connections may be forcefully closed")
		return shutdownCtx.Err()
	}
}

// Wait blocks until all connection-serving goroutines have finished. This is
// intended to be called at the end of a test, so no go-routines are lingering.
// This can block indefinitely if not all clients have disconnected.
func (srv *Server) Wait() {
	srv.connWg.Wait()
}

// isNormalConnectionClosure checks if an error represents a normal client connection closure
// that shouldn't be logged as an error.
func (srv *Server) isNormalConnectionClosure(err error) bool {
	// Check for conn closed or conn termination normally
	if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		return true
	}

	// Check for syscall errors that indicate normal connection closure
	var errno syscall.Errno
	if errors.As(err, &errno) {
		switch errno {
		case syscall.EPIPE, syscall.ECONNRESET:
			return true
		}
	}

	return false
}
