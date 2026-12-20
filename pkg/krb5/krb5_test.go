package krb5

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jcmturner/gofork/encoding/asn1"
	"github.com/jcmturner/gokrb5/v8/asn1tools"
	"github.com/jcmturner/gokrb5/v8/crypto"
	"github.com/jcmturner/gokrb5/v8/gssapi"
	"github.com/jcmturner/gokrb5/v8/iana"
	"github.com/jcmturner/gokrb5/v8/iana/asnAppTag"
	"github.com/jcmturner/gokrb5/v8/iana/chksumtype"
	"github.com/jcmturner/gokrb5/v8/iana/etypeID"
	"github.com/jcmturner/gokrb5/v8/iana/flags"
	"github.com/jcmturner/gokrb5/v8/iana/keyusage"
	"github.com/jcmturner/gokrb5/v8/iana/nametype"
	"github.com/jcmturner/gokrb5/v8/keytab"
	"github.com/jcmturner/gokrb5/v8/messages"
	"github.com/jcmturner/gokrb5/v8/spnego"
	"github.com/jcmturner/gokrb5/v8/types"
	wire "github.com/jeroenrinzema/psql-wire"
	"github.com/neilotoole/slogt"
	"github.com/stretchr/testify/require"
)

const (
	testRealm   = "EXAMPLE.COM"
	testService = "postgres/localhost"
	testClient  = "alice"
)

// aesETypes lists the encryption types supported by the acceptor.
var aesETypes = map[string]int32{
	"aes128-cts-hmac-sha1-96":    etypeID.AES128_CTS_HMAC_SHA1_96,
	"aes256-cts-hmac-sha1-96":    etypeID.AES256_CTS_HMAC_SHA1_96,
	"aes128-cts-hmac-sha256-128": etypeID.AES128_CTS_HMAC_SHA256_128,
	"aes256-cts-hmac-sha384-192": etypeID.AES256_CTS_HMAC_SHA384_192,
}

// testKeytab constructs a keytab containing keys of the given service
// principal for all AES encryption types.
func testKeytab(t *testing.T, service string) *keytab.Keytab {
	t.Helper()

	kt := keytab.New()
	for _, et := range aesETypes {
		require.NoError(t, kt.AddEntry(service, testRealm, "service-password", time.Now(), 1, et))
	}

	return kt
}

// initiator acts as the client side of a Kerberos V5 security context, in
// the role of gss_init_sec_context. The KDC is skipped: tickets are issued
// directly using the service keytab.
type initiator struct {
	ticket        messages.Ticket
	sessionKey    types.EncryptionKey
	authenticator types.Authenticator
	apReq         messages.APReq
}

type initiatorOptions struct {
	etype  int32
	subkey bool
	mutual bool
	// authenticator modifies the authenticator before it is encrypted.
	authenticator func(*types.Authenticator)
}

func newInitiator(t *testing.T, kt *keytab.Keytab, service string, options initiatorOptions) *initiator {
	t.Helper()

	cname := types.NewPrincipalName(nametype.KRB_NT_PRINCIPAL, testClient)
	sname := types.NewPrincipalName(nametype.KRB_NT_SRV_INST, service)
	ticket, sessionKey := newTicket(t, kt, cname, sname, options.etype)

	authenticator, err := types.NewAuthenticator(testRealm, cname)
	require.NoError(t, err)

	gssFlags := uint32(gssapi.ContextFlagReplay | gssapi.ContextFlagSequence | gssapi.ContextFlagConf | gssapi.ContextFlagInteg)
	if options.mutual {
		gssFlags |= gssapi.ContextFlagMutual
	}

	checksum := make([]byte, 24)
	binary.LittleEndian.PutUint32(checksum[0:4], 16)
	binary.LittleEndian.PutUint32(checksum[20:24], gssFlags)
	authenticator.Cksum = types.Checksum{CksumType: chksumtype.GSSAPI, Checksum: checksum}

	if options.subkey {
		authenticator.SubKey = randomKey(t, options.etype)
	}

	if options.authenticator != nil {
		options.authenticator(&authenticator)
	}

	apReq, err := messages.NewAPReq(ticket, sessionKey, authenticator)
	require.NoError(t, err)
	if options.mutual {
		types.SetFlag(&apReq.APOptions, flags.APOptionMutualRequired)
	}

	return &initiator{
		ticket:        ticket,
		sessionKey:    sessionKey,
		authenticator: authenticator,
		apReq:         apReq,
	}
}

// randomKey generates a random key of the given encryption type. The key
// size is not taken from gokrb5, which reports 24 bytes for
// aes256-cts-hmac-sha384-192 while RFC 8009 specifies 32 bytes.
func randomKey(t *testing.T, etype int32) types.EncryptionKey {
	t.Helper()

	size := 32
	switch etype {
	case etypeID.AES128_CTS_HMAC_SHA1_96, etypeID.AES128_CTS_HMAC_SHA256_128, etypeID.RC4_HMAC:
		size = 16
	}

	key := types.EncryptionKey{KeyType: etype, KeyValue: make([]byte, size)}
	_, err := rand.Read(key.KeyValue)
	require.NoError(t, err)
	return key
}

// newTicket issues a service ticket for the given client, encrypted using the
// key of the service inside the given keytab, as a KDC would.
func newTicket(t *testing.T, kt *keytab.Keytab, cname, sname types.PrincipalName, etype int32) (messages.Ticket, types.EncryptionKey) {
	t.Helper()

	now := time.Now().UTC()
	sessionKey := randomKey(t, etype)
	encPart, err := asn1.Marshal(messages.EncTicketPart{
		Flags:     types.NewKrbFlags(),
		Key:       sessionKey,
		CRealm:    testRealm,
		CName:     cname,
		AuthTime:  now,
		StartTime: now,
		EndTime:   now.Add(time.Hour),
		RenewTill: now.Add(time.Hour),
	})
	require.NoError(t, err)

	serviceKey, kvno, err := kt.GetEncryptionKey(sname, testRealm, 0, etype)
	require.NoError(t, err)

	encrypted, err := crypto.GetEncryptedData(asn1tools.AddASNAppTag(encPart, asnAppTag.EncTicketPart), serviceKey, keyusage.KDC_REP_TICKET, kvno)
	require.NoError(t, err)

	return messages.Ticket{
		TktVNO:  iana.PVNO,
		Realm:   testRealm,
		SName:   sname,
		EncPart: encrypted,
	}, sessionKey
}

// token returns the initial context token containing the AP-REQ.
func (init *initiator) token(t *testing.T) []byte {
	t.Helper()

	apReq, err := init.apReq.Marshal()
	require.NoError(t, err)

	mech, err := asn1.Marshal(gssapi.OIDKRB5.OID())
	require.NoError(t, err)

	token := append(mech, 0x01, 0x00)
	token = append(token, apReq...)
	return asn1tools.AddASNAppTag(token, 0)
}

// establish verifies the AP-REP returned by the acceptor, if any, and returns
// the initiator security context.
func (init *initiator) establish(t *testing.T, output []byte) *secContext {
	t.Helper()

	key := init.sessionKey
	if len(init.authenticator.SubKey.KeyValue) > 0 {
		key = init.authenticator.SubKey
	}

	et, err := crypto.GetEtype(key.KeyType)
	require.NoError(t, err)

	ctx := &secContext{
		initiator:   true,
		established: true,
		key:         key,
		etype:       et,
		sendSeq:     uint64(uint32(init.authenticator.SeqNumber)),
		recvSeq:     uint64(uint32(init.authenticator.SeqNumber)),
	}

	if output == nil {
		return ctx
	}

	var token spnego.KRB5Token
	require.NoError(t, token.Unmarshal(output))
	require.True(t, token.IsAPRep())

	plaintext, err := crypto.DecryptEncPart(token.APRep.EncPart, init.sessionKey, keyusage.AP_REP_ENCPART)
	require.NoError(t, err)

	var encPart messages.EncAPRepPart
	require.NoError(t, encPart.Unmarshal(plaintext))
	// Kerberos timestamps have a precision of seconds, cusec carries the
	// microseconds.
	require.True(t, encPart.CTime.Equal(init.authenticator.CTime.Truncate(time.Second)))
	require.Equal(t, init.authenticator.Cusec, encPart.Cusec)
	require.Empty(t, encPart.Subkey.KeyValue)
	require.NotZero(t, encPart.SequenceNumber)

	ctx.recvSeq = uint64(encPart.SequenceNumber)
	return ctx
}

// acceptContext establishes a security context between a new initiator and
// the given acceptor.
func acceptContext(t *testing.T, acceptor *Acceptor, options initiatorOptions) (client, server *secContext) {
	t.Helper()

	init := newInitiator(t, acceptor.keytab, testService, options)
	gss, err := acceptor.NewContext()
	require.NoError(t, err)

	output, established, err := gss.Accept(init.token(t))
	require.NoError(t, err)
	require.True(t, established)
	require.Equal(t, options.mutual, output != nil)
	require.Equal(t, testClient+"@"+testRealm, gss.Principal())

	return init.establish(t, output), gss.(*secContext)
}

func TestSecurityContext(t *testing.T) {
	t.Parallel()

	acceptor := NewAcceptor(testKeytab(t, testService))
	for name, et := range aesETypes {
		for _, subkey := range []bool{false, true} {
			for _, mutual := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s subkey=%t mutual=%t", name, subkey, mutual), func(t *testing.T) {
					t.Parallel()

					client, server := acceptContext(t, acceptor, initiatorOptions{etype: et, subkey: subkey, mutual: mutual})

					for _, message := range []string{"", "hello", strings.Repeat("x", 9000)} {
						token, err := client.Wrap([]byte(message))
						require.NoError(t, err)

						plaintext, err := server.Unwrap(token)
						require.NoError(t, err)
						require.Equal(t, message, string(plaintext))

						token, err = server.Wrap([]byte(message))
						require.NoError(t, err)

						plaintext, err = client.Unwrap(token)
						require.NoError(t, err)
						require.Equal(t, message, string(plaintext))
					}
				})
			}
		}
	}
}

func TestWrapSizeLimit(t *testing.T) {
	t.Parallel()

	acceptor := NewAcceptor(testKeytab(t, testService))
	for name, et := range aesETypes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, server := acceptContext(t, acceptor, initiatorOptions{etype: et, mutual: true})
			limit := server.WrapSizeLimit(16380)
			token, err := server.Wrap(make([]byte, limit))
			require.NoError(t, err)
			require.Equal(t, 16380, len(token))
		})
	}
}

func TestUnwrapRotatedToken(t *testing.T) {
	t.Parallel()

	// RFC 4121 section 4.2.5: senders may rotate the encrypted data, which
	// Microsoft implementations do by 28 bytes.
	acceptor := NewAcceptor(testKeytab(t, testService))
	client, server := acceptContext(t, acceptor, initiatorOptions{etype: etypeID.AES256_CTS_HMAC_SHA1_96, subkey: true, mutual: true})

	token, err := client.Wrap([]byte("rotated"))
	require.NoError(t, err)

	const rrc = 28
	ciphertext := token[16:]
	rotated := append(append([]byte{}, ciphertext[len(ciphertext)-rrc:]...), ciphertext[:len(ciphertext)-rrc]...)
	binary.BigEndian.PutUint16(token[6:8], rrc)
	copy(token[16:], rotated)

	plaintext, err := server.Unwrap(token)
	require.NoError(t, err)
	require.Equal(t, "rotated", string(plaintext))
}

func TestUnwrapReservedFlags(t *testing.T) {
	t.Parallel()

	acceptor := NewAcceptor(testKeytab(t, testService))
	client, server := acceptContext(t, acceptor, initiatorOptions{etype: etypeID.AES256_CTS_HMAC_SHA1_96, mutual: true})
	// Simulate a sender that defines a new flag in both copies of the header.
	header := make([]byte, wrapHeaderSize)
	copy(header, wrapTokenID[:])
	header[2] = flagSealed | 0x80
	header[3] = 0xff
	binary.BigEndian.PutUint64(header[8:], client.sendSeq)
	message := append([]byte("hello"), header...)
	_, ciphertext, err := client.etype.EncryptMessage(client.key.KeyValue, message, keyusage.GSSAPI_INITIATOR_SEAL)
	require.NoError(t, err)
	plaintext, err := server.Unwrap(append(header, ciphertext...))
	require.NoError(t, err)
	require.Equal(t, "hello", string(plaintext))
}

func TestUnwrapRejectsTokens(t *testing.T) {
	t.Parallel()

	acceptor := NewAcceptor(testKeytab(t, testService))
	tests := map[string]struct {
		token func(t *testing.T, client, server *secContext) []byte
		err   string
	}{
		"replayed token": {
			token: func(t *testing.T, client, server *secContext) []byte {
				token, err := client.Wrap([]byte("first"))
				require.NoError(t, err)
				_, err = server.Unwrap(append([]byte{}, token...))
				require.NoError(t, err)
				return token
			},
			err: "unexpected wrap token sequence number",
		},
		"reordered token": {
			token: func(t *testing.T, client, server *secContext) []byte {
				_, err := client.Wrap([]byte("first"))
				require.NoError(t, err)
				token, err := client.Wrap([]byte("second"))
				require.NoError(t, err)
				return token
			},
			err: "unexpected wrap token sequence number",
		},
		"reflected token": {
			token: func(t *testing.T, client, server *secContext) []byte {
				server.sendSeq = server.recvSeq
				token, err := server.Wrap([]byte("reflected"))
				require.NoError(t, err)
				return token
			},
			err: "unexpected wrap token flags",
		},
		"unsealed token": {
			token: func(t *testing.T, client, server *secContext) []byte {
				token, err := client.Wrap([]byte("unsealed"))
				require.NoError(t, err)
				token[2] &^= flagSealed
				return token
			},
			err: "not protected with confidentiality",
		},
		"tampered ciphertext": {
			token: func(t *testing.T, client, server *secContext) []byte {
				token, err := client.Wrap([]byte("tampered"))
				require.NoError(t, err)
				token[len(token)-20] ^= 0x01
				return token
			},
			err: "integrity verification failed",
		},
		"tampered header": {
			token: func(t *testing.T, client, server *secContext) []byte {
				token, err := client.Wrap([]byte("tampered"))
				require.NoError(t, err)
				token[8] ^= 0x01
				server.recvSeq ^= 1 << 56
				return token
			},
			err: "does not match its encrypted copy",
		},
		"truncated token": {
			token: func(t *testing.T, client, server *secContext) []byte {
				token, err := client.Wrap([]byte("truncated"))
				require.NoError(t, err)
				return token[:30]
			},
			err: "too short",
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			client, server := acceptContext(t, acceptor, initiatorOptions{etype: etypeID.AES256_CTS_HMAC_SHA1_96, subkey: true, mutual: true})
			_, err := server.Unwrap(test.token(t, client, server))
			require.ErrorContains(t, err, test.err)
		})
	}
}

func TestAcceptRejectsTokens(t *testing.T) {
	t.Parallel()

	kt := testKeytab(t, testService)
	options := initiatorOptions{etype: etypeID.AES256_CTS_HMAC_SHA1_96, subkey: true, mutual: true}

	accept := func(t *testing.T, acceptor *Acceptor, token []byte) error {
		t.Helper()

		gss, err := acceptor.NewContext()
		require.NoError(t, err)
		_, _, err = gss.Accept(token)
		return err
	}

	t.Run("replayed authenticator", func(t *testing.T) {
		t.Parallel()

		acceptor := NewAcceptor(kt)
		token := newInitiator(t, kt, testService, options).token(t)
		require.NoError(t, accept(t, acceptor, token))
		require.ErrorContains(t, accept(t, acceptor, token), "replay")
	})

	t.Run("distinct authenticators with the same timestamp", func(t *testing.T) {
		t.Parallel()

		// Clients in different processes may generate authenticators at the
		// same microsecond, which are not replays.
		ctime := time.Now().UTC().Truncate(time.Second)
		sameTime := options
		sameTime.authenticator = func(authenticator *types.Authenticator) {
			authenticator.CTime = ctime
			authenticator.Cusec = 42
		}

		acceptor := NewAcceptor(kt)
		require.NoError(t, accept(t, acceptor, newInitiator(t, kt, testService, sameTime).token(t)))
		require.NoError(t, accept(t, acceptor, newInitiator(t, kt, testService, sameTime).token(t)))
	})

	t.Run("authenticator client realm differs from ticket", func(t *testing.T) {
		t.Parallel()

		spoofed := options
		spoofed.authenticator = func(authenticator *types.Authenticator) {
			authenticator.CRealm = "OTHER.COM"
		}

		token := newInitiator(t, kt, testService, spoofed).token(t)
		require.ErrorContains(t, accept(t, NewAcceptor(kt), token), "authenticator realm does not match")
	})

	t.Run("realm-qualified service principal", func(t *testing.T) {
		t.Parallel()

		both := testKeytab(t, testService)
		require.NoError(t, both.AddEntry(testService, "OTHER.COM", "other-password", time.Now(), 1, options.etype))
		token := newInitiator(t, both, testService, options).token(t)
		require.NoError(t, accept(t, NewAcceptor(both, ServicePrincipal(testService+"@"+testRealm)), token))
		require.ErrorContains(t, accept(t, NewAcceptor(both, ServicePrincipal(testService+"@OTHER.COM")), token), "unexpected service realm")
	})

	t.Run("missing GSSAPI checksum", func(t *testing.T) {
		t.Parallel()

		bad := options
		bad.authenticator = func(authenticator *types.Authenticator) {
			authenticator.Cksum = types.Checksum{}
		}
		token := newInitiator(t, kt, testService, bad).token(t)
		require.ErrorContains(t, accept(t, NewAcceptor(kt), token), "GSSAPI checksum")
	})

	t.Run("unknown service key", func(t *testing.T) {
		t.Parallel()

		other := testKeytab(t, "postgres/other")
		token := newInitiator(t, other, "postgres/other", options).token(t)
		require.ErrorContains(t, accept(t, NewAcceptor(kt), token), "matching key not found in keytab")
	})

	t.Run("unexpected service principal", func(t *testing.T) {
		t.Parallel()

		both := testKeytab(t, testService)
		both.Entries = append(both.Entries, testKeytab(t, "postgres/other").Entries...)
		acceptor := NewAcceptor(both, ServicePrincipal(testService))

		require.NoError(t, accept(t, acceptor, newInitiator(t, both, testService, options).token(t)))
		require.ErrorContains(t, accept(t, acceptor, newInitiator(t, both, "postgres/other", options).token(t)), "unexpected service principal")
	})

	t.Run("unsupported encryption type", func(t *testing.T) {
		t.Parallel()

		rc4 := keytab.New()
		require.NoError(t, rc4.AddEntry(testService, testRealm, "service-password", time.Now(), 1, etypeID.RC4_HMAC))
		token := newInitiator(t, rc4, testService, initiatorOptions{etype: etypeID.RC4_HMAC, mutual: true}).token(t)
		require.ErrorContains(t, accept(t, NewAcceptor(rc4), token), "unsupported encryption type 23")
	})

	t.Run("invalid token", func(t *testing.T) {
		t.Parallel()

		require.ErrorContains(t, accept(t, NewAcceptor(kt), []byte("invalid")), "invalid Kerberos V5 mechanism token")
	})
}

// gssClientConn is the client side of a GSSAPI encrypted PostgreSQL
// connection.
type gssClientConn struct {
	net.Conn
	gss       *secContext
	plaintext []byte
}

func (conn *gssClientConn) Read(p []byte) (int, error) {
	for len(conn.plaintext) == 0 {
		packet, err := readPacket(conn.Conn)
		if err != nil {
			return 0, err
		}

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
	limit := conn.gss.WrapSizeLimit(16380)
	for written := 0; written < len(p); {
		size := min(len(p)-written, limit)
		token, err := conn.gss.Wrap(p[written : written+size])
		if err != nil {
			return written, err
		}

		err = writePacket(conn.Conn, token)
		if err != nil {
			return written, err
		}

		written += size
	}

	return len(p), nil
}

func writePacket(conn io.Writer, token []byte) error {
	_, err := conn.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(token))), token...))
	return err
}

func readPacket(conn io.Reader) ([]byte, error) {
	var header [4]byte
	_, err := io.ReadFull(conn, header[:])
	if err != nil {
		return nil, err
	}

	packet := make([]byte, binary.BigEndian.Uint32(header[:]))
	_, err = io.ReadFull(conn, packet)
	return packet, err
}

// dialGSSEnc opens a GSSAPI encrypted connection to the given address.
func dialGSSEnc(ctx context.Context, t *testing.T, kt *keytab.Keytab, network, address string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}

	t.Cleanup(func() { _ = conn.Close() })
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return nil, err
		}
		defer conn.SetDeadline(time.Time{}) //nolint:errcheck
	}

	request := binary.BigEndian.AppendUint32(nil, 8)
	request = binary.BigEndian.AppendUint32(request, 80877104) // GSSENCRequest
	_, err = conn.Write(request)
	if err != nil {
		return nil, err
	}

	response := make([]byte, 1)
	_, err = io.ReadFull(conn, response)
	if err != nil {
		return nil, err
	}

	if response[0] != 'G' {
		return nil, fmt.Errorf("GSSAPI encryption declined: %q", response)
	}

	init := newInitiator(t, kt, testService, initiatorOptions{etype: etypeID.AES256_CTS_HMAC_SHA1_96, subkey: true, mutual: true})
	err = writePacket(conn, init.token(t))
	if err != nil {
		return nil, err
	}

	output, err := readPacket(conn)
	if err != nil {
		return nil, err
	}

	return &gssClientConn{Conn: conn, gss: init.establish(t, output)}, nil
}

// TestGSSEncryptedConnection connects pgx through a GSSAPI encrypted
// connection established using the Kerberos V5 mechanism.
func TestGSSEncryptedConnection(t *testing.T) {
	// pgx consults the user's service file even with an explicit host and port.
	t.Setenv("PGSERVICE", "")

	kt := testKeytab(t, testService)
	acceptor := NewAcceptor(kt, ServicePrincipal(testService))

	handler := func(ctx context.Context, query wire.Query) (wire.PreparedStatements, error) {
		columns := wire.Columns{
			{Name: "principal", Oid: pgtype.TextOID},
			{Name: "encrypted", Oid: pgtype.BoolOID},
			{Name: "query", Oid: pgtype.TextOID},
		}

		statement := wire.NewStatement(func(ctx context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
			principal, _ := wire.GSSPrincipal(ctx)
			err := writer.Row([]any{principal, wire.GSSEncrypted(ctx), query.Query})
			if err != nil {
				return err
			}

			return writer.Complete("SELECT 1")
		}, wire.WithColumns(columns))

		return wire.Prepared(statement), nil
	}

	validate := func(ctx context.Context, database, username, principal string) (context.Context, bool, error) {
		return ctx, principal == username+"@"+testRealm, nil
	}

	server, err := wire.NewServer(handler,
		wire.Logger(slogt.New(t)),
		wire.GSSEncryption(acceptor),
		wire.SessionAuthStrategy(wire.GSSAuth(nil, validate)),
	)
	require.NoError(t, err)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, server.Close())
		server.Wait()
	})
	go server.Serve(listener) //nolint:errcheck

	config, err := pgx.ParseConfig(fmt.Sprintf("postgres://%s@%s/postgres?sslmode=disable", testClient, listener.Addr()))
	require.NoError(t, err)
	config.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		return dialGSSEnc(ctx, t, kt, network, address)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := pgx.ConnectConfig(ctx, config)
	require.NoError(t, err)
	defer conn.Close(ctx) //nolint:errcheck

	// The query and the result are larger than a single GSSAPI packet.
	query := "SELECT '" + strings.Repeat("x", 40000) + "'"
	var principal, echo string
	var encrypted bool
	err = conn.QueryRow(ctx, query).Scan(&principal, &encrypted, &echo)
	require.NoError(t, err)
	require.Equal(t, testClient+"@"+testRealm, principal)
	require.True(t, encrypted)
	require.Equal(t, query, echo)
}
