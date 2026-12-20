// Package krb5 implements a GSSAPI acceptor for the Kerberos V5 mechanism
// (RFC 4121) which can be used to accept GSSAPI encrypted and authenticated
// PostgreSQL connections. Clients are authenticated using the service keys
// stored inside a keytab.
//
//	kt, err := keytab.Load("/etc/postgres.keytab")
//	if err != nil {
//		return err
//	}
//
//	acceptor := krb5.NewAcceptor(kt)
//	server, err := wire.NewServer(handler,
//		wire.GSSEncryption(acceptor),
//		wire.SessionAuthStrategy(wire.GSSAuth(acceptor, validate)),
//	)
//
// Only the AES encryption types (RFC 3962 and RFC 8009) are supported.
package krb5

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"time"

	"github.com/jcmturner/gofork/encoding/asn1"
	"github.com/jcmturner/gokrb5/v8/asn1tools"
	"github.com/jcmturner/gokrb5/v8/crypto"
	"github.com/jcmturner/gokrb5/v8/crypto/etype"
	"github.com/jcmturner/gokrb5/v8/gssapi"
	"github.com/jcmturner/gokrb5/v8/iana"
	"github.com/jcmturner/gokrb5/v8/iana/asnAppTag"
	"github.com/jcmturner/gokrb5/v8/iana/chksumtype"
	"github.com/jcmturner/gokrb5/v8/iana/etypeID"
	"github.com/jcmturner/gokrb5/v8/iana/flags"
	"github.com/jcmturner/gokrb5/v8/iana/keyusage"
	"github.com/jcmturner/gokrb5/v8/iana/msgtype"
	"github.com/jcmturner/gokrb5/v8/keytab"
	"github.com/jcmturner/gokrb5/v8/messages"
	"github.com/jcmturner/gokrb5/v8/spnego"
	"github.com/jcmturner/gokrb5/v8/types"
	wire "github.com/jeroenrinzema/psql-wire"
)

// Option configures an [Acceptor].
type Option func(*Acceptor)

// ServicePrincipal restricts the acceptor to tickets issued for the given
// service principal, such as "postgres/db.example.com@EXAMPLE.COM". If the
// realm is omitted, the name matches in any realm in the keytab. By default
// tickets for any service principal inside the keytab are accepted.
func ServicePrincipal(name string) Option {
	return func(acceptor *Acceptor) {
		principal, realm := types.ParseSPNString(name)
		acceptor.principal = &principal
		acceptor.realm = realm
	}
}

// MaxClockSkew sets the maximum accepted clock skew between the client and
// the server. Defaults to five minutes.
func MaxClockSkew(skew time.Duration) Option {
	return func(acceptor *Acceptor) {
		acceptor.clockSkew = skew
	}
}

// Acceptor accepts Kerberos V5 GSSAPI security contexts initiated by clients.
// It implements [wire.GSSAcceptor].
type Acceptor struct {
	keytab    *keytab.Keytab
	principal *types.PrincipalName
	realm     string
	clockSkew time.Duration
	replays   replayCache
}

// NewAcceptor constructs a new acceptor authenticating clients using the
// service keys stored inside the given keytab.
func NewAcceptor(kt *keytab.Keytab, options ...Option) *Acceptor {
	acceptor := &Acceptor{
		keytab:    kt,
		clockSkew: 5 * time.Minute,
	}

	for _, option := range options {
		option(acceptor)
	}

	return acceptor
}

// NewContext constructs a new security context for a single connection.
func (acceptor *Acceptor) NewContext() (wire.GSSContext, error) {
	if acceptor == nil || acceptor.keytab == nil {
		return nil, errors.New("a Kerberos acceptor requires a keytab")
	}
	return &secContext{acceptor: acceptor}, nil
}

// replayCache remembers the authenticators accepted while they are within the
// accepted clock skew. Like the MIT Kerberos replay cache, authenticators are
// identified by a hash of their ciphertext: distinct authenticators carrying
// the same timestamp are not mistaken for replays.
type replayCache struct {
	mu        sync.Mutex
	entries   map[[sha256.Size]byte]time.Time // expiry of each entry
	lastSweep time.Time
}

// replayed records the given authenticator and reports whether it has been
// recorded before.
func (cache *replayCache) replayed(authenticator types.EncryptedData, now time.Time, ttl time.Duration) bool {
	key := sha256.Sum256(authenticator.Cipher)

	cache.mu.Lock()
	defer cache.mu.Unlock()

	if cache.entries == nil {
		cache.entries = make(map[[sha256.Size]byte]time.Time)
	}

	if now.Sub(cache.lastSweep) > ttl {
		for key, expiry := range cache.entries {
			if now.After(expiry) {
				delete(cache.entries, key)
			}
		}

		cache.lastSweep = now
	}

	if expiry, ok := cache.entries[key]; ok && !now.After(expiry) {
		return true
	}

	cache.entries[key] = now.Add(ttl)
	return false
}

// RFC 4121 wrap token constants.
const (
	wrapHeaderSize = 16

	flagSentByAcceptor = 0x01
	flagSealed         = 0x02
	flagAcceptorSubkey = 0x04
)

// wrapTokenID identifies a RFC 4121 wrap token.
var wrapTokenID = [2]byte{0x05, 0x04}

// tokenIDAPRep identifies an AP-REP inside a Kerberos V5 mechanism token.
var tokenIDAPRep = [2]byte{0x02, 0x00}

// secContext is a Kerberos V5 GSSAPI security context. The context acts as
// the acceptor unless initiator is set.
type secContext struct {
	acceptor  *Acceptor
	initiator bool

	established bool
	principal   string

	key   types.EncryptionKey
	etype etype.EType
	// acceptorSubkey reports whether the acceptor asserted a subkey, which is
	// signalled inside every wrap token.
	acceptorSubkey bool

	sendSeq uint64
	recvSeq uint64
}

// Accept verifies the AP-REQ sent by the client and returns an AP-REP when
// the client requested mutual authentication. Kerberos V5 contexts are
// established after a single token.
func (ctx *secContext) Accept(token []byte) ([]byte, bool, error) {
	if ctx.initiator || ctx.established {
		return nil, false, errors.New("security context cannot accept tokens")
	}

	var mechToken spnego.KRB5Token
	err := mechToken.Unmarshal(token)
	if err != nil {
		return nil, false, fmt.Errorf("invalid Kerberos V5 mechanism token: %w", err)
	}

	if !mechToken.IsAPReq() {
		return nil, false, errors.New("expected Kerberos V5 mechanism token to contain an AP-REQ")
	}

	apReq := &mechToken.APReq
	if ctx.acceptor.principal != nil && !apReq.Ticket.SName.Equal(*ctx.acceptor.principal) {
		return nil, false, fmt.Errorf("ticket issued for unexpected service principal %q", apReq.Ticket.SName.PrincipalNameString())
	}

	if realm := ctx.acceptor.realm; realm != "" && apReq.Ticket.Realm != realm {
		return nil, false, fmt.Errorf("ticket issued for unexpected service realm %q", apReq.Ticket.Realm)
	}

	// Verify decrypts the ticket and authenticator and checks their validity
	// and the clock skew.
	ok, err := apReq.Verify(ctx.acceptor.keytab, ctx.acceptor.clockSkew, types.HostAddress{}, nil)
	if err != nil {
		return nil, false, err
	}

	if !ok {
		return nil, false, errors.New("AP-REQ is not valid")
	}

	// Verify compares the client names, but not their realms (RFC 4120 §3.2.3).
	ticket := apReq.Ticket.DecryptedEncPart
	if apReq.Authenticator.CRealm != ticket.CRealm {
		return nil, false, errors.New("authenticator realm does not match the ticket's client realm")
	}

	// An authenticator is accepted while its timestamp is within the clock
	// skew, it has to be remembered for twice that duration.
	if ctx.acceptor.replays.replayed(apReq.EncryptedAuthenticator, time.Now(), 2*ctx.acceptor.clockSkew) {
		return nil, false, errors.New("AP-REQ is a replay")
	}

	authenticator := apReq.Authenticator
	gssFlags, err := checksumFlags(authenticator.Cksum)
	if err != nil {
		return nil, false, err
	}

	// RFC 4121 section 2: tokens are protected using the initiator subkey
	// unless the acceptor asserts a subkey of its own, which this
	// implementation never does.
	sessionKey := apReq.Ticket.DecryptedEncPart.Key
	key := sessionKey
	if len(authenticator.SubKey.KeyValue) > 0 {
		key = authenticator.SubKey
	}

	et, err := wrapEType(key.KeyType)
	if err != nil {
		return nil, false, err
	}

	// Sequence numbers are transmitted as 32-bit integers, which some
	// implementations encode as negative values.
	ctx.recvSeq = uint64(uint32(authenticator.SeqNumber))

	var output []byte
	if gssFlags&gssapi.ContextFlagMutual != 0 || types.IsFlagSet(&apReq.APOptions, flags.APOptionMutualRequired) {
		seq, err := sequenceNumber()
		if err != nil {
			return nil, false, err
		}

		output, err = apRepToken(authenticator, sessionKey, seq)
		if err != nil {
			return nil, false, err
		}

		ctx.sendSeq = uint64(seq)
	} else {
		// Without an AP-REP the acceptor continues the initiator sequence.
		ctx.sendSeq = ctx.recvSeq
	}

	ctx.principal = ticket.CName.PrincipalNameString() + "@" + ticket.CRealm
	ctx.key = key
	ctx.etype = et
	ctx.established = true

	return output, true, nil
}

// Principal returns the authenticated client principal.
func (ctx *secContext) Principal() string {
	return ctx.principal
}

// Wrap seals the given plaintext inside a RFC 4121 wrap token with
// confidentiality.
func (ctx *secContext) Wrap(plaintext []byte) ([]byte, error) {
	if !ctx.established {
		return nil, errors.New("security context has not been established")
	}

	var header [wrapHeaderSize]byte
	copy(header[0:2], wrapTokenID[:])
	header[2] = ctx.tokenFlags(!ctx.initiator)
	header[3] = 0xff
	// EC and RRC are zero: the AES encryption types do not require padding
	// and the encrypted data is not rotated.
	binary.BigEndian.PutUint64(header[8:16], ctx.sendSeq)

	message := make([]byte, 0, len(plaintext)+wrapHeaderSize)
	message = append(message, plaintext...)
	message = append(message, header[:]...)

	_, ciphertext, err := ctx.etype.EncryptMessage(ctx.key.KeyValue, message, ctx.sealUsage(!ctx.initiator))
	if err != nil {
		return nil, err
	}

	ctx.sendSeq++

	token := make([]byte, 0, wrapHeaderSize+len(ciphertext))
	token = append(token, header[:]...)
	return append(token, ciphertext...), nil
}

// Unwrap verifies and decrypts a RFC 4121 wrap token sent by the peer.
// Tokens without confidentiality and tokens received out of sequence are
// rejected.
func (ctx *secContext) Unwrap(token []byte) ([]byte, error) {
	if !ctx.established {
		return nil, errors.New("security context has not been established")
	}

	if len(token) < wrapHeaderSize || token[0] != wrapTokenID[0] || token[1] != wrapTokenID[1] || token[3] != 0xff {
		return nil, errors.New("defective wrap token")
	}

	fromAcceptor := ctx.initiator
	// RFC 4121 §4.2.2: receivers ignore reserved flag bits.
	const definedFlags = flagSentByAcceptor | flagSealed | flagAcceptorSubkey
	if token[2]&definedFlags != ctx.tokenFlags(fromAcceptor) {
		if token[2]&flagSealed == 0 {
			return nil, errors.New("wrap token is not protected with confidentiality")
		}

		return nil, fmt.Errorf("unexpected wrap token flags %#x", token[2])
	}

	ec := int(binary.BigEndian.Uint16(token[4:6]))
	rrc := int(binary.BigEndian.Uint16(token[6:8]))
	seq := binary.BigEndian.Uint64(token[8:16])
	if seq != ctx.recvSeq {
		return nil, fmt.Errorf("unexpected wrap token sequence number %d, expected %d", seq, ctx.recvSeq)
	}

	ciphertext := token[wrapHeaderSize:]
	if len(ciphertext) < ctx.etype.GetConfounderByteSize()+wrapHeaderSize+ec+ctx.etype.GetHMACBitLength()/8 {
		return nil, errors.New("wrap token is too short")
	}

	// RFC 4121 section 4.2.5: undo the right rotation applied by the sender.
	if rrc %= len(ciphertext); rrc != 0 {
		rotated := make([]byte, 0, len(ciphertext))
		rotated = append(rotated, ciphertext[rrc:]...)
		ciphertext = append(rotated, ciphertext[:rrc]...)
	}

	message, err := ctx.etype.DecryptMessage(ctx.key.KeyValue, ciphertext, ctx.sealUsage(fromAcceptor))
	if err != nil {
		return nil, err
	}

	if len(message) < wrapHeaderSize+ec {
		return nil, errors.New("wrap token is too short")
	}

	// The encrypted copy of the header has to match the plaintext header. The
	// EC and RRC fields are excluded since senders are allowed to modify them.
	header := message[len(message)-wrapHeaderSize:]
	if [4]byte(header[0:4]) != [4]byte(token[0:4]) || [8]byte(header[8:16]) != [8]byte(token[8:16]) {
		return nil, errors.New("wrap token header does not match its encrypted copy")
	}

	ctx.recvSeq++
	return message[:len(message)-wrapHeaderSize-ec], nil
}

// WrapSizeLimit returns the largest plaintext that results in a wrap token of
// at most size bytes.
func (ctx *secContext) WrapSizeLimit(size int) int {
	if !ctx.established {
		return 0
	}

	overhead := wrapHeaderSize + ctx.etype.GetConfounderByteSize() + wrapHeaderSize + ctx.etype.GetHMACBitLength()/8
	return max(size-overhead, 0)
}

// tokenFlags returns the flags of a sealed wrap token sent by the acceptor or
// the initiator.
func (ctx *secContext) tokenFlags(fromAcceptor bool) byte {
	flags := byte(flagSealed)
	if fromAcceptor {
		flags |= flagSentByAcceptor
	}

	if ctx.acceptorSubkey {
		flags |= flagAcceptorSubkey
	}

	return flags
}

// sealUsage returns the key usage of sealed wrap tokens sent by the acceptor
// or the initiator.
func (ctx *secContext) sealUsage(fromAcceptor bool) uint32 {
	if fromAcceptor {
		return keyusage.GSSAPI_ACCEPTOR_SEAL
	}

	return keyusage.GSSAPI_INITIATOR_SEAL
}

// checksumFlags returns the GSSAPI context flags requested by the client
// inside the authenticator checksum (RFC 4121 section 4.1.1).
func checksumFlags(checksum types.Checksum) (uint32, error) {
	if checksum.CksumType != chksumtype.GSSAPI || len(checksum.Checksum) < 24 {
		return 0, errors.New("authenticator does not contain a GSSAPI checksum")
	}

	return binary.LittleEndian.Uint32(checksum.Checksum[20:24]), nil
}

// wrapEType returns the encryption type of the given key type if it can be
// used to protect RFC 4121 wrap tokens.
func wrapEType(keyType int32) (etype.EType, error) {
	switch keyType {
	case etypeID.AES128_CTS_HMAC_SHA1_96, etypeID.AES256_CTS_HMAC_SHA1_96,
		etypeID.AES128_CTS_HMAC_SHA256_128, etypeID.AES256_CTS_HMAC_SHA384_192:
		return crypto.GetEtype(keyType)
	default:
		return nil, fmt.Errorf("unsupported encryption type %d, only AES encryption types are supported", keyType)
	}
}

// sequenceNumber generates a random non-zero initial sequence number.
func sequenceNumber() (uint32, error) {
	n, err := rand.Int(rand.Reader, big.NewInt(1<<30-1))
	if err != nil {
		return 0, err
	}

	return uint32(n.Int64()) + 1, nil
}

// apRepToken constructs the Kerberos V5 mechanism token containing the AP-REP
// answering the given authenticator.
func apRepToken(authenticator types.Authenticator, sessionKey types.EncryptionKey, seq uint32) ([]byte, error) {
	encPart, err := asn1.Marshal(messages.EncAPRepPart{
		CTime:          authenticator.CTime.UTC(),
		Cusec:          authenticator.Cusec,
		SequenceNumber: int64(seq),
	})
	if err != nil {
		return nil, err
	}

	encrypted, err := crypto.GetEncryptedData(asn1tools.AddASNAppTag(encPart, asnAppTag.EncAPRepPart), sessionKey, keyusage.AP_REP_ENCPART, 0)
	if err != nil {
		return nil, err
	}

	apRep, err := asn1.Marshal(messages.APRep{
		PVNO:    iana.PVNO,
		MsgType: msgtype.KRB_AP_REP,
		EncPart: encrypted,
	})
	if err != nil {
		return nil, err
	}

	mech, err := asn1.Marshal(gssapi.OIDKRB5.OID())
	if err != nil {
		return nil, err
	}

	token := append(mech, tokenIDAPRep[:]...)
	token = append(token, asn1tools.AddASNAppTag(apRep, asnAppTag.APREP)...)
	return asn1tools.AddASNAppTag(token, 0), nil
}
