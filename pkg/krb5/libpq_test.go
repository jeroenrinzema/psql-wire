//go:build unix

package krb5

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jcmturner/gokrb5/v8/keytab"
	wire "github.com/jeroenrinzema/psql-wire"
	"github.com/neilotoole/slogt"
	"github.com/stretchr/testify/require"
)

// requireKRB5Env forces TestLibpq to run instead of being skipped when MIT
// Kerberos or psql are not installed.
const requireKRB5Env = "PSQL_WIRE_REQUIRE_KRB5"

// kdcScript configures and starts a MIT Kerberos KDC, see the script for its
// usage. It is shared by the tests using host binaries and the container.
const kdcScript = "testdata/kdc/kdc.sh"

// kerberosEnv is a MIT Kerberos realm set up by kdcScript in which alice
// holds ticket granting tickets.
type kerberosEnv struct {
	// service is the server principal, whose keys are stored in keytab.
	service string
	keytab  *keytab.Keytab
	// dsn returns the connection parameters reaching a server listening on
	// the given port of this host.
	dsn func(port int) string
	// run runs the given command as alice, requesting service tickets of the
	// given encryption type, and returns its combined output.
	run func(t *testing.T, enctype string, args ...string) (string, error)
}

// testLibpq connects psql to a server accepting connections on the given
// listener using GSSAPI encryption and authentication.
func testLibpq(t *testing.T, listener net.Listener, env kerberosEnv) {
	acceptor := NewAcceptor(env.keytab, ServicePrincipal(env.service))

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

	srv, err := wire.NewServer(handler,
		wire.Logger(slogt.New(t)),
		wire.GSSEncryption(acceptor),
		wire.SessionAuthStrategy(wire.GSSAuth(acceptor, validate)),
	)
	require.NoError(t, err)

	t.Cleanup(func() {
		require.NoError(t, srv.Close())
		srv.Wait()
	})
	go srv.Serve(listener) //nolint:errcheck

	port := listener.Addr().(*net.TCPAddr).Port
	psql := func(t *testing.T, enctype, user, gssencmode, query string) (string, error) {
		dsn := fmt.Sprintf("%s user=%s dbname=postgres sslmode=disable gssencmode=%s krbsrvname=postgres connect_timeout=10", env.dsn(port), user, gssencmode)
		output, err := env.run(t, enctype, "psql", dsn, "-X", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-c", query)
		return strings.TrimSpace(output), err
	}

	for enctype := range aesETypes {
		t.Run(enctype, func(t *testing.T) {
			t.Parallel()

			t.Run("encrypted connection", func(t *testing.T) {
				output, err := psql(t, enctype, testClient, "require", "SELECT 1")
				require.NoError(t, err, output)
				require.Equal(t, testClient+"@"+testRealm+"|t|SELECT 1", output)

				// The service ticket, and thus the keys protecting the
				// connection, use the requested encryption type.
				tickets, err := env.run(t, enctype, "klist", "-e")
				require.NoError(t, err, tickets)
				require.Regexp(t, env.service+"@"+testRealm+`\s+Etype \(skey, tkt\): `+enctype+",", tickets)
			})

			t.Run("messages larger than a packet", func(t *testing.T) {
				query := "SELECT '" + strings.Repeat("x", 40000) + "'"
				output, err := psql(t, enctype, testClient, "require", query)
				require.NoError(t, err, output)
				require.Equal(t, testClient+"@"+testRealm+"|t|"+query, output)
			})

			t.Run("authentication without encryption", func(t *testing.T) {
				output, err := psql(t, enctype, testClient, "disable", "SELECT 1")
				require.NoError(t, err, output)
				require.Equal(t, testClient+"@"+testRealm+"|f|SELECT 1", output)
			})

			t.Run("principal not allowed to connect as user", func(t *testing.T) {
				output, err := psql(t, enctype, "bob", "require", "SELECT 1")
				require.Error(t, err)
				require.Contains(t, output, `GSSAPI authentication failed for user "bob"`)
			})
		})
	}
}

// TestLibpq runs psql and a MIT Kerberos KDC installed on the host. The test
// is skipped when they are not installed, unless PSQL_WIRE_REQUIRE_KRB5 is
// set. TestLibpqContainer runs the same tests inside a container.
func TestLibpq(t *testing.T) {
	t.Parallel()

	for _, bin := range []string{"krb5kdc", "kdb5_util", "kadmin.local", "kinit", "klist", "psql"} {
		if _, err := exec.LookPath(bin); err != nil {
			if os.Getenv(requireKRB5Env) != "" {
				t.Fatalf("%s is required but not installed: %v", bin, err)
			}

			t.Skipf("MIT Kerberos and psql are required: %v", err)
		}
	}

	// Do not inherit host PG* or KRB5* settings. klist output is parsed in English.
	env := []string{"PATH=" + os.Getenv("PATH"), "LC_ALL=C"}
	dir := startKDC(t, testService, env)
	kt, err := keytab.Load(filepath.Join(dir, "server.keytab"))
	require.NoError(t, err)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	testLibpq(t, listener, kerberosEnv{
		service: testService,
		keytab:  kt,
		dsn: func(port int) string {
			return fmt.Sprintf("host=localhost hostaddr=127.0.0.1 port=%d", port)
		},
		run: func(t *testing.T, enctype string, args ...string) (string, error) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, args[0], args[1:]...)
			cmd.Env = append(env,
				"KRB5_CONFIG="+filepath.Join(dir, enctype+".conf"),
				"KRB5CCNAME=FILE:"+filepath.Join(dir, enctype+".ccache"),
			)
			output, err := cmd.CombinedOutput()
			return string(output), err
		},
	})
}

// startKDC runs kdcScript on a free port and returns the directory holding
// the realm.
func startKDC(t *testing.T, service string, env []string) string {
	t.Helper()

	dir := t.TempDir()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())

	cmd := exec.Command("sh", kdcScript, dir, fmt.Sprint(port), service)
	cmd.Env = env
	cmd.Stderr = os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())

	t.Cleanup(func() {
		// Stop the script and the KDC it started.
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Wait()

		if t.Failed() {
			log, _ := os.ReadFile(filepath.Join(dir, "kdc.log"))
			t.Logf("kdc.log:\n%s", log)
		}
	})

	ready := make(chan bool, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			if scanner.Text() == "KDC ready" {
				ready <- true
				return
			}
		}
		ready <- false
	}()

	timeout := 30 * time.Second
	if deadline, ok := t.Deadline(); ok {
		timeout = min(timeout, time.Until(deadline)-time.Second)
	}
	select {
	case ok := <-ready:
		require.True(t, ok, "KDC exited before it was ready")
	case <-time.After(timeout):
		t.Fatal("timed out waiting for the KDC")
	}

	return dir
}
