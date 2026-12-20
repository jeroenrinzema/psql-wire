//go:build e2e && unix

package krb5

import (
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/jcmturner/gokrb5/v8/keytab"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/wait"
)

// containerService is the principal of the server as reached from inside
// the container.
const containerService = "postgres/" + testcontainers.HostInternal

// TestLibpqContainer runs psql and a MIT Kerberos KDC inside a container
// (testdata/kdc) connecting to a server running on the host. It requires
// Docker and is only built with the e2e build tag.
func TestLibpqContainer(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)

	// The port has to be known before the container starts in order to make
	// it reachable from inside the container.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			FromDockerfile: testcontainers.FromDockerfile{
				Context:   "testdata/kdc",
				KeepImage: true,
			},
			Cmd:             []string{containerService},
			HostAccessPorts: []int{port},
			WaitingFor:      wait.ForLog("KDC ready").WithStartupTimeout(time.Minute),
		},
		Started: true,
	})
	testcontainers.CleanupContainer(t, container)
	require.NoError(t, err)

	t.Cleanup(func() {
		if !t.Failed() {
			return
		}

		reader, err := container.CopyFileFromContainer(context.Background(), "/kdc/kdc.log")
		if err != nil {
			return
		}

		defer reader.Close() //nolint:errcheck
		log, _ := io.ReadAll(reader)
		t.Logf("kdc.log:\n%s", log)
	})

	reader, err := container.CopyFileFromContainer(ctx, "/kdc/server.keytab")
	require.NoError(t, err)
	defer reader.Close() //nolint:errcheck
	b, err := io.ReadAll(reader)
	require.NoError(t, err)

	kt := keytab.New()
	require.NoError(t, kt.Unmarshal(b))

	testLibpq(t, listener, kerberosEnv{
		service: containerService,
		keytab:  kt,
		dsn: func(port int) string {
			return fmt.Sprintf("host=%s port=%d", testcontainers.HostInternal, port)
		},
		run: func(t *testing.T, enctype string, args ...string) (string, error) {
			code, reader, err := container.Exec(ctx, args, tcexec.Multiplexed(), tcexec.WithEnv([]string{
				"KRB5_CONFIG=/kdc/" + enctype + ".conf",
				"KRB5CCNAME=FILE:/kdc/" + enctype + ".ccache",
			}))
			if err != nil {
				return "", err
			}

			output, err := io.ReadAll(reader)
			if err != nil {
				return "", err
			}

			if code != 0 {
				return string(output), fmt.Errorf("%s exited with code %d", args[0], code)
			}

			return string(output), nil
		},
	})
}
