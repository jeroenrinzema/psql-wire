package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"github.com/jcmturner/gokrb5/v8/keytab"
	wire "github.com/jeroenrinzema/psql-wire"
	"github.com/jeroenrinzema/psql-wire/pkg/krb5"
)

// This example accepts GSSAPI encrypted connections using the keys of the
// postgres/db.example.com@EXAMPLE.COM service principal in the keytab referenced by
// KRB5_KTNAME (./postgres.keytab by default). Connect using a Kerberos ticket:
//
//	kinit alice@EXAMPLE.COM
//	psql "host=db.example.com hostaddr=127.0.0.1 user=alice gssencmode=require"
func main() {
	err := run()
	if err != nil {
		panic(err)
	}
}

func run() error {
	logger := slog.Default()

	path := os.Getenv("KRB5_KTNAME")
	if path == "" {
		path = "./postgres.keytab"
	}

	kt, err := keytab.Load(path)
	if err != nil {
		return err
	}

	acceptor := krb5.NewAcceptor(kt, krb5.ServicePrincipal("postgres/db.example.com@EXAMPLE.COM"))
	server, err := wire.NewServer(handler,
		wire.Logger(logger),
		wire.GSSEncryption(acceptor),
		wire.SessionAuthStrategy(wire.GSSAuth(acceptor, validate)),
	)
	if err != nil {
		return err
	}

	logger.Info("PostgreSQL server is up and running at [127.0.0.1:5432]")
	return server.ListenAndServe("127.0.0.1:5432")
}

// validate only allows principals to connect as the user matching their name,
// such as alice@EXAMPLE.COM connecting as alice.
func validate(ctx context.Context, database, username, principal string) (context.Context, bool, error) {
	return ctx, principal == username+"@EXAMPLE.COM", nil
}

func handler(ctx context.Context, query wire.Query) (wire.PreparedStatements, error) {
	principal, _ := wire.GSSPrincipal(ctx)
	slog.Info("incoming SQL query", slog.String("query", query.Query), slog.String("principal", principal))

	handle := func(ctx context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
		return writer.Complete(fmt.Sprintf("OK %t", wire.GSSEncrypted(ctx)))
	}

	return wire.Prepared(wire.NewStatement(handle)), nil
}
