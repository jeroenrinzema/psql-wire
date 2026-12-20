# MIT Kerberos KDC and psql used by the GSSAPI end-to-end tests. The service
# principal is passed as the container command.
FROM debian:trixie-slim

RUN apt-get update \
	&& DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends krb5-kdc krb5-admin-server krb5-user postgresql-client \
	&& rm -rf /var/lib/apt/lists/* \
	&& mkdir /kdc

COPY kdc.sh /usr/local/bin/kdc.sh

ENTRYPOINT ["sh", "/usr/local/bin/kdc.sh", "/kdc", "88"]
