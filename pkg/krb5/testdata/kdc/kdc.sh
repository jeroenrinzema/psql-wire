#!/bin/sh
# Starts a MIT Kerberos KDC serving the EXAMPLE.COM test realm.
#
# Usage: kdc.sh DIR PORT SERVICE
#
# Creates the client principal alice (password alice-password) and the given
# service principal, whose keys are exported to DIR/server.keytab. For every
# AES encryption type a client configuration DIR/<enctype>.conf and a
# credentials cache DIR/<enctype>.ccache are created, holding a ticket
# granting ticket of alice. Clients using the configuration request tickets
# of that encryption type. "KDC ready" is printed once the tickets have been
# obtained.
set -eu

dir=$1
port=$2
service=$3
host=${service#*/}
realm=EXAMPLE.COM
enctypes="aes128-cts-hmac-sha1-96 aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha256-128 aes256-cts-hmac-sha384-192"

# Hostnames are used as given to construct service principals.
client_config() {
	cat > "$dir/$1.conf" <<EOF
[libdefaults]
	default_realm = $realm
	dns_lookup_realm = false
	dns_lookup_kdc = false
	dns_canonicalize_hostname = false
	rdns = false
	qualify_shortname = ""
	udp_preference_limit = 1
	default_tkt_enctypes = $2
	default_tgs_enctypes = $2

[realms]
	$realm = {
		kdc = 127.0.0.1:$port
	}

[domain_realm]
	$host = $realm
EOF
}

keysalts=""
for enctype in $enctypes; do
	client_config "$enctype" "$enctype"
	keysalts="$keysalts $enctype:normal"
done
client_config krb5 "$enctypes"

cat > "$dir/kdc.conf" <<EOF
[kdcdefaults]
	kdc_listen = 127.0.0.1:$port
	kdc_tcp_listen = 127.0.0.1:$port

[realms]
	$realm = {
		database_name = $dir/principal
		key_stash_file = $dir/stash
		acl_file = $dir/kadm5.acl
		supported_enctypes = $keysalts
	}

[logging]
	kdc = FILE:$dir/kdc.log
EOF
: > "$dir/kadm5.acl"

export KRB5_CONFIG="$dir/krb5.conf" KRB5_KDC_PROFILE="$dir/kdc.conf"
kdb5_util create -s -r "$realm" -P master-password > /dev/null
kadmin.local -r "$realm" -q "addprinc -pw alice-password alice" > /dev/null
kadmin.local -r "$realm" -q "addprinc -randkey $service" > /dev/null
kadmin.local -r "$realm" -q "ktadd -k $dir/server.keytab $service" > /dev/null

krb5kdc -n -r "$realm" &
kdc=$!
trap 'kill "$kdc" 2> /dev/null' EXIT
trap 'exit 1' INT TERM

for enctype in $enctypes; do
	attempts=0
	until echo alice-password | KRB5_CONFIG="$dir/$enctype.conf" KRB5CCNAME="FILE:$dir/$enctype.ccache" kinit alice > /dev/null 2>&1; do
		attempts=$((attempts + 1))
		if [ "$attempts" -ge 100 ]; then
			echo alice-password | KRB5_CONFIG="$dir/$enctype.conf" KRB5CCNAME="FILE:$dir/$enctype.ccache" kinit alice
			exit 1
		fi
		sleep 0.1
	done
done

echo "KDC ready"
wait "$kdc"
