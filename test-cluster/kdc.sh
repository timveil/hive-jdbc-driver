#!/usr/bin/env bash
# Runs a throwaway MIT KDC for the Kerberos tests. Creates the EXAMPLE.COM realm, a service principal for the
# kerberized HiveServer2 and a user, alice, then writes krb5.conf, both keytabs and a ticket cache for alice
# into /kerberos, which HiveServer2 and the tests mount.
set -euo pipefail

realm=EXAMPLE.COM
export DEBIAN_FRONTEND=noninteractive

apt-get update -qq
apt-get install -y -qq --no-install-recommends krb5-kdc krb5-admin-server krb5-user > /dev/null

cat > /etc/krb5.conf <<CONF
[libdefaults]
    default_realm = $realm
    dns_lookup_kdc = false
    dns_lookup_realm = false
    dns_canonicalize_hostname = false
    rdns = false
    udp_preference_limit = 1

[realms]
    $realm = {
        kdc = kdc
        admin_server = kdc
    }
CONF

mkdir -p /kerberos
rm -f /kerberos/*
cp /etc/krb5.conf /kerberos/krb5.conf

kdb5_util create -s -r "$realm" -P masterkey > /dev/null
kadmin.local -q "addprinc -randkey hive/hiveserver2-krb@$realm" > /dev/null
kadmin.local -q "ktadd -k /kerberos/hive.keytab hive/hiveserver2-krb@$realm" > /dev/null
kadmin.local -q "addprinc -pw alice-password alice@$realm" > /dev/null
# -norandkey keeps alice's password valid alongside her keytab
kadmin.local -q "ktadd -norandkey -k /kerberos/alice.keytab alice@$realm" > /dev/null
chmod 644 /kerberos/*.keytab

krb5kdc -n &
kdc=$!

until echo alice-password | kinit -c /kerberos/krb5cc_alice alice@$realm > /dev/null 2>&1; do sleep 1; done
chmod 644 /kerberos/krb5cc_alice
touch /kerberos/ready
echo "kdc: realm $realm ready"

wait "$kdc"
