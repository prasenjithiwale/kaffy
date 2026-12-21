#!/bin/sh
# Creates the realm and the principals kaffy's tests use, writes their keytabs to /state, then runs the KDC.
#   kafka/localhost@KAFFY.TEST  the brokers' service principal  -> kafka.keytab
#   kaffy@KAFFY.TEST            the client; password "kaffy-secret" -> kaffy.keytab
set -eu
# The health check waits for this file, which an earlier run may have left in the shared directory.
rm -f /state/kdc-ready
if [ ! -f /var/lib/krb5kdc/principal ]; then
    kdb5_util create -s -r KAFFY.TEST -P kdc-master-password >/dev/null
    kadmin.local -q "addprinc -randkey kafka/localhost@KAFFY.TEST" >/dev/null
    kadmin.local -q "addprinc -pw kaffy-secret kaffy@KAFFY.TEST" >/dev/null
    rm -f /state/kafka.keytab /state/kaffy.keytab
    kadmin.local -q "ktadd -k /state/kafka.keytab kafka/localhost@KAFFY.TEST" >/dev/null
    kadmin.local -q "ktadd -norandkey -k /state/kaffy.keytab kaffy@KAFFY.TEST" >/dev/null
    # World-readable: the broker runs as another user, and these keys are worthless outside this stack.
    chmod 644 /state/*.keytab
fi
touch /state/kdc-ready
exec krb5kdc -n
