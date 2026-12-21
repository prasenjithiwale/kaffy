# A throwaway MIT Kerberos KDC for testing kaffy's GSSAPI support. Not for anything real.
FROM alpine:3.21
RUN apk add --no-cache krb5 krb5-server
COPY kdc.conf /var/lib/krb5kdc/kdc.conf
COPY container-krb5.conf /etc/krb5.conf
COPY kdc-entrypoint.sh /kdc-entrypoint.sh
ENV KRB5_KDC_PROFILE=/var/lib/krb5kdc/kdc.conf
ENTRYPOINT ["/bin/sh", "/kdc-entrypoint.sh"]
