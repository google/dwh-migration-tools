#!/bin/bash

set -o pipefail

# Removes credentials from JDBC URLs: the values of URL parameters, user information before the
# host, and Oracle "user/password@". Database type, host, port and database name are kept.
#
# The rules run in this order:
# 1. Values of "(key=value)" pairs. A value ends at the closing parenthesis, so the other pairs of
#    a "(key=value,key=value)" list are redacted with the first value. It runs first, so that an
#    "@" in a value is not taken for the end of user information.
# 2. MySQL, MariaDB and PostgreSQL URLs: user information before the host. It runs before the
#    parameter rules, so that user information is not taken for a parameter.
# 3. Values in ";key=value" lists. A value ends at the next ";". A value in braces runs to its
#    closing brace and then to the next ";", and "}}" inside the braces is part of the value.
# 4. Values in "?key=value&key=value" lists. A value ends at the next "&".
# 5. Values of "key=value" pairs that start with "," or "(" and that rule 1 did not redact, such
#    as the nested pairs of an Oracle descriptor. A value ends at the next "," or parenthesis.
# 6. User information before the host, for all URLs.
# 7. Oracle "user/password@".
redact_jdbc_urls() {
  sed -E \
    -e '/jdbc:/s#(\([^=?&;,()| ]+=)[^()| ]*\)#\1<redacted>)#g' \
    -e '/jdbc:/s#(jdbc:(mysql|mariadb|postgresql)[a-z+:]*://)[^/?| ]*@#\1#g' \
    -e '/jdbc:/s#(;[^=?&;,()| ]+=)(\{([^}| ]|\}\})*\}[^;| ]*|[^;| ]*)#\1<redacted>#g' \
    -e '/jdbc:/s#([?&][^=?&;,()| ]+=)[^&| ]*#\1<redacted>#g' \
    -e '/jdbc:/s#([,(][^=?&;,()| ]+=)[^,()| ]*#\1<redacted>#g' \
    -e '/jdbc:/s#(://)[^/?| ]*@#\1#g' \
    -e '/jdbc:/s#(jdbc:oracle:[A-Za-z0-9]+:)[^@?;(),| ][^?;(),| ]*@#\1@#g' \
    -e '/jdbc:/s#(jdbc:oracle:[A-Za-z0-9]+:)[^@| ][^| ]*@#\1@#g'
}

if command -v beeline > /dev/null 2>&1 ; then
  # Both stdout and stderr are redacted; stderr can contain the URL in error messages.
  { beeline -u jdbc:hive2:// -e "set javax.jdo.option.ConnectionURL" 2>&1 1>&3 3>&- \
      | redact_jdbc_urls 1>&2 3>&- ; } 3>&1 \
    | redact_jdbc_urls
fi
