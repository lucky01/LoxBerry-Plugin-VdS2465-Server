#!/bin/bash
# Runs as user loxberry after installation / upgrade.
LBHOME="${LBHOMEDIR:-$(getent passwd loxberry | cut -d: -f6)}"
BIN="$LBHOME/bin/plugins/vds2465"
chmod +x "$BIN"/service.sh "$BIN"/vds2465d.py 2>/dev/null
chmod +x "$LBHOME"/webfrontend/htmlauth/plugins/vds2465/*.cgi 2>/dev/null
"$BIN"/service.sh restart
exit 0
