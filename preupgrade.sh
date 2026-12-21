#!/bin/bash
LBHOME="${LBHOMEDIR:-$(getent passwd loxberry | cut -d: -f6)}"
"$LBHOME/bin/plugins/vds2465/service.sh" stop >/dev/null 2>&1
exit 0
