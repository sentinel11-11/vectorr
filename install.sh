#!/usr/bin/env bash
set -euo pipefail

if [[ $EUID -ne 0 ]]; then
    echo "Запустите установку через sudo." >&2
    exit 1
fi

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
if ! python3 -c 'import ensurepip, venv' >/dev/null 2>&1 || [[ ! -s /etc/ssl/certs/ca-certificates.crt ]]; then
    apt-get update
    apt-get install -y --no-install-recommends --no-upgrade python3-venv ca-certificates
fi

install -d -m 0755 /opt/avito-sheets
install -d -m 0700 /etc/avito-sheets
python3 -m venv /opt/avito-sheets/venv
/opt/avito-sheets/venv/bin/pip install -r requirements.txt
install -m 0644 sync.py /opt/avito-sheets/
install -D -m 0755 avito-sheets-test /usr/local/bin/avito-sheets-test
install -m 0644 avito-sheets.{service,timer} /etc/systemd/system/
if [[ ! -e /etc/avito-sheets/sync.env ]]; then
    install -m 0600 sync.env.example /etc/avito-sheets/sync.env
fi
systemctl daemon-reload
