#!/usr/bin/env bash
set -euo pipefail
superset db upgrade
# Look up the existing account; database errors must fail startup.
exists=$(python -c 'import os; from superset.app import create_app; app=create_app(); ctx=app.app_context(); ctx.push(); print("PRESENT" if app.appbuilder.sm.find_user(username=os.environ.get("ADMIN_USERNAME", "admin")) else "ABSENT")')
if [[ "${exists##*$'\n'}" == "ABSENT" ]]; then
  superset fab create-admin --username "${ADMIN_USERNAME:-admin}" --firstname Admin --lastname Admin --email admin@admin.com --password "${ADMIN_PASSWORD:?ADMIN_PASSWORD is required}"
fi
superset init
exec superset run -h 0.0.0.0 -p 8088
