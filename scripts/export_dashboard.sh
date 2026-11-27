#!/usr/bin/env bash
# Export the Superset dashboard (with its charts and datasets) to superset/export/ for Git.
source "$(dirname "$0")/lib.sh"
mkdir -p superset/export
out="superset/export/eventguard_dashboard.zip"
"${DC[@]}" exec -T superset bash -c 'rm -f /tmp/eventguard_dashboard.zip && superset export-dashboards -f /tmp/eventguard_dashboard.zip >/dev/null'
"${DC[@]}" cp superset:/tmp/eventguard_dashboard.zip "$out"
echo "exported $out"
python3 -c "import zipfile,sys; z=zipfile.ZipFile(sys.argv[1]); n=z.namelist(); print(len([x for x in n if '/charts/' in x]), 'charts,', len([x for x in n if '/dashboards/' in x]), 'dashboard(s)')" "$out"
