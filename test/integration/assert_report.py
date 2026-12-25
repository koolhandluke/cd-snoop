"""CI acceptance for actual API probing and collector exec across two KIND clusters."""
import json
import sys
from pathlib import Path
for line in Path(sys.argv[1]).read_text().splitlines():
    try:
        report=json.loads(line)
    except json.JSONDecodeError:
        continue
    if report.get('type')!='incident-report':
        continue
    incident=report.get('incident',{})
    checks=incident.get('Result',{}).get('Checks',[])
    api=any(c['Name']=='direct/version' and c['Outcome']=='pass' for c in checks)
    collector=any(c['Perspective']=='separate-collector-pod' and c['Pod'] and c['Name'].endswith('/ss') and c['Outcome']=='pass' for c in checks)
    if api and collector and incident.get('State') in ('partial','completed'):
        print('Validated an incident with authenticated target API evidence and successful real collector exec.')
        sys.exit(0)
sys.exit(1)
