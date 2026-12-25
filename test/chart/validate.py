"""Render all installation modes and validate runtime config/security invariants."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import yaml

root = Path(__file__).resolve().parents[2]

def render(mode, extra=()):
    args = ['helm', 'template', 'cd-snoop', str(root/'chart/cd-snoop'), '-n', 'cd-snoop',
            '--set', 'mode='+mode]
    if mode != 'collector':
        args += ['-f', str(root/'test/chart/controller-values.yaml')]
    return subprocess.run(args+list(extra), capture_output=True, text=True)

for mode in ('controller', 'collector', 'combined'):
    rendered = render(mode)
    assert rendered.returncode == 0, rendered.stderr
    docs = [d for d in yaml.safe_load_all(rendered.stdout) if d]
    deployments = [d for d in docs if d['kind']=='Deployment']
    assert len(deployments) == (2 if mode == 'combined' else 1)
    for d in deployments:
        pod = d['spec']['template']['spec']
        assert pod['automountServiceAccountToken'] is False
        assert pod['securityContext']['runAsNonRoot']
        c = pod['containers'][0]
        assert c['securityContext']['readOnlyRootFilesystem']
        assert c['securityContext']['capabilities']['drop'] == ['ALL']
        assert not c['securityContext']['allowPrivilegeEscalation']
        assert d['spec']['replicas'] == 1
    # The controller Deployment retains the original selector for Helm upgrades;
    # it must never select a collector pod.
    for d in deployments:
        if d['spec']['template']['metadata']['labels'].get('app.kubernetes.io/component') == 'controller':
            selector = d['spec']['selector']['matchLabels']
            for other in deployments:
                if other is not d:
                    labels = other['spec']['template']['metadata']['labels']
                    assert not all(labels.get(k)==v for k,v in selector.items())
    if mode == 'collector':
        assert not any(d['kind'] in ('ConfigMap','Service') for d in docs)
        assert 'kubeconfigs' not in rendered.stdout
    else:
        config = next(d for d in docs if d['kind']=='ConfigMap')['data']['config.yaml']
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'config.yaml'
            path.write_text(config)
            subprocess.run(['go','run','./cmd/monitor','-config',str(path),'-check-config'],cwd=root,check=True)
    for d in docs:
        if d['kind'] in ('Role','ClusterRole'):
            for rule in d['rules']:
                assert '*' not in json.dumps(rule)
                assert 'secrets' not in rule.get('resources', [])
    assert not any(d['kind']=='ClusterRole' for d in docs)
assert render('bad').returncode != 0
assert render('controller', ['--set','requireImageDigests=true']).returncode != 0
assert render('controller', ['--set','reporting.slack.enabled=true']).returncode != 0
assert render('controller', ['--set','reporting.prometheus.enabled=false']).returncode == 0
slack=render('controller',['--set','reporting.slack.enabled=true','--set','slackSecret.name=webhook-secret'])
assert slack.returncode == 0 and 'secretName: "webhook-secret"' in slack.stdout
assert 'https://hooks.slack.com' not in slack.stdout
print('Validated controller, collector and combined renders, runtime schema, selectors, RBAC and Secret mounts.')
