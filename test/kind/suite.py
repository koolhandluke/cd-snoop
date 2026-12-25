#!/usr/bin/env python3
"""Owned two-cluster KIND lifecycle and acceptance tests. No default kubecontext use."""
import base64
import contextlib
import datetime
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[2]
CACHE = ROOT/'.cache/kind'
ACTIVE = CACHE/'active.json'
OWNER = 'cd-snoop-kind-v1'
IMAGE = os.environ.get('IMAGE', 'cd-snoop:e2e')
TOOLS = os.environ.get('TOOLS_IMAGE', 'cd-snoop-network-tools:e2e')
KIND = os.environ.get('KIND') or (str(ROOT/'.cache/bin/kind') if (ROOT/'.cache/bin/kind').exists() else shutil.which('kind') or str(ROOT/'.cache/bin/kind'))
NODE_IMAGE = os.environ.get('KIND_NODE_IMAGE', 'kindest/node:v1.32.2')
CANARY = 'CDSNOOP_E2E_REDACTION_CANARY_7e6ab213'
FAULT_PROFILES = json.loads((Path(__file__).parent/'faults/profiles.json').read_text())


def run(args, data=None, timeout=90, sensitive=False, check=True, env=None):
    result = subprocess.run([str(x) for x in args], input=data, text=True,
                            capture_output=True, timeout=timeout, cwd=ROOT, env=env)
    if check and result.returncode:
        detail = 'credential operation failed' if sensitive else result.stderr[-3000:].replace(CANARY, '[REDACTED]')
        raise RuntimeError(f'{args[0]} failed ({result.returncode}): {detail}')
    return result


def wait_for(fn, seconds=90, description='condition'):
    deadline = time.monotonic()+seconds
    last = None
    while time.monotonic() < deadline:
        try:
            value = fn()
            if value:
                return value
        except (RuntimeError, urllib.error.URLError, ConnectionError) as err:
            last = str(err)
        time.sleep(.3)
    raise AssertionError(f'timed out waiting for {description}: {last or "no matching evidence"}')


def load_state():
    state = json.loads(ACTIVE.read_text())
    if state.get('owner') != OWNER or not all(n.startswith('cd-snoop-e2e-') for n in state['clusters'].values()):
        raise RuntimeError('refusing unowned cluster state')
    return state


def up():
    CACHE.mkdir(parents=True, exist_ok=True)
    if ACTIVE.exists():
        raise RuntimeError('owned state already exists; use make kind-down before creating another run')
    run(['docker', 'info'], timeout=20)
    if not Path(KIND).exists() and not shutil.which(KIND):
        raise RuntimeError('KIND is missing; run make kind-tools')
    runid = datetime.datetime.now(datetime.timezone.utc).strftime('%m%d%H%M%S')+'-'+secrets.token_hex(3)
    directory = CACHE/'runs'/runid
    private = directory/'private'
    private.mkdir(parents=True, mode=0o700)
    state = {'owner': OWNER, 'id': runid, 'directory': str(directory),
             'clusters': {side: f'cd-snoop-e2e-{runid}-{side}' for side in ('monitor','target')}}
    ACTIVE.write_text(json.dumps(state))
    for index, side in enumerate(('monitor','target')):
        kind_config = directory/f'{side}-kind.json'
        kind_config.write_text(json.dumps({'kind':'Cluster','apiVersion':'kind.x-k8s.io/v1alpha4',
            'networking':{'podSubnet':f'10.{201+index*2}.0.0/16', 'serviceSubnet':f'10.{202+index*2}.0.0/16'},
            'nodes':[{'role':'control-plane'}]}))
        print(f'Creating owned {side} KIND cluster', flush=True)
        run([KIND,'create','cluster','--name',state['clusters'][side],'--image',NODE_IMAGE,
             '--config',kind_config,'--kubeconfig',private/f'{side}.yaml','--wait','120s'], timeout=360)
    print(f'Owned KIND run: {runid}', flush=True)


class Harness:
    def __init__(self):
        self.state=load_state()
        self.directory=Path(self.state['directory'])
        self.private=self.directory/'private'
        self.artifacts=CACHE/'artifacts'/self.state['id']
        self.artifacts.mkdir(parents=True, exist_ok=True)
        self.forward=None
        self.admin_url=None
        self.canaries=[CANARY]

    def k(self, side, *args, data=None, timeout=60, sensitive=False, check=True):
        return run(['kubectl','--kubeconfig',self.private/f'{side}.yaml','--request-timeout=20s',*args],
                   data=data, timeout=timeout, sensitive=sensitive, check=check)

    def apply(self, side, obj):
        return self.k(side,'apply','-f','-', data=json.dumps(obj), sensitive=obj['kind']=='Secret')

    def load_images(self):
        for side in ('monitor','target'):
            run([KIND,'load','docker-image',IMAGE,TOOLS,'--name',self.state['clusters'][side]],timeout=240)
        arch=run(['docker','info','--format','{{.Architecture}}']).stdout.strip()
        arch={'aarch64':'arm64','x86_64':'amd64'}.get(arch,arch)
        env=dict(os.environ,GOOS='linux',GOARCH=arch,CGO_ENABLED='0')
        run(['go','build','-trimpath','-o',self.directory/'fixture-linux','./test/kind/fixture'],env=env,timeout=240)

    def native_config(self, side):
        obj=json.loads(self.k(side,'config','view','--raw','--flatten','--minify','-o','json',sensitive=True).stdout)
        node=self.state['clusters'][side]+'-control-plane'
        ip=run(['docker','inspect','-f','{{.NetworkSettings.Networks.kind.IPAddress}}',node]).stdout.strip()
        if not re.fullmatch(r'\d+\.\d+\.\d+\.\d+',ip):
            raise RuntimeError('KIND node has no test-network IPv4 address')
        obj['clusters'][0]['cluster']['server']=f'https://{ip}:6443'
        (self.private/f'{side}-internal.yaml').write_text(json.dumps(obj))
        return ip,obj

    def secret(self, side, name, values):
        self.apply(side,{'apiVersion':'v1','kind':'Secret','metadata':{'name':name,'namespace':'cd-test' if name=='fault-secrets' else 'cd-snoop'},
                         'data':{k:base64.b64encode(v if isinstance(v,bytes) else v.encode()).decode() for k,v in values.items()}})

    def shim(self, path):
        return {'apiVersion':'v1','kind':'Config','current-context':'default',
            'clusters':[{'name':'fixture','cluster':{'server':self.base+path,'certificate-authority-data':base64.b64encode((self.private/'ca.crt').read_bytes()).decode()}}],
            'users':[{'name':'fixture','user':{'token':(self.private/'token').read_text()}}],
            'contexts':[{'name':'default','context':{'cluster':'fixture','user':'fixture'}}]}

    def deploy(self):
        for side in ('monitor','target'):
            for ns in ('cd-snoop','cd-test'):
                self.apply(side,{'apiVersion':'v1','kind':'Namespace','metadata':{'name':ns}})
        ip,_=self.native_config('monitor')
        self.native_config('target')
        self.base=f'https://{ip}:30443'
        (self.private/'base').write_text(self.base)
        (self.private/'token').write_text('e2e-'+secrets.token_hex(16))
        run(['go','run','./test/kind/fixture','-mode','certs','-dir',self.private,'-ip',ip],timeout=120)
        self.secret('monitor','fault-secrets',{name:(self.private/name).read_bytes() for name in ('tls.crt','tls.key','token')} |
                    {'source.yaml':(self.private/'monitor-internal.yaml').read_bytes(),'target.yaml':(self.private/'target-internal.yaml').read_bytes()})
        self.apply('monitor',{'apiVersion':'v1','kind':'Pod','metadata':{'name':'fault','namespace':'cd-test','labels':{'app':'fault'}},
            'spec':{'automountServiceAccountToken':False,'terminationGracePeriodSeconds':5,'securityContext':{'runAsUser':0},
             'containers':[{'name':'fault','image':TOOLS,'imagePullPolicy':'Never','command':['/bin/sh','-c','while [ ! -f /tmp/fixture-ready ]; do sleep 1; done; exec /tmp/fixture -dir /secrets'],
              'securityContext':{'allowPrivilegeEscalation':False,'capabilities':{'drop':['ALL'],'add':['NET_ADMIN']}},
              'resources':{'requests':{'cpu':'50m','memory':'64Mi'},'limits':{'cpu':'1','memory':'512Mi'}},
              'readinessProbe':{'tcpSocket':{'port':8080},'periodSeconds':1},
              'volumeMounts':[{'name':'private','mountPath':'/secrets','readOnly':True},{'name':'tmp','mountPath':'/tmp'}]}],
             'volumes':[{'name':'private','secret':{'secretName':'fault-secrets','defaultMode':256}},{'name':'tmp','emptyDir':{}}]}})
        self.k('monitor','wait','pod/fault','-n','cd-test','--for=jsonpath={.status.phase}=Running','--timeout=90s',timeout=100)
        self.install_fixture()
        self.k('monitor','wait','pod/fault','-n','cd-test','--for=condition=Ready','--timeout=90s',timeout=100)
        self.apply('monitor',{'apiVersion':'v1','kind':'Service','metadata':{'name':'fault','namespace':'cd-test'},'spec':{'type':'NodePort','selector':{'app':'fault'},'ports':[{'port':8443,'targetPort':8443,'nodePort':30443}]}})
        self.connect()
        configs={'source.yaml':json.dumps(self.shim('/source'))}
        for target in ('target','target-2','target-3','target-4'):
            configs[target+'.yaml']=json.dumps(self.shim('/management' if target in ('target-2','target-4') else '/direct'))
            configs['proxy-'+target+'.yaml']=json.dumps(self.shim('/k8s/clusters/c-test'))
        self.secret('monitor','kubeconfigs',configs)
        run(['helm','upgrade','--install','target-tools','chart/cd-snoop','-n','cd-snoop','--kubeconfig',self.private/'target.yaml',
             '--set','mode=collector','--set','fullnameOverride=target-tools','--set','collector.image.repository='+TOOLS.rsplit(':',1)[0],
             '--set','collector.image.tag='+TOOLS.rsplit(':',1)[1],'--set','collector.image.pullPolicy=Never','--wait','--timeout','120s'],timeout=140)
        self.apply('target',self.emitter('fake-agent','agent'))
        self.k('target','wait','pod/fake-agent','-n','cd-test','--for=condition=Ready','--timeout=60s',timeout=70)

    def install_fixture(self):
        self.k('monitor','cp','--no-preserve',str(self.directory/'fixture-linux'),'cd-test/fault:/tmp/fixture-upload',timeout=90)
        # Publish only after tar has closed the complete executable. Starting it
        # while kubectl cp is writing can terminate the copy on fast runners.
        self.k('monitor','exec','-n','cd-test','fault','--','mv','/tmp/fixture-upload','/tmp/fixture',timeout=30)
        self.k('monitor','exec','-n','cd-test','fault','--','touch','/tmp/fixture-ready',timeout=30)

    def start_forward(self):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
        self.forward_log=(self.directory/'port-forward.log').open('a')
        self.forward=subprocess.Popen(['kubectl','--kubeconfig',str(self.private/'monitor.yaml'),'-n','cd-test','port-forward','--address','127.0.0.1','pod/fault',f'{port}:8080'],stdout=self.forward_log,stderr=subprocess.STDOUT,cwd=ROOT)
        self.admin_url=f'http://127.0.0.1:{port}'

    def connect(self):
        self.base=(self.private/'base').read_text()
        if not self.forward:
            self.start_forward()
        def ready():
            if self.forward.poll() is not None:
                self.close()
                self.start_forward()
            return self.admin('/stats')
        wait_for(ready,45,'fixture admin forwarding')

    def admin(self, path, data=None):
        headers={'Authorization':'Bearer '+(self.private/'token').read_text()}
        body=None if data is None else json.dumps(data).encode()
        if body is not None:
            headers['Content-Type']='application/json'
        req=urllib.request.Request(self.admin_url+path, data=body,headers=headers,method='POST' if body is not None or path=='/reset' else 'GET')
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req,timeout=15) as response:
            text=response.read().decode()
        return json.loads(text) if text else True

    @staticmethod
    def emitter(name, platform):
        loop='while true; do if mv /tmp/lines /tmp/drain 2>/dev/null; then cat /tmp/drain; rm /tmp/drain; else echo "INFO fixture heartbeat"; fi; sleep 0.2; done'
        return {'apiVersion':'v1','kind':'Pod','metadata':{'name':name,'namespace':'cd-test','labels':{'app':'cd-source','platform':platform}},
                'spec':{'automountServiceAccountToken':False,'terminationGracePeriodSeconds':1,
                        'securityContext':{'runAsUser':10001,'runAsNonRoot':True},
                        'containers':[{'name':'source','image':TOOLS,'imagePullPolicy':'Never','command':['/bin/sh','-c',loop],
                         'securityContext':{'allowPrivilegeEscalation':False,'capabilities':{'drop':['ALL']}},
                         'resources':{'requests':{'cpu':'5m','memory':'16Mi'},'limits':{'cpu':'100m','memory':'32Mi'}}}]}}

    def values(self, case, platforms, overrides):
        ids={name:{'independentAccess':True} for name in ('target','target-2','target-3','target-4','new-target')}
        topology={name:{'proxyCluster':'proxy-'+name,'clusterID':'c-test','managementCluster':'source',
                       'serverNamespace':'cd-test','serverSelector':'app=fault','agentNamespace':'cd-test','agentSelector':'platform=agent'} for name in ('target','target-3')}
        v={'mode':'combined','image':{'repository':IMAGE.rsplit(':',1)[0],'tag':IMAGE.rsplit(':',1)[1],'pullPolicy':'Never'},
           'collector':{'image':{'repository':TOOLS.rsplit(':',1)[0],'tag':TOOLS.rsplit(':',1)[1],'pullPolicy':'Never'}},
           'kubeconfigs':{'secretName':'kubeconfigs'},'clusters':{'rescanInterval':'1s','identities':ids},
           'sources':[{'name':case.lower()+'-'+p,'cluster':'source','namespace':'cd-test','selector':'app=cd-source,platform='+p,'parser':p,'containers':['source']} for p in platforms],
           'controller':{'workers':2,'queueSize':32,'investigationTimeout':'15s','correlationWindow':'60s','incidentRetention':'2m','maxObservations':256},
           'watcher':{'retryMin':'100ms','retryMax':'1s','syncTimeout':'15s','initialTailLines':100},
           'parsing':{'idleTimeout':'500ms'},'diagnostics':{'commandTimeout':'5s','checkWorkers':4,'rancher':topology},
           'reporting':{'maxReportBytes':262144,'queueSize':256},
           'rules':[{'name':'openapi','category':'network-connectivity','workflow':'cluster-connectivity','matchAll':['/openapi/'],'matchAny':['unexpected EOF','timeout','connection reset']}]}
        for section,values in overrides.items():
            if isinstance(values,dict):
                v.setdefault(section,{}).update(values)
            else:
                v[section]=values
        return v

    def fresh(self, case, platforms=('argocd',), **overrides):
        existing=self.k('monitor','get','deployment','cd-snoop','-n','cd-snoop','-o','name',check=False)
        if existing.returncode==0:
            self.k('monitor','scale','deployment/cd-snoop','-n','cd-snoop','--replicas=0')
            self.k('monitor','wait','pod','-n','cd-snoop','-l','app.kubernetes.io/component=controller','--for=delete','--timeout=40s',timeout=50,check=False)
        self.k('monitor','delete','pod','argo','spin','-n','cd-test','--ignore-not-found','--wait=true','--timeout=30s',timeout=40)
        for name,p in (('argo','argocd'),('spin','spinnaker')):
            self.apply('monitor',self.emitter(name,p))
        self.k('monitor','wait','pod/argo','pod/spin','-n','cd-test','--for=condition=Ready','--timeout=60s',timeout=70)
        self.k('target','scale','deployment/target-tools-network-tools','-n','cd-snoop','--replicas=1')
        self.k('target','rollout','status','deployment/target-tools-network-tools','-n','cd-snoop','--timeout=60s',timeout=70)
        self.admin('/reset')
        if case=='E2E-22':
            self.k('monitor','patch','secret','kubeconfigs','-n','cd-snoop','--type=merge','-p',json.dumps({'data':{'new-target.yaml':None}}),sensitive=True)
        values=self.directory/'values.json';values.write_text(json.dumps(self.values(case,platforms,overrides)))
        run(['helm','upgrade','--install','cd-snoop','chart/cd-snoop','-n','cd-snoop','--kubeconfig',self.private/'monitor.yaml','-f',values,'--wait','--timeout','90s'],timeout=110)
        wait_for(lambda:self.metrics().get('cd_snoop_log_streams_active',0)>=len(platforms),45,'source log streams')
        self.current_case=case

    def emit(self, platform='argocd', target='target', count=1, message='/openapi/v2 unexpected EOF', endpoint=None):
        endpoint=self.base+('/management/openapi/v2' if target in ('target-2','target-4') else '/direct/openapi/v2') if endpoint is None else endpoint
        if platform=='argocd':
            lines=[json.dumps({'level':'error','cluster':target,'server':endpoint,'msg':message}) for _ in range(count)]
        else:
            lines=[f'2026-12-15 12:00:00.000 ERROR Clouddriver account={target} server={endpoint} {message}' for _ in range(count)]
        name={'argocd':'argo','spinnaker':'spin'}[platform]
        self.k('monitor','exec','-i',name,'-n','cd-test','--','/bin/sh','-c','cat > /tmp/next; mv /tmp/next /tmp/lines',data='\n'.join(lines)+'\n')

    def metrics(self):
        text=self.k('monitor','get','--raw','/api/v1/namespaces/cd-snoop/services/http:cd-snoop:9090/proxy/metrics',timeout=30).stdout
        return {key:float(value) for line in text.splitlines() if line and not line.startswith('#') for key,value in [line.rsplit(' ',1)]}

    def logs(self):
        return self.k('monitor','logs','deployment/cd-snoop','-n','cd-snoop','--tail=-1',check=False).stdout

    def reports(self):
        reports=[]
        for line in self.logs().splitlines():
            try:
                doc=json.loads(line)
            except json.JSONDecodeError:
                continue
            if doc.get('type')=='incident-report':
                reports.append(doc)
        return reports

    def report(self, predicate=lambda _:True, seconds=90):
        return wait_for(lambda:next((r for r in reversed(self.reports()) if predicate(r['incident'])),None),seconds,'incident evidence')

    @staticmethod
    def check(i, name):
        return next((c for c in i['Result'].get('Checks',[]) if c['Name']==name),{})

    def capture(self, name):
        directory=self.artifacts/name
        directory.mkdir(exist_ok=True)
        log=self.logs()
        for canary in self.canaries:
            log=log.replace(canary,'[REDACTED TEST CANARY]')
        (directory/'controller.jsonl').write_text(log)
        for side in ('monitor','target'):
            try:
                (directory/(side+'-pods.json')).write_text(self.k(side,'get','pods','-A','-o','json').stdout)
            except (RuntimeError,subprocess.TimeoutExpired):
                pass
        try:
            (directory/'fixture-stats.json').write_text(json.dumps(self.admin('/stats'),indent=2))
        except Exception:
            pass

    def close(self):
        if self.forward:
            self.forward.terminate()
            try:
                self.forward.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.forward.kill();self.forward.wait()
            self.forward_log.close()
            self.forward=None


def require(condition, explanation):
    if not condition:
        raise AssertionError(explanation)


def loss_transfer_evidence(incident):
    # Require a real OpenAPI body from the faulted channel, not an unrelated
    # successful /version check. TCP may recover and legitimately return 200.
    return any(c.get('Name') in ('direct/openapi/v2','direct/openapi/v3','proxy/openapi/v2','proxy/openapi/v3')
               and c.get('Bytes',0)>=256*1024 and c.get('Duration',0)>0
               for c in incident['Result']['Checks'])


def scenarios(h):
    def simple(platform):
        h.fresh('E2E-02' if platform=='spinnaker' else 'E2E-03',(platform,))
        h.emit(platform)
        r=h.report();i=r['incident']
        require(h.check(i,'direct/version').get('Outcome')=='pass','authenticated actual target API check did not pass')
        require(any(c.get('Perspective')=='separate-collector-pod' and c.get('Pod') and c.get('Outcome')=='pass' for c in i['Result']['Checks']),'real collector execution evidence absent')
        started=min(c['Started'] for c in i['Result']['Checks'] if c.get('Started') and not c['Started'].startswith('0001'))
        delta=datetime.datetime.fromisoformat(started.replace('Z','+00:00'))-datetime.datetime.fromisoformat(i['FirstSeen'].replace('Z','+00:00'))
        require(delta.total_seconds()<5,'leading edge waited instead of scheduling immediately')
        require(i['Observations'][0]['component']==('clouddriver' if platform=='spinnaker' else 'application-controller'),'wrong platform context')

    def healthy():
        h.fresh('E2E-01');wait_for(lambda:h.metrics().get('cd_snoop_records_received_total',0)>5,15,'healthy records');time.sleep(1)
        require(not h.reports(),'healthy logs produced an incident')

    def proxy_failure():
        for fault in ('gateway','gateway504'):
            h.fresh('E2E-04-'+fault);h.admin('/profile',{'proxy':fault});h.emit(endpoint=h.base+'/k8s/clusters/c-test/openapi/v2')
            i=h.report()['incident'];require(i['Result']['Classification']=='suspected_proxy_or_tunnel','proxy/direct comparison missing')
            require(h.check(i,'proxy/openapi/v2').get('StatusCode') in (502,504),'gateway status missing')
            h.capture('E2E-04-'+fault)

    def downstream():
        h.fresh('E2E-05');started=time.monotonic();h.admin('/profile',{'direct':'outage','proxy':'outage','outageSeconds':15});h.emit()
        i=h.report()['incident'];require(i['Result']['Classification']=='suspected_downstream_or_shared_network','downstream path was not isolated')
        require(h.admin('/stats')['resets']>0,'outage did not break real connections')
        remaining=15-(time.monotonic()-started)
        if remaining>0:
            time.sleep(remaining)

    def packet_loss():
        for loss in (5,10):
            h.fresh(f'E2E-06-loss-{loss}');h.admin('/profile',{'payloadBytes':256*1024});h.admin('/netem',FAULT_PROFILES[f'packet-loss-{loss}'])
            try:
                # Actual collector traffic must traverse the pod egress qdisc.
                pod=json.loads(h.k('monitor','get','pods','-n','cd-snoop','-l','app=cd-snoop-network-tools','-o','json').stdout)['items'][0]['metadata']['name']
                h.k('monitor','cp','--no-preserve',str(h.private/'ca.crt'),f'cd-snoop/{pod}:/tmp/e2e-ca.crt')
                h.k('monitor','exec',pod,'-n','cd-snoop','--','curl','--cacert','/tmp/e2e-ca.crt','--max-time','45','-s','-o','/dev/null',h.base+'/payload',timeout=55)
                h.emit();i=h.report()['incident'];stats=h.admin('/stats')
                drops=sum(int(n) for n in re.findall(r'dropped (\d+)',stats['netem']))
                require(drops>0,'tc configured but no packets actually dropped')
                require(loss_transfer_evidence(i),'no measured OpenAPI transfer evidence from the faulted channel')
                h.capture(f'E2E-06-loss-{loss}')
            finally:
                h.admin('/reset')
        h.fresh('E2E-06-latency');h.admin('/netem',FAULT_PROFILES['latency-jitter'])
        try:
            h.emit();i=h.report()['incident']
            require(any(c.get('TTFB',0)>=350_000_000 for c in i['Result']['Checks']),'500ms delay did not affect measured network traffic')
            require('delay' in h.admin('/stats')['netem'],'latency qdisc evidence absent')
            h.capture('E2E-06-latency')
        finally:
            h.admin('/reset')

        h.fresh('E2E-06-bandwidth');h.admin('/profile',{'payloadBytes':32768});h.admin('/netem',FAULT_PROFILES['optional-bandwidth'])
        try:
            h.emit();i=h.report()['incident']
            require('rate' in h.admin('/stats')['netem'],'bandwidth qdisc absent')
            require(any(c.get('Transfer',0)>100_000_000 for c in i['Result']['Checks']),'bandwidth cap had no measured transfer effect')
            h.capture('E2E-06-bandwidth')
        finally:
            h.admin('/reset')

    def reset():
        h.fresh('E2E-07');h.admin('/profile',{'proxy':'reset'});h.emit();i=h.report()['incident']
        require(h.check(i,'proxy/openapi/v2').get('Outcome')=='fail' and h.admin('/stats')['resets']>0,'real reset not detected')

    def slow():
        h.fresh('E2E-08');h.admin('/profile',{'direct':'slow','delayMS':500});h.emit();i=h.report()['incident']
        require(h.check(i,'direct/openapi/v2').get('Transfer',0)>=450_000_000,'slow body transfer timing absent')

    def partial():
        h.fresh('E2E-09');h.admin('/profile',{'direct':'partial'});h.emit();i=h.report()['incident'];c=h.check(i,'direct/openapi/v2')
        require(c.get('Outcome')=='fail' and c.get('Detail')=='incomplete response transfer' and c.get('Bytes')==128,'partial transfer was not detected')

    def burst():
        h.fresh('E2E-10');h.emit(count=100);r=h.report(lambda i:i['Count']==100)
        time.sleep(.5);reports=h.reports();require(len({r['incident']['ID'] for r in reports})==1,'burst created duplicate incidents')
        require(h.metrics().get('cd_snoop_investigations_started_total')==1,'burst restarted investigation')

    def both():
        h.fresh('E2E-11',('argocd','spinnaker'));h.emit('argocd');h.emit('spinnaker');i=h.report(lambda i:i['Count']==2)['incident']
        require({o['component'] for o in i['Observations']}=={'clouddriver','application-controller'},'platform evidence not retained')
        require(h.metrics()['cd_snoop_investigations_started_total']==1,'cross-platform duplicate investigation')

    def replacement():
        h.fresh('E2E-12');h.emit();h.report();old=json.loads(h.k('monitor','get','pod','argo','-n','cd-test','-o','json').stdout)['metadata']['uid']
        h.k('monitor','delete','pod/argo','-n','cd-test','--wait=true');h.apply('monitor',h.emitter('argo','argocd'));h.k('monitor','wait','pod/argo','-n','cd-test','--for=condition=Ready','--timeout=60s',timeout=70)
        h.emit(target='target-2');i=h.report(lambda i:i['Observations'][0]['targetCluster']=='target-2')['incident']
        require(i['Observations'][0]['sourcePodUID']!=old,'replacement pod evidence retained stale UID')

    def disconnect():
        h.fresh('E2E-13');h.emit();h.report();baseline=h.metrics().get('cd_snoop_log_stream_errors_total',0)
        h.admin('/profile',{'cutLog':True});wait_for(lambda:h.admin('/stats')['disconnects']>0,15,'forced source log disconnect')
        wait_for(lambda:h.metrics().get('cd_snoop_log_stream_errors_total',0)>baseline,15,'watcher reconnection')
        h.emit();i=h.report(lambda i:i['Count']>=2)['incident'];time.sleep(.5)
        require(i['Count']==2 and max(r['incident']['Count'] for r in h.reports())==2,'replay duplicated observations')

    def restart():
        h.fresh('E2E-14');h.emit();r=h.report();session=r['sessionID'];h.k('monitor','rollout','restart','deployment/cd-snoop','-n','cd-snoop');h.k('monitor','rollout','status','deployment/cd-snoop','-n','cd-snoop','--timeout=90s',timeout=100)
        h.emit(target='target-2');r=h.report(lambda i:i['Observations'][0]['targetCluster']=='target-2');require(r['sessionID']!=session,'controller restart did not create fresh monitoring session')

    def missing_collector():
        h.fresh('E2E-15');h.k('target','scale','deployment/target-tools-network-tools','-n','cd-snoop','--replicas=0');h.k('target','wait','pod','-n','cd-snoop','-l','app=cd-snoop-network-tools','--for=delete','--timeout=60s',timeout=70,check=False)
        h.emit();i=h.report()['incident'];require(i['Result']['Partial'] and any(c['Outcome']=='unavailable' and 'collector' in c['Name'] for c in i['Result']['Checks']),'missing collector did not yield partial report')

    def timeout():
        h.fresh('E2E-16',controller={'workers':1,'investigationTimeout':'1s'});h.admin('/profile',{'direct':'hold','proxy':'hold','delayMS':5000});h.emit();i=h.report()['incident'];require(i['Result']['Reason']=='timeout','investigation timeout not enforced')
        h.admin('/profile',{});h.emit(target='target-2');next_report=h.report(lambda i:i['Observations'][0]['targetCluster']=='target-2')
        require(h.check(next_report['incident'],'direct/version').get('Outcome')=='pass','released worker did not run the next investigation')
        m=h.metrics();require(m['cd_snoop_investigations_completed_total']==2 and m['cd_snoop_queue_depth']==0,'timed out worker capacity not released')

    def concurrency():
        h.fresh('E2E-17',controller={'workers':2,'investigationTimeout':'12s'},diagnostics={'checkWorkers':1});h.admin('/profile',{'direct':'hold','proxy':'hold','delayMS':2000})
        for target in ('target','target-2','target-3','target-4'):
            h.emit(target=target);wait_for(lambda:h.metrics().get('cd_snoop_events_detected_total',0)>=('target','target-2','target-3','target-4').index(target)+1,15,'concurrent event ingestion')
        observed_full=False;deadline=time.monotonic()+90
        while time.monotonic()<deadline:
            m=h.metrics();active=m.get('cd_snoop_incidents{state="investigating"}',0)
            require(active<=2,'investigations exceeded worker limit')
            observed_full|=active==2 and m.get('cd_snoop_queue_depth',0)>0
            if m['cd_snoop_investigations_completed_total']>=4:
                break
            time.sleep(.2)
        require(observed_full and h.metrics()['cd_snoop_investigations_completed_total']==4,'concurrency queue was not exercised/drained')

    def unauthorized():
        rules=[{'name':'denied','category':'network','workflow':'sh -c touch /tmp/unauthorized','matchAll':['/openapi/'],'matchAny':['unexpected EOF']}]
        h.fresh('E2E-18',rules=rules);h.emit(message='/openapi/v2 unexpected EOF command="sh -c touch /tmp/unauthorized"');i=h.report()['incident']
        require(i['Result']['Checks'][0]['Outcome']=='unsupported' and h.admin('/stats')['execs']==0,'unauthorized workflow reached exec')
        h.k('target','exec','deployment/target-tools-network-tools','-n','cd-snoop','--','test','!','-e','/tmp/unauthorized')

    def endpoint():
        h.fresh('E2E-19');h.emit(endpoint='https://not-allowlisted.invalid/openapi/v2');i=h.report()['incident']
        require(i['Result']['Checks'][0]['Name']=='target-validation' and h.admin('/stats')['execs']==0,'invalid endpoint was executed')
        require(not any('/direct/' in p for p in h.admin('/stats')['requests']),'invalid target caused API probing')

    def redact():
        h.fresh('E2E-20');h.emit(message=f'/openapi/v2 unexpected EOF Authorization: Bearer {CANARY} token={CANARY} https://user:{CANARY}@api.invalid/path?token={CANARY}')
        r=h.report();require(CANARY not in json.dumps(r) and CANARY not in h.logs(),'sensitive canary leaked into report/log output')
        require('[REDACTED' in json.dumps(r),'redaction evidence absent')

    def recovered():
        h.fresh('E2E-21');h.admin('/profile',{'proxy':'gateway'})
        pod=json.loads(h.k('monitor','get','pods','-n','cd-snoop','-l','app=cd-snoop-network-tools','-o','json').stdout)['items'][0]['metadata']['name']
        h.k('monitor','cp','--no-preserve',str(h.private/'ca.crt'),f'cd-snoop/{pod}:/tmp/e2e-ca.crt')
        h.k('monitor','exec','-i',pod,'-n','cd-snoop','--','/bin/sh','-c','cat > /tmp/e2e-header',data='Authorization: Bearer '+(h.private/'token').read_text()+'\n',sensitive=True)
        try:
            status=h.k('monitor','exec',pod,'-n','cd-snoop','--','curl','--cacert','/tmp/e2e-ca.crt','--header','@/tmp/e2e-header','--max-time','10','-s','-o','/dev/null','--write-out','%{http_code}',h.base+'/k8s/clusters/c-test/openapi/v2').stdout
            require(status=='502','prior transient failure was not actually observed')
        finally:
            h.k('monitor','exec',pod,'-n','cd-snoop','--','rm','-f','/tmp/e2e-header')
        h.admin('/profile',{});h.emit();i=h.report()['incident']
        require(i['Result']['Classification']=='transient_or_inconclusive','healthy later probes claimed original cause/resolution')
        require(h.check(i,'proxy/openapi/v2').get('Outcome')=='pass','recovery probe did not pass')
        require(h.admin('/stats')['profile']['proxy']=='','fault was not cleared before investigation')

    def addition():
        h.fresh('E2E-22');h.emit(target='new-target',endpoint='');before=h.report();require(before['incident']['Observations'][0]['targetCluster']=='','target unexpectedly existed before addition')
        original=json.loads(h.k('monitor','get','secret','kubeconfigs','-n','cd-snoop','-o','json',sensitive=True).stdout)
        original['data']['new-target.yaml']=base64.b64encode((h.private/'target-internal.yaml').read_bytes()).decode()
        h.secret('monitor','kubeconfigs',{k:base64.b64decode(v) for k,v in original['data'].items()})
        # Emit new observations until the kubelet projection and registry rescan see it.
        deadline=time.monotonic()+120;found=None
        while time.monotonic()<deadline:
            h.emit(target='new-target',endpoint='');time.sleep(2)
            found=next((r for r in reversed(h.reports()) if r['incident']['Observations'][0]['targetCluster']=='new-target' and h.check(r['incident'],'direct/version').get('Outcome')=='pass'),None)
            if found:
                break
        require(found is not None and found['sessionID']==before['sessionID'],'registry addition required restart or did not produce authenticated evidence')

    return {'E2E-01':healthy,'E2E-02':lambda:simple('spinnaker'),'E2E-03':lambda:simple('argocd'),
            'E2E-04':proxy_failure,'E2E-05':downstream,'E2E-06':packet_loss,'E2E-07':reset,'E2E-08':slow,
            'E2E-09':partial,'E2E-10':burst,'E2E-11':both,'E2E-12':replacement,'E2E-13':disconnect,
            'E2E-14':restart,'E2E-15':missing_collector,'E2E-16':timeout,'E2E-17':concurrency,
            'E2E-18':unauthorized,'E2E-19':endpoint,'E2E-20':redact,'E2E-21':recovered,'E2E-22':addition}


def tests(h):
    h.connect()
    cases=scenarios(h)
    selected=os.environ.get('KIND_CASES','').split(',') if os.environ.get('KIND_CASES') else list(cases)
    unknown=set(selected)-set(cases)
    if unknown:
        raise RuntimeError('unknown scenarios: '+','.join(sorted(unknown)))
    suite=ET.Element('testsuite',name='cd-snoop-two-cluster-kind',tests=str(len(selected)))
    outcomes=[]
    try:
        for name in selected:
            print('RUN '+name,flush=True);started=time.monotonic();case=ET.SubElement(suite,'testcase',name=name)
            try:
                cases[name]()
                outcomes.append({'id':name,'passed':True});print('PASS '+name,flush=True)
            except Exception as err:
                detail=str(err).replace(CANARY,'[REDACTED TEST CANARY]')
                ET.SubElement(case,'failure',message=detail).text=detail
                outcomes.append({'id':name,'passed':False,'error':detail});print('FAIL '+name+': '+detail,flush=True)
            finally:
                case.set('time',str(round(time.monotonic()-started,3)))
                h.capture(name)
                with contextlib.suppress(Exception):
                    h.admin('/reset')
            if not outcomes[-1]['passed'] and os.environ.get('KIND_FAIL_FAST')=='1':
                break
    finally:
        suite.set('tests',str(len(outcomes)))
        suite.set('failures',str(sum(not x['passed'] for x in outcomes)))
        ET.ElementTree(suite).write(h.artifacts/'junit.xml',encoding='unicode')
        (h.artifacts/'results.json').write_text(json.dumps(outcomes,indent=2))
    require(all(x['passed'] for x in outcomes) and len(outcomes)==len(selected),'KIND acceptance scenarios failed; see sanitized artifacts')


def down():
    if not ACTIVE.exists():
        return
    state=load_state()
    failures=[]
    for side,name in state['clusters'].items():
        result=run([KIND,'delete','cluster','--name',name,'--kubeconfig',Path(state['directory'])/'private'/(side+'.yaml')],timeout=120,check=False)
        if result.returncode:
            failures.append(name)
    if failures:
        raise RuntimeError('could not delete owned clusters: '+','.join(failures))
    shutil.rmtree(Path(state['directory'])/'private',ignore_errors=True)
    ACTIVE.unlink()


def main():
    def interrupted(signum, frame):
        raise KeyboardInterrupt("KIND lifecycle interrupted")
    signal.signal(signal.SIGTERM, interrupted)
    os.umask(0o077)
    command=sys.argv[1] if len(sys.argv)>1 else 'e2e'
    h=None
    failed=False
    try:
        if command in ('up','e2e'):
            up()
        if command=='down':
            down();return
        if command in ('load','deploy','test','e2e'):
            h=Harness()
        if command=='e2e':
            env=dict(os.environ,BUILDX_CONFIG=str(ROOT/'.cache/buildx'),BUILDX_NO_DEFAULT_ATTESTATIONS='1')
            run(['make','images','IMAGE='+IMAGE,'TOOLS_IMAGE='+TOOLS],timeout=900,env=env)
        if command in ('load','e2e'):
            h.load_images()
        if command in ('deploy','e2e'):
            h.deploy()
        if command in ('test','e2e'):
            tests(h)
    except BaseException:
        failed=True
        raise
    finally:
        if h:
            if failed:
                with contextlib.suppress(Exception):
                    h.capture('failure')
            with contextlib.suppress(Exception):
                if h.admin_url:
                    h.admin('/reset')
            h.close()
        if command=='e2e' and ACTIVE.exists() and not (failed and os.environ.get('KIND_KEEP_ON_FAILURE')=='1'):
            down()

if __name__=='__main__':
    main()
