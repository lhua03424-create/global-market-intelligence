"""One native FED GET, then conditional project requests. No arbitrary URLs."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.request
from . import official_calendar as cal, calendar_network as net

UA = 'GlobalMarketIntelligence/1.0'
MAX_BYTES = 2 * 1024 * 1024
WRITEOUT = '%{http_code}|%{http_connect}'

def native_tool():
    curl = shutil.which('curl.exe')
    if curl:
        try:
            r = subprocess.run([curl,'--disable','--version'],stdout=subprocess.PIPE,
                               stderr=subprocess.DEVNULL,timeout=5,shell=False)
            text = r.stdout[:4096].decode('ascii',errors='ignore')
            backend = next((x for x in ('Schannel','OpenSSL','LibreSSL','GnuTLS') if x in text),'unknown')
            version = re.search(r'^curl ([0-9.]+)',text)
            return curl, {'tool':'curl.exe','tls_backend':backend,'version':version[1] if version else 'unknown'}
        except (OSError,subprocess.TimeoutExpired):
            return curl, {'tool':'curl.exe','tls_backend':'unknown','version':'unknown'}
    powershell = shutil.which('powershell.exe')
    if not powershell: raise ValueError('native_tool_unavailable')
    return powershell, {'tool':'powershell-dotnet','tls_backend':'Windows_Schannel_dotnet','version':'system'}

def environment():
    from .report_builder import offline_guard
    with offline_guard():
        _, tool = native_tool()
        proxies = urllib.request.getproxies()
        registry_proxy = False
        if sys.platform == 'win32':
            import winreg
            try:
                with winreg.OpenKey(winreg.HKEY_CURRENT_USER,r'Software\Microsoft\Windows\CurrentVersion\Internet Settings') as key:
                    registry_proxy = bool(winreg.QueryValueEx(key,'ProxyEnable')[0] and winreg.QueryValueEx(key,'ProxyServer')[0])
            except OSError: pass
        defaults = ssl.get_default_verify_paths()
        context, policy = net.policy()
        version = sys.getwindowsversion() if hasattr(sys,'getwindowsversion') else None
        return {'recorded_at':cal.now(),'windows_version':'.'.join(str(x) for x in version[:3]) if version else 'not_windows',
                'python_version':sys.version.split()[0],'python_tls_backend':ssl.OPENSSL_VERSION,
                'native':tool,'windows_registry_proxy_present':registry_proxy,
                'python_proxy_detected':bool(proxies),'python_https_proxy_detected':bool(proxies.get('https')),
                'default_ca_file_exists':bool(defaults.cafile and Path(defaults.cafile).is_file()),
                'default_ca_directory_exists':bool(defaults.capath and Path(defaults.capath).is_dir()),
                'windows_certificate_store_available':hasattr(ssl,'enum_certificates'),
                'hostname_validation':context.check_hostname,'certificate_validation':context.verify_mode==ssl.CERT_REQUIRED,
                **policy}

def plan(source='FED'):
    if source != 'FED': raise ValueError('diagnostic_source_must_be_FED')
    return {'network_requests':0,'source':source,'native_url':cal.URLS['FED'],
            'conditional_python_urls':cal.URLS,'maximum_initial_requests':4,'redirects':0,'retries':0,
            'response_limit':MAX_BYTES,'environment':environment(),
            'notice':'Native body is temporary, never official evidence; HTTP errors stop without retries.'}

def curl_args(executable, destination):
    return [executable,'--disable','--silent','--request','GET','--user-agent',UA,
            '--proto','=https','--proto-redir','=https','--max-redirs','0','--retry','0',
            '--connect-timeout','20','--max-time','30','--max-filesize',str(MAX_BYTES),
            '--output',str(destination),'--write-out',WRITEOUT,'--url',cal.URLS['FED']]

def child_environment():
    # Same detected proxy settings as Python; values live in child memory only.
    # No --proxy arguments, no changes to Windows or the parent environment.
    env = os.environ.copy()
    for key in ('SSLKEYLOGFILE','OPENAI_API_KEY','GMI_SEC_USER_AGENT'):
        env.pop(key,None)
    proxies = urllib.request.getproxies()
    for key in ('http_proxy','https_proxy','all_proxy','no_proxy','HTTP_PROXY','HTTPS_PROXY','ALL_PROXY','NO_PROXY'):
        env.pop(key,None)
    for key in ('http','https','all','no'):
        if proxies.get(key): env[key+'_proxy'] = proxies[key]
    # Native trust store remains native: do not inject Python CA paths.
    return env

def native_fetch(tool=None):
    executable, metadata = tool or native_tool()
    result = {'source_code':'FED','stack':'native','started_at':cal.now(),'http_status':None,
              'response_received':False,'failure_stage':'UNKNOWN','safe_error_code':None,
              'byte_count':0,'sha256':None,'http_requests':1,'redirects_followed':0,
              'tls_verification':'enabled','network_mode':'system','proxy_detected':bool(urllib.request.getproxies().get('https')),
              'proxy_configuration_source':'python_system_detection_child_environment',
              **metadata}
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix='gmi-calendar-') as temp:
        body = Path(temp)/'body.bin'
        if metadata['tool']=='curl.exe':args=curl_args(executable,body)
        else:
            args=[executable,'-NoProfile','-NonInteractive','-File',str(Path(__file__).with_name('calendar_native.ps1')),
                  '-Destination',str(body)]
        try:
            process = subprocess.run(args,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,
                                     timeout=40,shell=False,env=child_environment())
            if len(process.stdout)>4096: raise ValueError('native_output_limit')
            output = process.stdout.decode('ascii',errors='ignore').strip()
            if metadata['tool']=='curl.exe':
                match = re.fullmatch(r'(\d{3})\|(\d{3})',output)
                status = int(match[1]) if match and int(match[1]) else None
                proxy_status = int(match[2]) if match and int(match[2]) else None
                result['proxy_connect_status'] = proxy_status
                code = process.returncode
                stage, error = {5:('PROXY','proxy_dns_failure'),6:('DNS','dns_failure'),7:('TCP','connection_failure'),
                               28:('UNKNOWN','timeout'),35:('TLS','tls_handshake_error'),
                               60:('TLS','certificate_verification_error'),63:('HTTP','response_too_large'),
                               77:('TLS','ca_configuration_error'),97:('PROXY','proxy_handshake_error')}.get(code,('UNKNOWN','native_error'))
                if proxy_status and proxy_status != 200:stage,error='PROXY','proxy_connect_error'
                if status:stage='HTTP';error=None if code==0 and 200<=status<300 else 'http_error' if code==0 else error
                if not match:stage,error='UNKNOWN','native_metadata_invalid'
            else:
                data=json.loads(output)
                status=data.get('http_status')
                stage=data.get('failure_stage','UNKNOWN');error=data.get('safe_error_code')
                if stage not in ('DNS','TCP','PROXY','TLS','HTTP','UNKNOWN'):raise ValueError('native_metadata_invalid')
                if error not in (None,'dns_failure','connection_failure','timeout','tls_handshake_error','certificate_verification_error','http_error','response_too_large','native_error'):
                    raise ValueError('native_metadata_invalid')
            if status is not None and (type(status) is not int or not 100<=status<=599):raise ValueError('native_metadata_invalid')
            result.update(http_status=status,response_received=status is not None,failure_stage=stage,safe_error_code=error)
        except subprocess.TimeoutExpired:result.update(safe_error_code='native_process_timeout')
        except (OSError,ValueError,TypeError):result.update(safe_error_code='native_execution_failed')
        if body.exists():
            size=body.stat().st_size
            result['byte_count']=size
            if size<=MAX_BYTES:result['sha256']=hashlib.sha256(body.read_bytes()).hexdigest()
            else:result['safe_error_code']='response_too_large'
        elif result['http_status']==200 and result['safe_error_code'] is None:
            result['safe_error_code']='native_body_missing'
        result['body_complete']=result['safe_error_code'] is None and result['http_status']==200
    result.update(temporary_body_deleted=True,finished_at=cal.now(),elapsed_seconds=round(time.monotonic()-started,3))
    return result

def diagnose(source='FED', root=None, native=None, python_fetch=None):
    if source!='FED': raise ValueError('diagnostic_source_must_be_FED')
    if net.mode()!='system': raise ValueError('diagnostic_requires_system_mode')
    from .runner import _os_collector_lock
    env = environment()
    outcome={'environment':env,'started_at':cal.now(),'native':None,'python':{},'openai_requests':0,
             'other_source_requests':0,'http_requests':0,'conclusion':'UNKNOWN_OUTCOME'}
    with _os_collector_lock(cal.path(root)):
        c=cal.connect(root)
        try:
            with c:
                c.execute('CREATE TABLE IF NOT EXISTS network_diagnostics(id INTEGER PRIMARY KEY, run_id INTEGER, phase TEXT, snapshot TEXT)')
                rid=c.execute('INSERT INTO network_diagnostics(phase,snapshot) VALUES(?,?)',('START',cal.pack(outcome))).lastrowid
            n=(native or native_fetch)();outcome['native']=n;outcome['http_requests']=1
            with c:c.execute('INSERT INTO network_diagnostics(run_id,phase,snapshot) VALUES(?,?,?)',(rid,'NATIVE',cal.pack(n)))
            if not n['response_received']:
                outcome['conclusion']='NATIVE_DID_NOT_REACH_TARGET_HTTP_PYTHON_NOT_TESTED'
            elif n['safe_error_code'] or n['http_status']!=200:
                outcome['conclusion']='NATIVE_HTTP_OR_SAFETY_BOUNDARY_STOP'
            else:
                result=cal.record_request(c,'FED',python_fetch,'system')
                outcome['python']['FED']=result;outcome['http_requests']+=1
                response=result['response']
                if response['error'] or response['http_status']!=200:
                    outcome['conclusion']='NATIVE_HTTP_PYTHON_TLS_DIFFERENCE' if response.get('failure_stage')=='TLS' else 'PYTHON_FAILED_EXTENSION_STOP'
                else:
                    outcome['conclusion']='BOTH_REACHED_HTTP_SINGLE_RUN_ONLY'
                    for code in ('ECB','EIA'):
                        outcome['python'][code]=cal.record_request(c,code,python_fetch,'system')
                        outcome['http_requests']+=1
            outcome['finished_at']=cal.now()
            with c:c.execute('INSERT INTO network_diagnostics(run_id,phase,snapshot) VALUES(?,?,?)',(rid,'FINISH',cal.pack(outcome)))
        finally:c.close()
    return outcome
