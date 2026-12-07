import json, os, socket, struct, time, urllib.request
from datetime import datetime, timezone
from uuid import uuid4

import paho.mqtt.client as mqtt
VERSION = '0.1.9'
BASE='wilo/circuit_c'
# (key, name, function, register, unit, scale, invalid)
DIAG=[('command','Commande Modbus brute',3,40,None,1,65535),('timer','Mode commande locale brut',3,300,None,1,65535),('effective','Commande effective brute',4,402,None,1,65535),('status','Etat fonctionnement brut',4,404,None,1,65535),('rpm','Vitesse moteur',4,7,'rpm',1,65535),('power','Puissance électrique',4,4,'W',1,65535),('setpoint','Consigne relative effective',4,400,'%',0.5,32767),('mode','Mode régulation brut',4,10,None,1,65535)]
DIAG += [
    ("head","Hauteur manométrique",4,1,"m",0.1,65535),
    ("flow","Débit estimé",4,2,"m³/h",0.1,65535),
    ("water_temp","Température eau",4,8,"°C",0.1,65535),
    ("current","Intensité électrique",4,6,"A",0.1,65535),
    ("fault","Code défaut Wilo",4,940,None,1,-1),
    ("error_type","Type défaut brut",4,36,None,1,-1),
    ("pump_status","Etat pompe détaillé brut",4,38,None,1,-1),
    ("energy","Energie électrique cumulée",4,3,"kWh",1,65535),
    ("hours","Heures fonctionnement",4,5,"h",10,65535),
    ("rpm_max","Vitesse maximale",4,18,"rpm",1,65535),
    ("rpm_min","Vitesse minimale",4,19,"rpm",1,65535),
    ("head_max_c","Hauteur max pression constante",4,20,"m",0.1,65535),
    ("head_min_c","Hauteur min pression constante",4,21,"m",0.1,65535),
    ("head_max_v","Hauteur max pression variable",4,22,"m",0.1,65535),
    ("head_min_v","Hauteur min pression variable",4,23,"m",0.1,65535),
    ("flow_max","Débit maximum",4,24,"m³/h",0.1,65535),
    ("flow_min","Débit minimum",4,25,"m³/h",0.1,65535),
    ("power_max","Puissance électrique maximale",4,28,"W",1,65535),
    ("service","Message entretien brut",4,35,None,1,-1),
    ("error_message","Message défaut brut",4,37,None,1,-1),
    ("diagnostics","Diagnostic état brut",4,39,None,1,-1),
    ("module_type","Module pompe brut",4,16,None,1,-1),
    ("pump_type","Type pompe brut",4,17,None,1,255),
    ("pump_can","Type CAN pompe brut",4,740,None,1,65535),
    ("supported_errors","Masque défauts supportés",4,26,None,1,-1),
    ("supported_service","Masque entretien supporté",4,27,None,1,-1),
    ("setpoint_bus","Consigne bus relative",3,1,"%",0.5,32767),
    ("control_bus","Mode régulation bus brut",3,42,None,1,255),
    ("temp_min_cfg","Limite température régulation min brute",3,44,None,1,65535),
    ("temp_max_cfg","Limite température régulation max brute",3,45,None,1,65535),
    ("head_min_cfg","Consigne pression min brute",3,46,None,1,65535),
    ("head_max_cfg","Consigne pression max brute",3,47,None,1,65535),
    ("heartbeat","Compteur vie module",4,500,None,1,4294967295),
    ("hours_dp","Heures fonctionnement système",4,9,"h",10,65535),
    ("pid_kp","PID Kp brut",3,408,None,1,32767),
    ("pid_ti","PID Ti brut",3,409,None,1,32767),
    ("pid_td","PID Td brut",3,410,None,1,32767),
]
FAST = {'command','timer','effective','status','rpm','power','setpoint','mode','head','flow','water_temp','current','fault','error_type','pump_status'}
def read_register(host,port,unit,address,timeout=3,function=4,count=1):
    # Only read functions 03 and 04 are permitted here.
    if function not in (3,4): raise ValueError('Read function required')
    request=struct.pack('>HHHBBHH',1,0,6,unit,function,address,count)
    def exact(sock,n):
        data=b''
        while len(data)<n:
            part=sock.recv(n-len(data))
            if not part: raise ConnectionError('EOF')
            data+=part
        return data
    with socket.create_connection((host,port),timeout) as s:
        s.settimeout(timeout); s.sendall(request)
        tid,pid,length,uid=struct.unpack('>HHHB',exact(s,7))
        if (tid,pid,uid)!=(1,0,unit) or not 2<=length<=254: raise ValueError('MBAP invalid')
        pdu=exact(s,length-1)
        if pdu[0]==function+128: raise ValueError(f'Modbus exception {pdu[1]}')
        if len(pdu)!=2+2*count or pdu[:2]!=bytes((function,2*count)): raise ValueError('Invalid response')
        return int.from_bytes(pdu[2:],'big')
def mirror_local_settings_once(cfg):
    """Explicit, one-shot Wilo IF startup-memory synchronization.
    Wilo Automation, 2014-01-03, section 3.1, IF module 2097808.
    Enter RESET (HR300=4), store explicit nominal head in HR1, preserve HR40 and mirror IR10->HR42.
    IR400 varies with duty point and is not a reliable nominal local setpoint.
    Restore MANUAL after synchronization to clear the bus timer warning.
    """
    token = cfg.get('memorisation_id', 'off').strip()
    if token == 'off' or not token:
        return
    import hashlib
    marker = '/data/wilo_mirror_' + hashlib.sha256(token.encode()).hexdigest()
    try:
        # Consume BEFORE any access: no replay after crash, reboot or failure.
        with open(marker, 'x') as out:
            out.write('attempted\n')
            out.flush()
            os.fsync(out.fileno())
    except FileExistsError:
        print('Memorisation: demande deja consommee; lecture seule.', flush=True)
        return
    except OSError as e:
        print(f'Memorisation refusee: impossible de journaliser: {e}', flush=True)
        return
    def read(fn, reg):
        return read_register(cfg['host'], cfg['port'], cfg['unit'],
                             reg + cfg['offset'], function=fn)
    def write(reg, value):
        # Exact allowlist for this maintenance operation. No ON/OFF change.
        if (reg == 1 and 1 <= value <= 200) or (reg == 42 and value == 4) or (reg == 300 and value in (4, 5)):
            addr = reg + cfg['offset']
        else:
            raise ValueError('Ecriture interdite')
        request = struct.pack('>HHHBBHH', 1, 0, 6, cfg['unit'], 6, addr, value)
        with socket.create_connection((cfg['host'], cfg['port']), 3) as sock:
            sock.settimeout(3)
            sock.sendall(request)
            reply = b''
            while len(reply) < len(request):
                chunk = sock.recv(len(request) - len(reply))
                if not chunk:
                    raise ConnectionError('EOF')
                reply += chunk
            if reply != request:
                raise ValueError('Reponse FC06 inattendue')
        if read(3, reg) != value:
            raise ValueError(f'HR{reg}: verification apres ecriture en echec')
    try:
        expected = int(cfg.get('memorisation_consigne_brute', 0))
        if expected != 129 or read(4, 22) != 70:
            raise ValueError('Maintenance limitee a 4,5 m nominal sur pompe 7 m (HR1=129)')
        def snapshot():
            return (read(3, 300), read(4, 10), read(4, 402), read(3, 40))
        target = (4, 4, 9, 9)
        manual = (5, 4, 9, 9)
        initial = snapshot()
        if initial not in (manual, target) or snapshot() != initial:
            raise ValueError('Preconditions non remplies: MANUAL/RESET, delta-p-v, ON sans modification HR40')
        before = (read(3, 1), read(3, 42))
        print(f'Memorisation: avant HR1={before[0]}, HR42={before[1]}; cible {expected}, 4; HR40=9 conserve', flush=True)
        if before == (expected, 4):
            if initial == target:
                write(300, 5)
            if snapshot() != manual or (read(3, 1), read(3, 42)) != (expected, 4):
                raise ValueError('Verification MANUAL en echec')
            print('MANUAL confirme; HR1=129, HR42=4, HR40=9 preserves. Lecture seule.', flush=True)
            return
        if initial == manual:
            write(300, 4)
        if snapshot() != target:
            raise ValueError('RESET non confirme ou parametres actifs modifies; abandon')
        for reg, value in ((1, expected), (42, 4)):
            if snapshot() != target:
                raise ValueError('Reglage actif change pendant la memorisation')
            if read(3, reg) != value:
                write(reg, value)
        if snapshot() != target or (read(3, 1), read(3, 42)) != (expected, 4):
            raise ValueError('Verification finale en echec')
        write(300, 5)
        if snapshot() != manual or (read(3, 1), read(3, 42)) != (expected, 4):
            raise ValueError('Verification MANUAL en echec')
        print('Memorisation verifiee et MANUAL restaure; HR40 inchange. Lecture seule.', flush=True)
    except Exception as e:
        print(f'Memorisation interrompue (aucune relance automatique; HR300 et valeurs de demarrage eventuellement modifies; verifier ecran local): {e}', flush=True)

def main():
    with open('/data/options.json') as options:
        cfg=json.load(options)
    flow_session = uuid4().hex
    flow_sequence = 0
    mirror_local_settings_once(cfg)
    req=urllib.request.Request('http://supervisor/services/mqtt',headers={'Authorization':'Bearer '+os.environ['SUPERVISOR_TOKEN']})
    broker=json.load(urllib.request.urlopen(req,timeout=10))['data']
    c=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id='wilo_circuit_c')
    c.username_pw_set(broker['username'],broker['password']); c.will_set(BASE+'/availability','offline',qos=1,retain=True)
    def connected(client,userdata,flags,reason,properties):
        if reason.is_failure: return
        client.publish(BASE+'/availability','offline',qos=1,retain=True)
        for key,name,category in [('probe','Registre diagnostic 700','diagnostic'),('errors','Erreurs consécutives','diagnostic')]:
            payload={'name':name,'unique_id':'wilo_c_'+key,'state_topic':BASE+'/'+key,'entity_category':category,'device':{'identifiers':['wilo_circuit_c'],'name':'Wilo Circuit C','manufacturer':'Wilo'},'origin':{'name':'Wilo to MQTT','sw_version':VERSION}}
            if key=='probe': payload.update(availability_topic=BASE+'/availability',expire_after=60)
            client.publish('homeassistant/sensor/wilo_c/'+key+'/config',json.dumps(payload),qos=1,retain=True)
        for key,name,fn,reg,unit,scale,invalid in DIAG:
            payload={'name':name,'unique_id':'wilo_c_'+key,'state_topic':BASE+'/'+key,'availability_topic':BASE+'/'+key+'/availability','expire_after':max(90,cfg['interval']*4) if key in FAST else 600,'device':{'identifiers':['wilo_circuit_c'],'name':'Wilo Circuit C','manufacturer':'Wilo'},'origin':{'name':'Wilo to MQTT','sw_version':VERSION}}
            payload['entity_category']='diagnostic'
            if unit: payload['unit_of_measurement']=unit
            client.publish('homeassistant/sensor/wilo_c/'+key+'/config',json.dumps(payload),qos=1,retain=True)
            if key == 'flow':
                proof_config = {
                    'name': 'Preuve de débit', 'unique_id': 'wilo_c_flow_proof',
                    'default_entity_id': 'sensor.wilo_circuit_c_preuve_debit',
                    'state_topic': BASE+'/flow_proof', 'qos': 1,
                    'availability_topic': payload['availability_topic'],
                    'expire_after': payload['expire_after'], 'entity_category': 'diagnostic',
                    'device': payload['device'], 'origin': payload['origin'],
                }
                client.publish('homeassistant/sensor/wilo_c/flow_proof/config',
                               json.dumps(proof_config), qos=1, retain=True)
    c.on_connect=connected;c.connect(broker['host'],broker['port']);c.loop_start()
    errors=0
    next_slow=0
    try:
        while True:
            try:
                value=read_register(cfg['host'],cfg['port'],cfg['unit'],700+cfg['offset']);errors=0
                c.publish(BASE+'/probe',str(value),qos=1);c.publish(BASE+'/availability','online',qos=1,retain=True)
            except (OSError,ValueError) as e:
                errors+=1;print(f'Modbus: {e}',flush=True);c.publish(BASE+'/availability','offline',qos=1,retain=True)
            if errors==0:
                slow_due=time.monotonic()>=next_slow
                if slow_due: next_slow=time.monotonic()+120
                for key,name,fn,reg,unit,scale,invalid in DIAG:
                    if key not in FAST and not slow_due: continue
                    try:
                        raw=read_register(cfg['host'],cfg['port'],cfg['unit'],reg+cfg['offset'],function=fn,count=2 if key=='heartbeat' else 1)
                        if raw==invalid or (key=='flow' and raw==9999): raise ValueError('Invalid sentinel')
                        if key == 'flow':
                            acquired_at = datetime.now(timezone.utc).isoformat(timespec='microseconds').replace('+00:00', 'Z')
                            flow_sequence += 1
                        if key in ('setpoint','setpoint_bus') and raw>=32768: raw-=65536
                        value=round(raw*scale-273.15,2) if key=='water_temp' else round(raw*scale,3)
                        c.publish(BASE+'/'+key,str(value),qos=1)
                        c.publish(BASE+'/'+key+'/availability','online',qos=1,retain=True)
                        if key == 'flow':
                            proof = {'value': value, 'acquired_at': acquired_at,
                                     'session': flow_session, 'sequence': flow_sequence}
                            c.publish(BASE+'/flow_proof', json.dumps(proof, separators=(',', ':')),
                                      qos=1, retain=False)
                    except (OSError,ValueError) as e:
                        c.publish(BASE+'/'+key+'/availability','offline',qos=1,retain=True)
                        print(f'{key} FC{fn} register {reg}: {e}',flush=True)
            else:
                for key,*_ in DIAG: c.publish(BASE+'/'+key+'/availability','offline',qos=1,retain=True)
            c.publish(BASE+'/errors',str(errors),qos=1);time.sleep(min(300,cfg['interval']*max(1,errors)))
    finally:
        c.publish(BASE+'/availability','offline',qos=1,retain=True);c.disconnect();c.loop_stop()
if __name__=='__main__': main()
