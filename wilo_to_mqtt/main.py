import json, os, socket, struct, time, urllib.request
from pathlib import Path
import paho.mqtt.client as mqtt
BASE='wilo/circuit_c'
# (key, name, function, register, unit, scale, invalid)
DIAG=[('command','Commande Modbus brute',3,40,None,1,65535),('timer','Mode commande locale brut',3,300,None,1,65535),('effective','Commande effective brute',4,402,None,1,65535),('status','Etat fonctionnement brut',4,404,None,1,65535),('rpm','Vitesse moteur',4,7,'rpm',1,65535),('power','Puissance électrique',4,4,'W',1,65535),('setpoint','Consigne relative effective',4,400,'%',0.5,32767),('mode','Mode régulation brut',4,10,None,1,65535)]
def read_register(host,port,unit,address,timeout=3,function=4):
    # Only read functions 03 and 04 are permitted here.
    if function not in (3,4): raise ValueError('Read function required')
    request=struct.pack('>HHHBBHH',1,0,6,unit,function,address,1)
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
        if len(pdu)!=4 or pdu[:2]!=bytes((function,2)): raise ValueError('Invalid response')
        return struct.unpack('>H',pdu[2:])[0]
def unlock_local_once(cfg):
    """Explicit, single commissioning command. Never automatically retried."""
    if not cfg.get('unlock_local_once', False):
        return
    if (cfg['host'], cfg['port'], cfg['unit'], cfg['offset']) != ('192.168.0.81', 502, 1, 0):
        print('Déverrouillage refusé : cible différente de la Wilo validée', flush=True)
        return
    marker=Path('/data/manual_unlock_attempted')
    if marker.exists():
        print('Déverrouillage déjà tenté ; aucune réémission', flush=True)
        return
    # Confirm the existing input register and exact module software version 1.15.
    if read_register(cfg['host'], cfg['port'], cfg['unit'], 700) != 271:
        print('Déverrouillage refusé : version module différente de 1.15', flush=True)
        return
    # FC06, zero-based register 300 = 5, manual local menu. No other write.
    request=struct.pack('>HHHBBHH', 2, 0, 6, 1, 6, 300, 5)
    with socket.create_connection((cfg['host'],cfg['port']),3) as s:
        s.settimeout(3)
        # Persist before send: uncertain replies cannot cause a repeated write.
        with marker.open('x') as f:
            f.write('attempted\n')
            f.flush()
            os.fsync(f.fileno())
        s.sendall(request)
        def exact(n):
            data=b''
            while len(data)<n:
                part=s.recv(n-len(data))
                if not part: raise ConnectionError('EOF')
                data+=part
            return data
        header=exact(7)
        tid,pid,length,uid=struct.unpack('>HHHB',header)
        if (tid,pid,uid)!=(2,0,1) or not 2<=length<=254:
            raise ValueError('MBAP invalid')
        pdu=exact(length-1)
        if header+pdu!=request:
            raise ValueError('Réponse FC06 inattendue : '+pdu.hex())
        print('Commande locale MANUAL (registre 300=5) confirmée par FC06. Vérifier ON et consigne à la molette.',flush=True)
def enable_normal_run_once(cfg):
    """Explicit, single commissioning command. Never automatically retried."""
    if not cfg.get('enable_normal_run_once', False):
        return
    if (cfg['host'], cfg['port'], cfg['unit'], cfg['offset']) != ('192.168.0.81', 502, 1, 0):
        print('Autorisation de marche refusé : cible différente de la Wilo validée', flush=True)
        return
    marker=Path('/data/normal_run_attempted')
    if marker.exists():
        print('Autorisation de marche déjà tenté ; aucune réémission', flush=True)
        return
    # Confirm the existing input register and exact module software version 1.15.
    if read_register(cfg['host'], cfg['port'], cfg['unit'], 700) != 271:
        print('Autorisation de marche refusé : version module différente de 1.15', flush=True)
        return
    if read_register(cfg['host'],cfg['port'],cfg['unit'],300,function=3)!=5 or read_register(cfg['host'],cfg['port'],cfg['unit'],402)!=8 or read_register(cfg['host'],cfg['port'],cfg['unit'],404)!=1:
        print('Autorisation refusée : état différent du diagnostic attendu',flush=True)
        return
    # Normal ON, not override, preserve all other settings.
    request=struct.pack('>HHHBBHH', 2, 0, 6, 1, 6, 40, 9)
    with socket.create_connection((cfg['host'],cfg['port']),3) as s:
        s.settimeout(3)
        # Persist before send: uncertain replies cannot cause a repeated write.
        with marker.open('x') as f:
            f.write('attempted\n')
            f.flush()
            os.fsync(f.fileno())
        s.sendall(request)
        def exact(n):
            data=b''
            while len(data)<n:
                part=s.recv(n-len(data))
                if not part: raise ConnectionError('EOF')
                data+=part
            return data
        header=exact(7)
        tid,pid,length,uid=struct.unpack('>HHHB',header)
        if (tid,pid,uid)!=(2,0,1) or not 2<=length<=254:
            raise ValueError('MBAP invalid')
        pdu=exact(length-1)
        if header+pdu!=request:
            raise ValueError('Réponse FC06 inattendue : '+pdu.hex())
        print('Marche normale (registre 40=9) confirmée par FC06. Vérifier la vitesse et la consigne locale.',flush=True)
def main():
    cfg=json.load(open('/data/options.json'))
    try:
        unlock_local_once(cfg)
        enable_normal_run_once(cfg)
    except (OSError,ValueError) as e:
        print(f'Déverrouillage non confirmé : {e}. Aucune relance automatique après envoi.', flush=True)
    req=urllib.request.Request('http://supervisor/services/mqtt',headers={'Authorization':'Bearer '+os.environ['SUPERVISOR_TOKEN']})
    broker=json.load(urllib.request.urlopen(req,timeout=10))['data']
    c=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id='wilo_circuit_c')
    c.username_pw_set(broker['username'],broker['password']); c.will_set(BASE+'/availability','offline',qos=1,retain=True)
    def connected(client,userdata,flags,reason,properties):
        if reason.is_failure: return
        client.publish(BASE+'/availability','offline',qos=1,retain=True)
        for key,name,category in [('probe','Registre diagnostic 700','diagnostic'),('errors','Erreurs consécutives','diagnostic')]:
            payload={'name':name,'unique_id':'wilo_c_'+key,'state_topic':BASE+'/'+key,'entity_category':category,'device':{'identifiers':['wilo_circuit_c'],'name':'Wilo Circuit C','manufacturer':'Wilo'},'origin':{'name':'Wilo to MQTT','sw_version':'0.1.3'}}
            if key=='probe': payload.update(availability_topic=BASE+'/availability',expire_after=60)
            client.publish('homeassistant/sensor/wilo_c/'+key+'/config',json.dumps(payload),qos=1,retain=True)
        for key,name,fn,reg,unit,scale,invalid in DIAG:
            payload={'name':name,'unique_id':'wilo_c_'+key,'state_topic':BASE+'/'+key,'availability_topic':BASE+'/'+key+'/availability','expire_after':max(60,cfg['interval']*3),'device':{'identifiers':['wilo_circuit_c'],'name':'Wilo Circuit C','manufacturer':'Wilo'},'origin':{'name':'Wilo to MQTT','sw_version':'0.1.3'}}
            if unit: payload['unit_of_measurement']=unit
            client.publish('homeassistant/sensor/wilo_c/'+key+'/config',json.dumps(payload),qos=1,retain=True)
    c.on_connect=connected;c.connect(broker['host'],broker['port']);c.loop_start()
    errors=0
    try:
        while True:
            try:
                value=read_register(cfg['host'],cfg['port'],cfg['unit'],700+cfg['offset']);errors=0
                c.publish(BASE+'/probe',str(value),qos=1);c.publish(BASE+'/availability','online',qos=1,retain=True)
            except (OSError,ValueError) as e:
                errors+=1;print(f'Modbus: {e}',flush=True);c.publish(BASE+'/availability','offline',qos=1,retain=True)
            if errors==0:
                for key,name,fn,reg,unit,scale,invalid in DIAG:
                    try:
                        raw=read_register(cfg['host'],cfg['port'],cfg['unit'],reg+cfg['offset'],function=fn)
                        if raw==invalid: raise ValueError('Invalid sentinel')
                        if key=='setpoint' and raw>=32768: raw-=65536
                        c.publish(BASE+'/'+key,str(raw*scale),qos=1)
                        c.publish(BASE+'/'+key+'/availability','online',qos=1,retain=True)
                    except (OSError,ValueError) as e:
                        c.publish(BASE+'/'+key+'/availability','offline',qos=1,retain=True)
                        print(f'{key} FC{fn} register {reg}: {e}',flush=True)
            else:
                for key,*_ in DIAG: c.publish(BASE+'/'+key+'/availability','offline',qos=1,retain=True)
            c.publish(BASE+'/errors',str(errors),qos=1);time.sleep(min(300,cfg['interval']*max(1,errors)))
    finally:
        c.publish(BASE+'/availability','offline',qos=1,retain=True);c.disconnect();c.loop_stop()
if __name__=='__main__': main()
