import json, os, socket, struct, time, urllib.request
import paho.mqtt.client as mqtt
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
    ("voltage","Tension alimentation",4,52,"V",0.1,65535),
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
    ("bus_timeout","Délai bus brut",3,400,None,1,65535),
    ("preset_duty","Consigne préréglée brute",3,401,None,1,32767),
    ("preset_mode","Mode préréglé brut",3,402,None,1,255),
    ("preset_command","Commande préréglée brute",3,403,None,1,-1),
    ("preset_source","Source préréglée brute",3,404,None,1,255),
    ("setpoint_source","Source consigne brute",3,415,None,1,255),
    ("heartbeat","Compteur vie module",4,500,None,1,4294967295),
    ("vendor","Identifiant fabricant",4,702,None,1,-1)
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
def main():
    cfg=json.load(open('/data/options.json'))
    req=urllib.request.Request('http://supervisor/services/mqtt',headers={'Authorization':'Bearer '+os.environ['SUPERVISOR_TOKEN']})
    broker=json.load(urllib.request.urlopen(req,timeout=10))['data']
    c=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id='wilo_circuit_c')
    c.username_pw_set(broker['username'],broker['password']); c.will_set(BASE+'/availability','offline',qos=1,retain=True)
    def connected(client,userdata,flags,reason,properties):
        if reason.is_failure: return
        client.publish(BASE+'/availability','offline',qos=1,retain=True)
        for key,name,category in [('probe','Registre diagnostic 700','diagnostic'),('errors','Erreurs consécutives','diagnostic')]:
            payload={'name':name,'unique_id':'wilo_c_'+key,'state_topic':BASE+'/'+key,'entity_category':category,'device':{'identifiers':['wilo_circuit_c'],'name':'Wilo Circuit C','manufacturer':'Wilo'},'origin':{'name':'Wilo to MQTT','sw_version':'0.1.4'}}
            if key=='probe': payload.update(availability_topic=BASE+'/availability',expire_after=60)
            client.publish('homeassistant/sensor/wilo_c/'+key+'/config',json.dumps(payload),qos=1,retain=True)
        for key,name,fn,reg,unit,scale,invalid in DIAG:
            payload={'name':name,'unique_id':'wilo_c_'+key,'state_topic':BASE+'/'+key,'availability_topic':BASE+'/'+key+'/availability','expire_after':max(90,cfg['interval']*4) if key in FAST else 600,'device':{'identifiers':['wilo_circuit_c'],'name':'Wilo Circuit C','manufacturer':'Wilo'},'origin':{'name':'Wilo to MQTT','sw_version':'0.1.4'}}
            if unit: payload['unit_of_measurement']=unit
            client.publish('homeassistant/sensor/wilo_c/'+key+'/config',json.dumps(payload),qos=1,retain=True)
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
                        raw=read_register(cfg['host'],cfg['port'],cfg['unit'],reg+cfg['offset'],function=fn,count=2 if key in ('heartbeat','vendor') else 1)
                        if raw==invalid or (key=='flow' and raw==9999): raise ValueError('Invalid sentinel')
                        if key in ('setpoint','setpoint_bus') and raw>=32768: raw-=65536
                        value=round(raw*scale-273.15,2) if key=='water_temp' else round(raw*scale,3)
                        c.publish(BASE+'/'+key,str(value),qos=1)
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
