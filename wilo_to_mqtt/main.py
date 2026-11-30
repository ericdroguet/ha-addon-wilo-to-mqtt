import json, os, socket, struct, time, urllib.request
import paho.mqtt.client as mqtt
BASE='wilo/circuit_c'
def read_register(host,port,unit,address,timeout=3):
    # Only FC04 is implemented: no write path.
    request=struct.pack('>HHHBBHH',1,0,6,unit,4,address,1)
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
        if pdu[0]==132: raise ValueError(f'Modbus exception {pdu[1]}')
        if len(pdu)!=4 or pdu[:2]!=b'\x04\x02': raise ValueError('Invalid response')
        return struct.unpack('>H',pdu[2:])[0]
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
            payload={'name':name,'unique_id':'wilo_c_'+key,'state_topic':BASE+'/'+key,'entity_category':category,'device':{'identifiers':['wilo_circuit_c'],'name':'Wilo Circuit C','manufacturer':'Wilo'},'origin':{'name':'Wilo to MQTT','sw_version':'0.1.0'}}
            if key=='probe': payload.update(availability_topic=BASE+'/availability',expire_after=60)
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
            c.publish(BASE+'/errors',str(errors),qos=1);time.sleep(min(300,cfg['interval']*max(1,errors)))
    finally:
        c.publish(BASE+'/availability','offline',qos=1,retain=True);c.disconnect();c.loop_stop()
if __name__=='__main__': main()
