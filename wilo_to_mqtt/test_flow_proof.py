import io
import json
import socket
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import main


PROOF = main.BASE + '/flow_proof'
CONFIG = 'homeassistant/sensor/wilo_c/flow_proof/config'
START = datetime(2026, 12, 7, 10, tzinfo=timezone.utc)


class EndSimulation(Exception):
    pass


class FakeBroker:
    def __init__(self):
        self.published = []
        self.delivered = []

    @property
    def payloads(self):
        return [payload for topic, payload, _, _ in self.published if topic == PROOF]

    def publish(self, topic, payload, qos, retain=False):
        self.published.append((topic, payload, qos, retain))
        if topic == PROOF:
            self.delivered.append(payload)

    def connect(self, host, port):
        self.on_connect(self, None, {}, SimpleNamespace(is_failure=False), None)

    def reconnect_with_unacked_proof(self):
        unacked = self.delivered[-1]
        self.connect('fake', 1883)
        # QoS 1 allows the broker to deliver the original PUBLISH again.
        self.delivered.append(unacked)

    def username_pw_set(self, *args):
        pass

    def will_set(self, *args, **kwargs):
        pass

    def loop_start(self):
        pass

    def disconnect(self):
        pass

    def loop_stop(self):
        pass


def simulate(flow_reads, *, reconnect=False, probe_failures=()):
    """Run the real polling loop with one fixture per poll and a local fake broker."""
    cfg = {'host': 'fake', 'port': 502, 'unit': 1, 'offset': 0, 'interval': 10}
    credentials = {'data': {'host': 'fake', 'port': 1883, 'username': 'test', 'password': 'test'}}
    broker = FakeBroker()
    broker.reads = []
    poll = 0
    now = START

    def read(host, port, unit, address, *, function=4, count=1):
        nonlocal now
        broker.reads.append((poll, function, address, count))
        if address == 700 and poll in probe_failures:
            raise OSError('synthetic unavailable probe')
        if (function, address) == (4, 2):
            now = START + timedelta(seconds=10*poll)
            value = flow_reads[poll]
            if isinstance(value, Exception):
                raise value
            return value
        return 12

    publish = broker.publish

    def publish_with_latency(topic, payload, qos, retain=False):
        nonlocal now
        if topic == main.BASE+'/flow':
            now += timedelta(seconds=1)
        publish(topic, payload, qos, retain)

    broker.publish = publish_with_latency

    def sleep(_):
        nonlocal poll
        if reconnect and poll == 0:
            broker.reconnect_with_unacked_proof()
        poll += 1
        if poll == len(flow_reads):
            raise EndSimulation

    with (patch('builtins.open', return_value=io.StringIO(json.dumps(cfg))),
          patch.object(main.os, 'environ', {'SUPERVISOR_TOKEN': 'test'}),
          patch.object(main.urllib.request, 'urlopen', return_value=io.StringIO(json.dumps(credentials))),
          patch.object(main.mqtt, 'Client', return_value=broker),
          patch.object(main, 'read_register', side_effect=read),
          patch.object(main, 'datetime') as clock,
          patch.object(main.time, 'sleep', side_effect=sleep)):
        clock.now.side_effect = lambda tz: now.astimezone(tz)
        try:
            main.main()
        except EndSimulation:
            pass
    return broker


class FlowProofTest(unittest.TestCase):
    def test_equal_reads_duplicate_delivery_reconnect_and_new_process(self):
        broker = simulate([24, 24], reconnect=True)
        self.assertEqual(len(broker.payloads), 2)
        first, second = map(json.loads, broker.payloads)
        self.assertEqual(set(first), {'acquired_at', 'value', 'session', 'sequence'})
        self.assertRegex(first['session'], r'^[0-9a-f]{32}$')
        self.assertEqual(second['session'], first['session'])
        self.assertEqual((first['sequence'], second['sequence']), (1, 2))
        self.assertEqual([first['acquired_at'], second['acquired_at']],
                         ['2026-12-07T10:00:00.000000Z', '2026-12-07T10:00:10.000000Z'])
        self.assertEqual([first['value'], second['value']], [2.4, 2.4])
        self.assertEqual(broker.delivered, [broker.payloads[0], broker.payloads[0], broker.payloads[1]])
        for topic, payload, qos, retain in broker.published:
            if topic == PROOF:
                self.assertEqual((qos, retain), (1, False))
                self.assertLess(len(payload), 255)
        self.assertEqual([(i, count) for i, fn, reg, count in broker.reads if (fn, reg) == (4, 2)],
                         [(0, 1), (1, 1)])
        next_process = json.loads(simulate([24]).payloads[0])
        self.assertNotEqual(next_process['session'], first['session'])
        self.assertEqual(next_process['sequence'], 1)

    def test_paho_retransmits_unacknowledged_flow_proof_on_clean_reconnect(self):
        publication, = [message for message in simulate([24]).published if message[0] == PROOF]
        topic, payload, qos, retain = publication
        client = main.mqtt.Client(main.mqtt.CallbackAPIVersion.VERSION2, client_id='test_flow',
                                  clean_session=True, protocol=main.mqtt.MQTTv311)

        def read_packet(stream):
            header = stream.read(1)
            self.assertEqual(len(header), 1)
            remaining = 0
            for shift in range(0, 28, 7):
                length = stream.read(1)
                self.assertEqual(len(length), 1)
                remaining += (length[0] & 127) << shift
                if length[0] < 128:
                    break
            else:
                self.fail('Invalid MQTT remaining length')
            body = stream.read(remaining)
            self.assertEqual(len(body), remaining)
            return header[0], body

        def accept_connect(peer, stream):
            header, body = read_packet(stream)
            self.assertEqual(header, 0x10)  # CONNECT, MQTT 3.1.1, clean session
            self.assertTrue(body.startswith(bytes.fromhex('0004 4d515454 04 02')))
            peer.sendall(bytes.fromhex('20 02 00 00'))  # CONNACK, no stored session
            self.assertEqual(client.loop_read(), main.mqtt.MQTT_ERR_SUCCESS)

        first, peer = socket.socketpair()
        second, new_peer = socket.socketpair()
        with (first, peer, second, new_peer,
              patch.object(client, '_create_socket', side_effect=[first, second])):
            peer.settimeout(1)
            new_peer.settimeout(1)
            with peer.makefile('rb') as stream, new_peer.makefile('rb') as new_stream:
                self.assertEqual(client.connect('unused.invalid'), main.mqtt.MQTT_ERR_SUCCESS)
                accept_connect(peer, stream)
                receipt = client.publish(topic, payload, qos=qos, retain=retain)
                self.assertEqual(receipt.rc, main.mqtt.MQTT_ERR_SUCCESS)
                packet_id = receipt.mid.to_bytes(2, 'big')
                encoded_topic = topic.encode()
                expected_body = (len(encoded_topic).to_bytes(2, 'big') + encoded_topic
                                 + packet_id + payload.encode())
                self.assertEqual(read_packet(stream), (0x32, expected_body))  # QoS 1, no RETAIN/DUP
                self.assertFalse(receipt.is_published())
                peer.shutdown(socket.SHUT_RDWR)  # Drop the transport before PUBACK.
                self.assertEqual(client.loop_read(), main.mqtt.MQTT_ERR_CONN_LOST)

                self.assertEqual(client.reconnect(), main.mqtt.MQTT_ERR_SUCCESS)
                accept_connect(new_peer, new_stream)
                self.assertEqual(read_packet(new_stream), (0x3a, expected_body))  # Only DUP changed.
                new_peer.sendall(bytes.fromhex('40 02') + packet_id)
                self.assertEqual(client.loop_read(), main.mqtt.MQTT_ERR_SUCCESS)
                self.assertTrue(receipt.is_published())
                client.disconnect()

    def test_discovery_and_existing_scalar(self):
        broker = simulate([0])
        discovery = {topic: json.loads(payload) for topic, payload, _, _ in broker.published
                     if topic.endswith('/config')}
        manifest = Path(__file__).with_name('config.yaml').read_text(encoding='utf-8')
        version_line, = (line for line in manifest.splitlines() if line.startswith('version:'))
        version = version_line.split(':', 1)[1].strip().strip("'\"")
        self.assertEqual({sensor['origin']['sw_version'] for sensor in discovery.values()}, {version})
        cfg = discovery[CONFIG]
        flow = discovery['homeassistant/sensor/wilo_c/flow/config']
        self.assertEqual(cfg['availability_topic'], main.BASE+'/flow/availability')
        self.assertEqual(cfg['expire_after'], flow['expire_after'])
        self.assertEqual(cfg['default_entity_id'], 'sensor.wilo_circuit_c_preuve_debit')
        self.assertEqual(cfg['entity_category'], 'diagnostic')
        self.assertEqual((cfg['state_topic'], cfg['qos']), (PROOF, 1))
        self.assertNotIn('value_template', cfg)
        self.assertNotIn('unit_of_measurement', cfg)
        self.assertIn((main.BASE+'/flow', '0.0', 1, False), broker.published)
        self.assertEqual(json.loads(broker.payloads[0])['value'], 0.0)

    def test_failed_or_invalid_read_produces_no_proof(self):
        broker = simulate([20, 9999, 65535, OSError('synthetic lost read'), 10, 25], probe_failures={4})
        values = [json.loads(payload) for payload in broker.payloads]
        self.assertEqual([(p['sequence'], p['value']) for p in values], [(1, 2.0), (2, 2.5)])
        availability = [v for topic, v, _, _ in broker.published if topic == main.BASE+'/flow/availability']
        self.assertEqual(availability, ['online', 'offline', 'offline', 'offline', 'offline', 'online'])
        self.assertEqual(sum((fn, reg) == (4, 2) for _, fn, reg, _ in broker.reads), 5)


if __name__ == '__main__':
    unittest.main()
