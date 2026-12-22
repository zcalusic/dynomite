#!/usr/bin/env python3
"""Gossip on the peer port of one node, sent by hand: the node has gossip
enabled and one seed, which is this test listening on that seed's address,
so it sees what the node gossips. A node that is joining must announce
itself; well formed gossip must add its nodes to what the node gossips on;
gossip that isn't, a flood of it, datacenters, racks and nodes by the dozen,
and nodes whose names make the node's own gossip larger than one message can
be, must leave it running and gossiping.
Most of what this guards against is memory corruption that a plain build
can survive: the sanitizer build of CI's "Sanitizers" jobs is what catches
it. test/run_tests.sh runs it after the cluster runs."""
import re
import selectors
import socket
import sys
import threading
import time

import requests
import yaml
from plumbum import local

from dyno_cluster import DynoCluster
from dyno_node import DynoNode
from utils import generate_ips, setup_temp_dir, wait_for

GOSSIP_INTERVAL = 0.1
REQUEST = dict(cluster_desc=[dict(name='dc1', racks=[['rack1', 1]])],
               conf=dict(enable_gossip=True,
                         gos_interval=int(GOSSIP_INTERVAL * 1000)))
SEED_RACK = 'rack2'
SEED_TOKEN = 2147483648
DMSG_REQ = 3
DMSG_RES = 5
GOSSIP_SYN = 7
NORMAL = 4
# the header of a message between nodes: id, type, flags, version, same DC,
# a data field no longer used, and the length of the payload that follows
HEADER = re.compile(rb'\$2014\$ (\d+) (\d+) \d+ \d+ \d+ \*\d+ \S+ \*(\d+)\r\n')
# the default mbuf_size, less the room for the mbuf's own header: a node
# takes a gossip message, its header included, from one mbuf
MBUF_DATA_SIZE = 16384 - 56

def record(dc, rack, token, address, ts=None, state=NORMAL):
    """A node as gossip has it."""
    if ts is None:
        ts = int(time.time())
    return '{}${}${},{},{},{}'.format(dc, rack, token, ts, state, address)

def parse(payload):
    """The nodes of a gossip payload as {(dc, rack, token): address}; fails
    if it isn't whole nodes with every field."""
    nodes = {}
    for rec in payload.decode('latin-1').split('|'):
        assert rec.count(',') >= 3 and rec.count('$') >= 2, payload[:200]
        host_id, ts, state, address = rec.rsplit(',', 3)
        dc, rack, token = host_id.rsplit('$', 2)
        assert dc and rack and address, rec
        assert int(ts) >= 0 and 0 <= int(state) <= 12, rec
        nodes[(dc, rack, int(token))] = address
    return nodes

class FakePeer(object):
    """Listens where the node's peers are said to be, its seed and the
    nodes gossiped to it, and keeps the gossip the node sends there: a node
    gossips to one peer per round, any of them. A request the node sends
    there is answered with what on_request(id) returns, if that is set."""
    def __init__(self, port):
        self.port = port
        self.on_request = None
        self.selector = selectors.DefaultSelector()
        self.lock = threading.Lock()
        self.payloads = []
        self.closed = False
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def listen(self, ip):
        sock = socket.create_server((ip, self.port), backlog=16)
        sock.setblocking(False)
        with self.lock:
            self.selector.register(sock, selectors.EVENT_READ, None)

    def close(self):
        self.closed = True
        self.thread.join()
        for key in list(self.selector.get_map().values()):
            key.fileobj.close()
        self.selector.close()

    def _run(self):
        while not self.closed:
            with self.lock:
                events = self.selector.select(timeout=0)
            if not events:
                time.sleep(0.01)
            for key, _ in events:
                if key.data is None:
                    conn, _ = key.fileobj.accept()
                    conn.setblocking(False)
                    with self.lock:
                        self.selector.register(conn, selectors.EVENT_READ,
                                               bytearray())
                    continue
                try:
                    data = key.fileobj.recv(65536)
                except OSError:
                    data = b''
                if not data:
                    with self.lock:
                        self.selector.unregister(key.fileobj)
                    key.fileobj.close()
                    continue
                key.data.extend(data)
                self._take(key.fileobj, key.data)

    def _take(self, conn, buf):
        """Takes the whole messages that came on conn off buf."""
        while True:
            m = HEADER.search(buf)
            if m is None:
                return
            end = m.end() + int(m.group(3))
            if len(buf) < end:
                del buf[:m.start()]
                return
            if int(m.group(2)) == GOSSIP_SYN:
                with self.lock:
                    self.payloads.append(bytes(buf[m.end():end]))
            elif int(m.group(2)) == DMSG_REQ and self.on_request is not None:
                # the request itself follows, and is searched over
                conn.sendall(self.on_request(int(m.group(1))))
            del buf[:end]

    def count(self):
        with self.lock:
            return len(self.payloads)

    def since(self, n):
        """The gossip payloads received after the first n."""
        with self.lock:
            return self.payloads[n:]

class GossipNode(DynoNode):
    """A DynoNode with gossip enabled, whose one seed is a FakePeer."""
    def __init__(self, spec, peer_ip):
        seed = '{}:{}:{}:{}:{}'.format(peer_ip, spec.dnode_port, SEED_RACK,
                                       spec.dc, SEED_TOKEN)
        super(GossipNode, self).__init__(spec, [seed])
        self.peer = None
        self.peer_ip = peer_ip

    def launch(self):
        self.peer = FakePeer(self.spec.dnode_port)
        self.peer.listen(self.peer_ip)
        super(GossipNode, self).launch()
        try:
            wait_for('the datastore of ' + self.ip, self.ping_ok, 15)
            # until then it announces itself to its seeds, again and again
            for _ in range(3):
                nodes = self.gossiped(lambda nodes: True, 'that it is joining')
                assert set(nodes) == {self.me()}, set(nodes)
            # a node with gossip enabled waits to be told the ring's state
            r = requests.get('http://{}:{}/state/normal'.format(
                self.ip, self.spec.stats_port), timeout=2)
            assert r.status_code == 200, r.status_code
            self.gossiped(
                lambda nodes: self.me() in nodes and self.seed() in nodes,
                'its own gossip')
        except BaseException:
            self.teardown()
            raise

    def teardown(self):
        super(GossipNode, self).teardown()
        self.peer.close()

    def me(self):
        return (self.spec.dc, self.spec.rack, self.spec.token)

    def seed(self):
        return (self.spec.dc, SEED_RACK, SEED_TOKEN)

    def alive(self):
        return self.proc_future.proc.poll() is None

    def log_text(self):
        with open(self.logfile, 'rb') as fh:
            return fh.read().decode('utf-8', 'replace')

    def send(self, payloads):
        """Sends gossip messages to the node's peer port, in one write."""
        data = b''.join(b'$2014$ %d %d 0 1 1 *1 d *%d\r\n%s' %
                        (i + 1, GOSSIP_SYN, len(p), p)
                        for i, p in enumerate(payloads))
        with socket.create_connection((self.ip, self.spec.dnode_port),
                                      timeout=5) as s:
            s.sendall(data)
            # the node reads it all before the connection goes
            time.sleep(0.2)

    def gossiped(self, cond, what, timeout=30):
        """Waits for gossip from the node, sent from now on, whose nodes
        satisfy cond, and returns them. Every message in between must be
        well formed and fit in one mbuf of the peer that takes it."""
        start = self.peer.count()
        found = []
        def check():
            assert self.alive(), 'dynomite is gone (exit status {}), ' \
                'waiting for {}'.format(self.proc_future.proc.poll(), what)
            for payload in self.peer.since(start):
                # room for the longest header a node writes
                assert len(payload) <= MBUF_DATA_SIZE - 64, len(payload)
                nodes = parse(payload)
                if cond(nodes):
                    found.append(nodes)
                    return True
            return False
        wait_for('the node to gossip ' + what, check, timeout)
        return found[0]

    def still_gossips(self, known):
        """Waits out two rounds of gossip, then for one more, which must
        have exactly the nodes in known."""
        time.sleep(2 * GOSSIP_INTERVAL)
        nodes = self.gossiped(lambda nodes: True, 'again')
        assert set(nodes) == known, set(nodes) ^ known

def check_gossip(spec, peer_ip):
    print("Checking gossip sent to a node")
    node = GossipNode(spec, peer_ip)
    with node:
        known = {node.me(), node.seed()}
        added = ('dc1', SEED_RACK, 12345)
        node.peer.listen('127.0.3.1')
        node.send([record(*added, '127.0.3.1').encode()])
        nodes = node.gossiped(lambda nodes: added in nodes, 'the node added')
        assert nodes[added] == '127.0.3.1', nodes[added]
        known.add(added)
        assert set(nodes) == known, set(nodes) ^ known
        print("\t-A gossiped node is gossiped on")

        good = record('dc1', SEED_RACK, 777, '127.0.3.2')
        bad = ['', 'AAAA', 'hello', ',,,', 'dc1$rack2$1,2,3',
               'dc1$rack2$x,2,4,127.0.3.3', 'dc1$rack2$778,2,13,127.0.3.3',
               'dc1$rack2$778,2,4,', good + '|', good + '|AAAA']
        for payload in bad:
            node.send([payload.encode()])
        node.still_gossips(known)
        dropped = node.log_text().count("sent gossip that can't be parsed")
        assert dropped >= 1, 'no log line about it'
        print("\t-{} payloads that aren't well formed dropped".format(
            len(bad)))

        # far more than the gossip thread's queue holds, within one round
        again = record(*added, '127.0.3.1').encode()
        for _ in range(3):
            node.send([again] * 400)
        node.still_gossips(known)
        print("\t-3 floods of 400 messages survived")

def check_long_names(spec, peer_ip):
    print("Checking gossip of nodes with long names")
    node = GossipNode(spec, peer_ip)
    with node:
        long_one = ('dc1', SEED_RACK, 999)
        node.send([record(*long_one, 'A' * 2000).encode()])
        nodes = node.gossiped(lambda nodes: long_one in nodes,
                              'a node with an address of 2000 bytes')
        assert nodes[long_one] == 'A' * 2000
        print("\t-A node with an address of 2000 bytes is gossiped on")

        # more than one message can take: 30 nodes of 1000 bytes each
        total = 30
        for first in range(0, total, 10):
            node.send(['|'.join(
                record('dc1', SEED_RACK, 5000 + i, chr(ord('a') + i % 26) * 1000)
                for i in range(first, first + 10)).encode()])
        time.sleep(2 * GOSSIP_INTERVAL)
        nodes = node.gossiped(
            lambda nodes: node.me() in nodes and len(nodes) >= 10,
            'what fits of 33 nodes')
        left_out = total + 3 - len(nodes)
        assert left_out > 0, 'every node fit'
        wait_for("the node's log line about it",
                 lambda: "nodes don't fit in a message" in node.log_text(), 5)
        print("\t-{} of 33 nodes gossiped in one message, {} left out".format(
            len(nodes), left_out))

def check_ring_growth(spec, peer_ip):
    print("Checking gossip that makes the ring grow")
    node = GossipNode(spec, peer_ip)
    with node:
        # more datacenters, racks in a datacenter and nodes in a rack than
        # the node has room for to start with
        new = {}
        for i in range(8):
            new[('dc{}'.format(i + 2), 'rack1', 100 + i)] = \
                '127.0.4.{}'.format(i + 1)
        for i in range(60):
            new[('dc1', 'r{}'.format(i), 200 + i)] = '127.0.5.{}'.format(i + 1)
        for i in range(210):
            new[('dc1', 'big', 1000 + i)] = '127.0.6.{}'.format(i + 1)
        for address in new.values():
            node.peer.listen(address)
        records = [record(*key, address) for key, address in new.items()]
        for first in range(0, len(records), 50):
            node.send(['|'.join(records[first:first + 50]).encode()])
        nodes = node.gossiped(lambda nodes: all(key in nodes for key in new),
                              'the {} nodes added'.format(len(new)))
        expected = dict(new)
        expected[node.me()] = nodes[node.me()]
        expected[node.seed()] = nodes[node.seed()]
        assert nodes == expected, set(nodes.items()) ^ set(expected.items())

        # the stats port reads the same ring
        r = requests.get('http://{}:{}/cluster_describe'.format(
            node.ip, node.spec.stats_port), timeout=5)
        racks = dict((dc['name'], dict((rack['name'], len(rack['servers']))
                                       for rack in dc['racks']))
                     for dc in r.json()['dcs'])
        assert len(racks) == 9, sorted(racks)
        assert len(racks['dc1']) == 63, sorted(racks['dc1'])
        assert racks['dc1']['big'] == 210, racks['dc1']['big']
        assert node.alive()
        print("\t-{} nodes in 9 datacenters and 63 racks of one gossiped "
              "on".format(len(nodes)))

def main():
    temp = setup_temp_dir()
    request_file = str(temp / 'gossip_request.yaml')
    with open(request_file, 'w') as fh:
        yaml.dump(REQUEST, fh)
    ips = generate_ips()
    spec, = DynoCluster(request_file, ips).specs
    peer_ip = next(ips)

    with local.cwd(temp):
        check_gossip(spec, peer_ip)
        check_ring_growth(spec, peer_ip)
        check_long_names(spec, peer_ip)

    print("All gossip tests ran fine")
    return 0

if __name__ == '__main__':
    sys.exit(main())
