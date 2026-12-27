#!/usr/bin/env python3
"""Connections that close with requests in flight. A request belongs to the
client or peer connection it came on, which must free it, and then itself,
once the last response is in, or the error made in place of one: a request
freed by nobody leaks with its connection, and one freed twice is handed out
twice later. The node's datastore is stopped while the connections close, so
that their requests are in flight; it then goes on, or stays stopped past the
node's timeout. test/run_tests.sh runs it after the cluster runs."""
from contextlib import contextmanager
import os
import re
import signal
import socket
import struct
import sys
import time

import redis
import yaml
from plumbum import local

from dyno_cluster import DynoCluster
from dyno_node import DynoNode
from gossip_test import DMSG_REQ
from utils import generate_ips, setup_temp_dir, wait_for

TIMEOUT = 1000
CLIENTS = 20
CONN_LINE = re.compile(r"<(CONN_(?:|LOCAL_PEER_|REMOTE_PEER_)CLIENT) \S+ -1 from "
                       r"'([^']+)'>"
                       r"( (?:Waiting for|still has) \d+ outstanding)?")

def command(*args):
    return b'*%d\r\n' % len(args) + b''.join(
        b'$%d\r\n%s\r\n' % (len(a), a) for a in args)

SET = command(b'SET', b'key', b'value')
GET = command(b'GET', b'key')
QUORUM = command(b'DYNO_CONFIG:CONN_CONSISTENCY', b'DC_QUORUM')

class CloseNode(DynoNode):
    def alive(self):
        return self.proc_future.proc.poll() is None

    def in_use(self):
        """Messages neither free nor back on the free list. One freed twice
        counts twice as free."""
        info = self.info()
        return None if info is None else info['alloc_msgs'] - info['free_msgs']

    def connect(self, port=None):
        s = socket.create_connection((self.ip, port or self.port), timeout=5)
        return s

    @contextmanager
    def datastore_stopped(self):
        pid = self.get_storage_node_pid()
        os.kill(pid, signal.SIGSTOP)
        try:
            yield
        finally:
            os.kill(pid, signal.SIGCONT)

    def parked(self):
        """The closed connections last heard of waiting for responses."""
        waiting = {}
        with open(self.logfile, 'rb') as fh:
            for line in fh.read().decode('utf-8', 'replace').splitlines():
                m = CONN_LINE.search(line)
                if m:
                    waiting[m.group(1, 2)] = m.group(3) is not None
        return [conn for conn, waits in waiting.items() if waits]

    def check_settled(self, before, what):
        """Every message must be free again, once, and every closed
        connection released."""
        def settled():
            assert self.alive(), 'dynomite is gone after ' + what
            return self.in_use() == before and not self.parked()
        try:
            wait_for('it to settle', settled, 5)
        except AssertionError as e:
            raise AssertionError(
                '{}: {} messages in use, {} before; {} closed connections '
                'still wait'.format(what, self.in_use(), before,
                                    len(self.parked()))) from e
        print("\t-{}: all freed".format(what))

    def check_serves(self):
        """The node must take its messages from an intact free list."""
        conn = redis.Redis(self.ip, self.port, socket_timeout=2)
        for i in range(2 * CLIENTS):
            key = 'after_{}'.format(i)
            assert conn.set(key, key) is True
            assert conn.get(key) == key.encode()
        conn.close()
        assert self.alive(), 'dynomite is gone'

def reset(s):
    """Closes s with a reset."""
    s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
    s.close()

def settled_in_use(node):
    """in_use() of a node at rest: the stats lag behind by an interval."""
    time.sleep(0.5)
    return node.in_use()

def wait_ready(node):
    wait_for('the datastore of ' + node.ip, node.ping_ok, 15)

def check_aborts(node):
    print("Checking connections closed with requests in flight")
    peer_req = b''.join(b'$2014$ %d %d 0 1 1 *1 d *%d\r\n%s' %
                        (i + 1, DMSG_REQ, len(req), req)
                        for i, req in enumerate((SET, GET)))
    # what is sent, to which port, and whether the test closes, or the node
    # because of what was sent
    cases = [
        ('clients reset', b'', SET + GET, node.port, True),
        ('quorum clients reset', QUORUM, SET + GET, node.port, True),
        ('clients closed for a protocol error', b'', SET + GET + b'X\r\n',
         node.port, False),
        ('peers reset', b'', peer_req, node.dnode_port, True),
    ]
    for timed_out in (False, True):
        for what, setup, data, port, by_test in cases:
            before = settled_in_use(node)
            conns = []
            for _ in range(CLIENTS):
                s = node.connect(port)
                if setup:
                    s.sendall(setup)
                    assert s.recv(64) == b'+OK\r\n'
                conns.append(s)
            with node.datastore_stopped():
                for s in conns:
                    s.sendall(data)
                time.sleep(0.3)
                for s in conns:
                    if by_test:
                        reset(s)
                    else:
                        try:
                            assert s.recv(64) == b''
                        except ConnectionResetError:
                            pass
                        s.close()
                time.sleep(2 * TIMEOUT / 1000 if timed_out else 0.3)
            if timed_out:
                what += ', datastore timed out'
            wait_ready(node)
            node.check_settled(before, what)
            node.check_serves()

def check_failed_fragments(node):
    """An MSET that is split by node and fails, since only this node of the
    ring is up: its fragments must be freed. Under DC_QUORUM the failure is
    certain, and answered, while this node's datastore still owes its reply."""
    print("Checking MSETs that fail in part")
    mset = command(b'MSET', *(b'key%d' % (i // 2) for i in range(40)))
    for level, setup in (('DC_ONE', b''), ('DC_QUORUM', QUORUM)):
        before = settled_in_use(node)
        conns = []
        for _ in range(CLIENTS):
            s = node.connect()
            if setup:
                s.sendall(setup)
                assert s.recv(64) == b'+OK\r\n'
            conns.append(s)
        def answered():
            for s in conns:
                rsp = s.recv(256)
                assert rsp.startswith(b'-ERR'), rsp
        if level == 'DC_QUORUM':
            with node.datastore_stopped():
                for s in conns:
                    s.sendall(mset)
                answered()
        else:
            for s in conns:
                s.sendall(mset)
            answered()
        for s in conns:
            s.close()
        node.check_settled(before, level)

def make_specs(temp, ips, name, racks):
    request_file = str(temp / (name + '.yaml'))
    with open(request_file, 'w') as fh:
        yaml.dump(dict(cluster_desc=[dict(name='dc1', racks=racks)],
                       conf=dict(timeout=TIMEOUT)), fh)
    return DynoCluster(request_file, ips).specs

def main():
    temp = setup_temp_dir()
    ips = generate_ips()
    alone, = make_specs(temp, ips, 'alone', [['rack1', 1]])
    ring = make_specs(temp, ips, 'ring', [['rack1', 2], ['rack2', 2]])

    with local.cwd(temp):
        node = CloseNode(alone, [])
        with node:
            wait_ready(node)
            check_aborts(node)
        node = CloseNode(ring[0], [spec.seed_string for spec in ring])
        with node:
            wait_ready(node)
            check_failed_fragments(node)

    print("All connection close tests ran fine")
    return 0

if __name__ == '__main__':
    sys.exit(main())
