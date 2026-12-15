#!/usr/bin/env python3
"""The open file limit, on one node: dynomite raises its soft limit to the
hard one at startup, and when it runs out of descriptors anyway, it stops
accepting for a while instead of retrying at once, serves the connections
it has, and accepts again once some close, without a restart. Connections
are held open on the client, peer and stats ports, so every listener runs
out. test/run_tests.sh runs it after the cluster runs."""
from contextlib import ExitStack
import os
import resource
import socket
import subprocess
import sys
import time

import redis
import yaml
from plumbum import local

from dyno_cluster import DynoCluster
from dyno_node import DynoNode, dynomite_bin
from utils import generate_ips, setup_temp_dir, wait_for

REQUEST = dict(cluster_desc=[dict(name='dc1', racks=[['rack1', 1]])],
               conf=dict())
# far more than a node at FULL_LIMIT can hold
HELD = dict(client=100, peer=5, stats=3)
FULL_LIMIT = 64
# at most this much of a core while out of descriptors
MAX_CPU_SHARE = 0.2

class LimitedNode(DynoNode):
    """A DynoNode whose dynomite starts with the given open file limit."""
    def __init__(self, spec, soft, hard):
        super(LimitedNode, self).__init__(spec, [])
        self.limit = (soft, hard)
        self.proc = None

    def start_dynomite(self):
        def set_limit():
            resource.setrlimit(resource.RLIMIT_NOFILE, self.limit)
        self.proc = subprocess.Popen(
            [str(dynomite_bin.executable), '-o', self.logfile,
             '-c', self.conf_file, '-v6'],
            preexec_fn=set_limit, stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def stop_dynomite(self):
        self.proc.kill()
        self.proc.wait()

    def get_dyno_node_pid(self):
        return self.proc.pid

    def nofile(self):
        """dynomite's open file limit as (soft, hard), from /proc."""
        with open('/proc/{}/limits'.format(self.proc.pid)) as fh:
            for line in fh:
                if line.startswith('Max open files'):
                    soft, hard = line.split()[3:5]
                    return int(soft), int(hard)
        raise AssertionError('no open file limit in /proc')

    def cpu_seconds(self):
        """CPU time of all of dynomite's threads so far."""
        with open('/proc/{}/stat'.format(self.proc.pid)) as fh:
            # the fields after the command name, which is in parentheses
            fields = fh.read().rsplit(')', 1)[1].split()
        ticks = int(fields[11]) + int(fields[12])  # utime, stime
        return ticks / CLK_TCK

    def log_text(self):
        with open(self.logfile, 'rb') as fh:
            return fh.read().decode('utf-8', 'replace')

CLK_TCK = os.sysconf('SC_CLK_TCK')

def connect(ip, port):
    s = socket.create_connection((ip, port), timeout=2)
    s.settimeout(2)
    return s

def ping(s):
    """Whether a PING on the raw client connection s gets its PONG."""
    try:
        s.sendall(b'*1\r\n$4\r\nPING\r\n')
        return s.recv(64) == b'+PONG\r\n'
    except OSError:
        return False

def serves(node):
    """Whether a new client connection gets a SET and GET through."""
    try:
        conn = redis.Redis(node.ip, node.port, socket_timeout=1,
                           socket_connect_timeout=1)
        key = 'nofile_test_{}'.format(int(time.time() * 1000))
        conn.set(key, 'value')
        ok = conn.get(key) == b'value'
        conn.close()
        return ok
    except redis.exceptions.RedisError:
        return False

def check_raised(spec):
    print("Checking the soft limit is raised to the hard one at startup")
    node = LimitedNode(spec, 256, 4096)
    with node:
        wait_for('the datastore of ' + node.ip, node.ping_ok, 15)
        assert node.nofile() == (4096, 4096), node.nofile()
        assert 'open file limit raised from 256 to 4096' in node.log_text()
    print("\t-256 raised to 4096")

def check_exhausted(spec):
    print("Checking a node at its open file limit ({0}:{0})".format(
        FULL_LIMIT))
    node = LimitedNode(spec, FULL_LIMIT, FULL_LIMIT)
    with ExitStack() as stack:
        stack.enter_context(node)
        wait_for('the datastore of ' + node.ip, node.ping_ok, 15)
        assert node.nofile() == (FULL_LIMIT, FULL_LIMIT), node.nofile()
        assert serves(node)

        ports = dict(client=spec.client_port, peer=spec.dnode_port,
                     stats=spec.stats_port)
        held = []
        for kind, n in HELD.items():
            for _ in range(n):
                held.append(connect(node.ip, ports[kind]))
        for s in held:
            stack.callback(s.close)
        # the first client connections were accepted before the limit
        first = held[0]

        time.sleep(1)
        assert 'Too many open files' in node.log_text()
        start = node.cpu_seconds()
        time.sleep(2)
        share = (node.cpu_seconds() - start) / 2
        assert share < MAX_CPU_SHARE, \
            'used {:.0%} of a core while out of descriptors'.format(share)
        assert ping(first), 'an accepted client is not served'
        lines = node.log_text().count('Too many open files')
        assert lines <= 10, '{} log lines about it'.format(lines)
        print("\t-{:.0%} of a core, accepted clients served, {} log "
              "line(s)".format(share, lines))

        began = time.time()
        for s in held:
            s.close()
        wait_for('a new client served', lambda: serves(node), 10)
        wait_for('/ping', node.ping_ok, 10)
        print("\t-Serving new clients {:.1f} s after the connections "
              "closed".format(time.time() - began))

def main():
    _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if hard != resource.RLIM_INFINITY and hard < 4096:
        print("Open file limit tests skipped: the hard limit is {}".format(
            hard))
        return 0

    temp = setup_temp_dir()
    request_file = str(temp / 'nofile_request.yaml')
    with open(request_file, 'w') as fh:
        yaml.dump(REQUEST, fh)
    spec, = DynoCluster(request_file, generate_ips()).specs

    with local.cwd(temp):
        check_raised(spec)
        check_exhausted(spec)

    print("All open file limit tests ran fine")
    return 0

if __name__ == '__main__':
    sys.exit(main())
