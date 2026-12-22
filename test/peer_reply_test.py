#!/usr/bin/env python3
"""Replies from a peer, sent by hand: one node whose only peer, the other
rack of its datacenter, is this test listening on that peer's address, so
every write through the node is replicated to it, and it answers as it
likes. A node matches a peer's replies to its requests by their ids, in
order; a reply whose id is past every request that waits for one must not
take the node down. test/run_tests.sh runs it after the cluster runs."""
import sys

import redis
import yaml
from plumbum import local

from dyno_cluster import DynoCluster
from dyno_node import DynoNode
from gossip_test import DMSG_RES, FakePeer, SEED_RACK, SEED_TOKEN
from utils import generate_ips, setup_temp_dir, wait_for

REQUEST = dict(cluster_desc=[dict(name='dc1', racks=[['rack1', 1]])],
               conf=dict())

def reply(msg_id, payload=b'+OK\r\n'):
    """A peer's response to the request with that id."""
    return b'$2014$ %d %d 0 1 1 *1 d *%d\r\n%s' % (msg_id, DMSG_RES,
                                                 len(payload), payload)

def log_text(node):
    with open(node.logfile, 'rb') as fh:
        return fh.read().decode('utf-8', 'replace')

def check_reply_ids(spec, peer_ip):
    print("Checking replies from a peer with ids of its own")
    peer = FakePeer(spec.dnode_port)
    peer.listen(peer_ip)
    seed = '{}:{}:{}:{}:{}'.format(peer_ip, spec.dnode_port, SEED_RACK,
                                   spec.dc, SEED_TOKEN)
    node = DynoNode(spec, [seed])
    answered = []
    def answer(shift):
        def on_request(msg_id):
            answered.append(msg_id)
            return reply(msg_id + shift)
        return on_request

    with node:
        try:
            wait_for('the datastore of ' + node.ip, node.ping_ok, 15)
            conn = redis.Redis(node.ip, node.port, socket_timeout=2)

            def write(i):
                """A write through the node, which must reach the peer."""
                seen = len(answered)
                assert conn.set('peer_reply_test_{}'.format(i), 'v') is True
                wait_for('the write to be replicated',
                         lambda: len(answered) > seen, 5)

            peer.on_request = answer(0)
            for i in range(5):
                write(i)
            assert 'MISMATCH' not in log_text(node)
            print("\t-5 writes replicated to the peer and answered")

            # ids past every request the node has sent, and far past
            for shift in (1, 1000, 2**64 - 1 - 10**6):
                peer.on_request = answer(shift)
                for i in range(5):
                    write('{}_{}'.format(shift, i))
                    assert node.proc_future.proc.poll() is None, \
                        'dynomite is gone after a reply {} ahead'.format(shift)
            wait_for("the node's log line about it",
                     lambda: 'past every request that waited for one'
                     in log_text(node), 5)
            print("\t-15 replies with ids ahead of their requests dropped")

            peer.on_request = answer(0)
            for i in range(5, 10):
                write(i)
            assert node.proc_future.proc.poll() is None
            print("\t-5 more writes replicated and answered")
        finally:
            peer.close()

def main():
    temp = setup_temp_dir()
    request_file = str(temp / 'peer_reply_request.yaml')
    with open(request_file, 'w') as fh:
        yaml.dump(REQUEST, fh)
    ips = generate_ips()
    spec, = DynoCluster(request_file, ips).specs
    peer_ip = next(ips)

    with local.cwd(temp):
        check_reply_ids(spec, peer_ip)

    print("All peer reply tests ran fine")
    return 0

if __name__ == '__main__':
    sys.exit(main())
