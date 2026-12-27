#!/usr/bin/env python3
"""Read repairs, on a datacenter of three racks: what Dynomite sends to the
datastores on its own, to clear the metadata of deleted keys and to repair
stale replicas, must not get in the way of what the clients send. func_test.py
checks the repairs themselves. test/run_tests.sh runs it after the cluster
runs."""
import socket
import sys
import threading
import time

import yaml
from plumbum import local

from client_close_test import command
from dyno_cluster import DynoCluster
from utils import generate_ips, setup_temp_dir, wait_for

ADD_SET = '._add-set'
REQUEST = dict(
    cluster_desc=[dict(name='dc1', racks=[['rack1', 2], ['rack2', 2],
                                          ['rack3', 2]])],
    conf=dict(read_consistency='DC_QUORUM', write_consistency='DC_QUORUM',
              read_repairs_enabled=True))

class Client(object):
    """A raw connection to a node: sends commands and reads replies."""
    def __init__(self, node):
        self.sock = socket.create_connection((node.ip, node.port), timeout=5)
        self.file = self.sock.makefile('rb')

    def close(self):
        self.file.close()
        self.sock.close()

    def reply(self):
        """The next reply: a bulk string's value, None for a missing one, or
        the line of any other."""
        line = self.file.readline()
        assert line.endswith(b'\r\n'), 'connection closed'
        if not line.startswith(b'$'):
            return line[:-2]
        size = int(line[1:])
        return None if size < 0 else self.file.read(size + 2)[:-2]

    def pipeline(self, *commands):
        """Sends the commands in one write and returns their replies."""
        self.sock.sendall(b''.join(command(*(
            a if isinstance(a, bytes) else str(a).encode() for a in words))
            for words in commands))
        return [self.reply() for _ in commands]

def in_use(cluster):
    """Messages in use by each node, neither free nor on its free list."""
    infos = [node.info() for node in cluster.nodes]
    return [info and info['alloc_msgs'] - info['free_msgs'] for info in infos]

def in_use_at_rest(cluster):
    """in_use() once the last replicas have answered: the stats lag behind."""
    time.sleep(1)
    return in_use(cluster)

def check_all_freed(cluster, before):
    try:
        wait_for('it', lambda: in_use(cluster) == before, 5)
    except AssertionError as e:
        raise AssertionError('messages in use: {}, before: {}'.format(
            in_use(cluster), before)) from e

def check_cleanups(cluster):
    """Once every replica has deleted a key, its metadata is cleared, by a
    script Redis answers: that answer must not reach the next request."""
    print("Checking replies next to the clearing of deleted keys' metadata")
    client = Client(cluster.nodes[0])
    before = in_use_at_rest(cluster)
    done = threading.Event()
    def delete_keys():
        deleter = Client(cluster.nodes[0])
        try:
            for i in range(300):
                key = 'del_{}'.format(i)
                deleter.pipeline(('SET', key, 'v'), ('DEL', key))
        finally:
            done.set()
            deleter.close()
    thread = threading.Thread(target=delete_keys)
    thread.start()
    wrong = total = 0
    while not done.is_set():
        # ECHO goes to the node's own datastore, on the connection the
        # scripts go to
        texts = ['echo_{}'.format(total + i) for i in range(50)]
        total += len(texts)
        replies = client.pipeline(*(('ECHO', text) for text in texts))
        wrong += sum(got != text.encode()
                     for got, text in zip(replies, texts))
    thread.join()
    assert wrong == 0, '{} of {} replies were for another request'.format(
        wrong, total)
    client.close()
    check_all_freed(cluster, before)
    for n in cluster.nodes:
        with open(n.logfile, 'rb') as fh:
            assert b'MISMATCH' not in fh.read(), n.logfile
    print("\t-{} replies all to their own requests, all freed".format(total))

def check_pipelined_writes(cluster):
    """Every write is stamped with the time, also when several come at once: a
    write without it looks older than what is there, and is refused."""
    print("Checking pipelined writes")
    client = Client(cluster.nodes[0])
    keys = ['pipelined_{}'.format(i) for i in range(20)]
    for key in keys:
        assert client.pipeline(('SET', key, 'one')) == [b'+OK']
    for value in (b'two', b'three'):
        replies = client.pipeline(*(('SET', key, value) for key in keys))
        assert replies == [b'+OK'] * len(keys), replies
        got = client.pipeline(*(('GET', key) for key in keys))
        assert got == [value] * len(keys), got
    for key in keys:
        def written():
            conns = replicas(cluster, key)
            return len(conns) == 3 and all(
                (conn.zscore(ADD_SET, key) or 0) > 0 for conn in conns)
        wait_for('the timestamps of ' + key, written, 5)
    replies = client.pipeline(*(('DEL', key) for key in keys))
    assert replies == [b':1'] * len(keys), replies
    got = client.pipeline(*(('GET', key) for key in keys))
    assert got == [None] * len(keys), got
    client.close()
    print("\t-{} keys written 3 times and deleted".format(len(keys)))

def check_multikey(cluster):
    """Commands with several keys are split, DEL into one script per key."""
    print("Checking commands with several keys")
    client = Client(cluster.nodes[0])
    before = in_use_at_rest(cluster)
    keys = ['multi_{}'.format(i) for i in range(20)]
    for n in (2, len(keys)):
        for key in keys[:n]:
            assert client.pipeline(('SET', key, 'v')) == [b'+OK']
        for key in keys[:n]:
            wait_for('all replicas of ' + key,
                     lambda: len(replicas(cluster, key)) == 3, 5)
        exists, deleted, again, gone = client.pipeline(
            ('EXISTS', *keys[:n]), ('DEL', *keys[:n], 'multi_missing'),
            ('DEL', *keys[:n]), ('EXISTS', *keys[:n]))
        assert exists == deleted == b':%d' % n, (exists, deleted)
        assert again == gone == b':0', (again, gone)
        for key in keys[:n]:
            wait_for('{} deleted everywhere'.format(key),
                     lambda: not replicas(cluster, key), 5)
            assert client.pipeline(('GET', key)) == [None]
            # the script took the key out of the keys that exist
            for node in cluster.nodes:
                conn = node.get_data_store_connection()
                assert conn.zscore(ADD_SET, key) is None, (node.ip, key)
                # and of the metadata, not one key into another
                assert conn.type(key) == b'none', (node.ip, key)
    client.close()
    check_all_freed(cluster, before)
    print("\t-EXISTS and DEL of up to {} keys".format(len(keys)))

def replicas(cluster, key):
    """The datastore connections of the nodes that have key."""
    conns = [node.get_data_store_connection() for node in cluster.nodes]
    return [conn for conn in conns if conn.exists(key)]

def check_repairs_freed(cluster):
    print("Checking the messages of repairs are freed")
    client = Client(cluster.nodes[0])
    before = in_use_at_rest(cluster)
    nkeys = 40
    for i in range(nkeys):
        key = 'repair_{}'.format(i)
        assert client.pipeline(('SET', key, 'old')) == [b'+OK']
        wait_for('all replicas of ' + key,
                 lambda: len(replicas(cluster, key)) == 3, 5)
        # one replica gets a newer value: a read that compares it with a
        # stale one repairs that
        newer = replicas(cluster, key)[i % 3]
        ts = newer.zscore(ADD_SET, key) + 1
        newer.set(key, 'new')
        newer.zadd(ADD_SET, {key: ts})
        def repaired():
            client.pipeline(('GET', key))
            return [conn.get(key) for conn in replicas(cluster, key)] == \
                [b'new'] * 3
        # stale replicas can agree before the newer one answers: hold back
        # one of them, so that the other two are compared
        stale = [c for c in replicas(cluster, key) if c.get(key) == b'old']
        stale[0].client_pause(100)
        client.pipeline(('GET', key))
        stale[1].client_pause(100)
        wait_for('the repair of ' + key, repaired, 5)
    client.close()
    check_all_freed(cluster, before)
    print("\t-{} keys repaired, all freed".format(nkeys))

def main():
    temp = setup_temp_dir()
    request_file = str(temp / 'read_repair_request.yaml')
    with open(request_file, 'w') as fh:
        yaml.dump(REQUEST, fh)
    cluster = DynoCluster(request_file, generate_ips())

    with local.cwd(temp):
        with cluster:
            cluster.wait_until_ready()
            time.sleep(0.5)
            check_cleanups(cluster)
            check_repairs_freed(cluster)
            check_pipelined_writes(cluster)
            check_multikey(cluster)

    print("All read repair tests ran fine")
    return 0

if __name__ == '__main__':
    sys.exit(main())
