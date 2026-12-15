#!/usr/bin/env python3
from collections import namedtuple
from plumbum import local
import os
import random
import yaml

from dyno_node import DynoNode
import datastore
from tls_util import make_cluster_certs
from utils import dict_request, make_get_rest_call, sum_racks, teardown_running_cluster, \
    tokens_for_cluster, wait_for

# TODO: Make this path absolute based on param instead of relative.
CLUSTER_DESC_FILEPATH='../running_cluster.yaml'
DYN_O_MITE_DEFAULTS = dict(
    data_store=datastore.DATA_STORE,
    datastore_connections=1,
    hash_tag='{}',
    # /info's gauges, which the tests wait on, are updated every stats_interval
    stats_interval=200,
)
INTERNODE_LISTEN = 8101
CLIENT_LISTEN = 8102
REDIS_PORT = 1212
STATS_PORT = 22222

class DynoSpec(namedtuple('DynoSpec', 'ip dnode_port client_port rack dc token '
    'local_connections remote_connections seed_string req_conf')):
    """Specifies how to launch a dynomite node"""

    def __new__(cls, ip, dnode_port, client_port, rack, dc, token, local_connections,
                remote_connections, req_conf):
        seed_string = '{}:{}:{}:{}:{}'.format(ip, dnode_port, rack, dc, token)
        return super(DynoSpec, cls).__new__(cls, ip, dnode_port, client_port, rack,
            dc, token, local_connections, remote_connections, seed_string, req_conf)

    def __init__(self, ip, dnode_port, client_port, rack, dc, token, local_connections,
                 remote_connections, req_conf):
        self.data_store_port = REDIS_PORT
        self.stats_port = STATS_PORT
        # dict(cert=, key=, ca=) with the PEM file paths for peer TLS, or None
        self.tls_files = None

    def _generate_config(self, seeds_list):
        conf = dict(DYN_O_MITE_DEFAULTS)
        conf['datacenter'] = self.dc
        conf['rack'] = self.rack
        dyn_listen = '{}:{}'.format(self.ip, self.dnode_port)
        conf['dyn_listen'] = dyn_listen
        conf['listen'] = '{}:{}'.format(self.ip, self.client_port)

        # filter out our own seed string; a node alone has none, and
        # dynomite doesn't take an empty list
        seeds = [s for s in seeds_list if s != self.seed_string]
        if seeds:
            conf['dyn_seeds'] = seeds
        conf['servers'] = ['{}:{}:0'.format(self.ip, self.data_store_port)]
        conf['stats_listen'] = '{}:{}'.format(self.ip, self.stats_port)
        conf['tokens'] = self.token
        # dynomite needs at least 1; it used to take 0 for unset and use 1
        conf['local_peer_connections'] = max(1, self.local_connections)
        conf['remote_peer_connections'] = max(1, self.remote_connections)

        # Add configurations based on the request.
        for conf_key, conf_value in self.req_conf.items():
            conf[conf_key] = conf_value

        if self.tls_files is not None:
            conf['peer_tls'] = True
            conf['peer_tls_cert'] = self.tls_files['cert']
            conf['peer_tls_key'] = self.tls_files['key']
            conf['peer_tls_ca'] = self.tls_files['ca']
        return dict(dyn_o_mite=conf)

    def write_config(self, seeds_list):
        config = self._generate_config(seeds_list)
        filename = 'conf/{}:{}:{}.yml'.format(self.dc, self.rack, self.token)
        with open(filename, 'w') as fh:
            yaml.dump(config, fh, default_flow_style=False)
        return filename

class DynoCluster(object):
    def __init__(self, request_file, ips, peer_tls=False):
        # Load the YAML file describing the cluster.
        with open(request_file, 'r') as fh:
            self.request = yaml.safe_load(fh)

        self.ips = ips
        # Mutual TLS between the nodes, with certificates made at launch.
        self.peer_tls = peer_tls
        self.nodes = []
        self.counts_by_dc = {}
        self.counts_by_rack = {}
        # Generate the specification for each node to be started in the cluster.
        self.specs = list(self._generate_dynomite_specs())

    def _generate_dynomite_specs(self):
        tokens = tokens_for_cluster(self.request['cluster_desc'], None)
        self.counts_by_rack = dict_request(self.request['cluster_desc'], 'name', 'racks')
        self.counts_by_dc = sum_racks(self.counts_by_rack)
        total_nodes = sum(self.counts_by_dc.values())

        for dc, racks in tokens:
            dc_count = self.counts_by_dc[dc]
            rack_count = self.counts_by_rack[dc]
            remote_count = total_nodes - dc_count
            for rack, tokens in racks:
                local_count = rack_count[rack] - 1
                for token in tokens:
                    ip = next(self.ips)
                    yield DynoSpec(ip, INTERNODE_LISTEN, CLIENT_LISTEN, rack, dc, token,
                        local_count, remote_count, self.request['conf'])

    def _get_cluster_desc_yaml(self):
        yaml_desc = dict(test_dir=str(local.cwd))
        cluster_desc = [dict(name='dyno_nodes')]
        cluster_desc.append(dict(name='redis_nodes'))
        cluster_desc[0]['pids']=[]
        cluster_desc[1]['pids']=[]
        for node in self.nodes:
            cluster_desc[0]['pids'].append(node.get_dyno_node_pid())
            cluster_desc[1]['pids'].append(node.get_storage_node_pid())
        yaml_desc['cluster_desc'] = cluster_desc
        return yaml_desc

    def _pre_launch_sanity_check(self):
        """Checks if there is a cluster already running and tears it down"""
        teardown_running_cluster(CLUSTER_DESC_FILEPATH)

    def _write_running_cluster_file(self):
        yaml_cluster_desc = self._get_cluster_desc_yaml()
        with open(CLUSTER_DESC_FILEPATH, 'w') as outfile:
            yaml.dump(yaml_cluster_desc, outfile, default_flow_style=False)

    def _print_cluster_topology(self):
        tokens = tokens_for_cluster(self.request['cluster_desc'], None)
        print("Cluster topology:-");
        for dc, racks in tokens:
            print("\tDC: %s" % dc)
            for rack, tokens in racks:
                print("\t\tRack: %s" % rack)
                # Nested loop is okay here since the #nodes will always be small.
                for node in self.nodes:
                    if node.spec.dc == dc and node.spec.rack == rack:
                        print("\t\t\tNode: %s  || PID: %s" % (node.name, \
                            node.get_dyno_node_pid()))

    def _delete_running_cluster_file(self):
        os.remove(CLUSTER_DESC_FILEPATH)

    def _make_certs(self):
        """A CA and a certificate per node, in tls/ under the test directory."""
        tls_dir = os.path.abspath('tls')
        ca_cert, certs = make_cluster_certs(tls_dir, [spec.ip for spec in self.specs])
        for spec in self.specs:
            key, cert = certs[spec.ip]
            spec.tls_files = dict(cert=cert, key=key, ca=ca_cert)

    def launch(self):
        self._pre_launch_sanity_check()
        if self.peer_tls:
            self._make_certs()
        # Get the list of seeds from the specification for each node.
        seeds_list = [spec.seed_string for spec in self.specs]
        # Launch each individual Dyno node.
        self.nodes = [DynoNode(spec, seeds_list) for spec in self.specs]
        for n in self.nodes:
            n.launch()

        # Now that the cluster is up, write its description to a file.
        self._write_running_cluster_file()
        self._print_cluster_topology()

    def teardown(self):
        for n in self.nodes:
            n.teardown()

        # Delete the cluster description file if it exists.
        self._delete_running_cluster_file()

    def __enter__(self):
        self.launch()

    def __exit__(self, type_, value, traceback):
        self.teardown()

    def peer_connections(self, node):
        """The node's peer_connections gauge, or None while it's down."""
        info = node.info()
        return None if info is None else info['dyn_o_mite']['peer_connections']

    def full_peer_connections(self, node, peers=None):
        """The peer_connections gauge of a node connected to all of 'peers'
        (default: all the other nodes)."""
        if peers is None:
            peers = self.nodes
        conf = node.spec._generate_config([])['dyn_o_mite']
        return sum(conf['local_peer_connections'] if peer.spec.dc == node.spec.dc
                   else conf['remote_peer_connections']
                   for peer in peers if peer is not node)

    def wait_until_ready(self, timeout=30):
        """Waits for every node to be connected to its datastore and to all
        its peers. A node started before a peer had its connections to it
        refused and retries them after a backoff of 1 s; until then,
        requests through it can fail with 'Peer Node is not connected'."""
        for node in self.nodes:
            full = self.full_peer_connections(node)
            wait_for(node.name + "'s datastore", node.ping_ok, timeout)
            wait_for(node.name + "'s peer connections",
                     lambda: (self.peer_connections(node) or 0) >= full,
                     timeout)

    def enable_read_repairs(self):
        for node in self.nodes:
            r = make_get_rest_call('http://%s:22222/read_repairs/enable' % node.ip)
            assert r.text.find('ENABLED') != -1

    def disable_read_repairs(self):
        for node in self.nodes:
            r = make_get_rest_call('http://%s:22222/read_repairs/disable' % node.ip)
            assert r.text.find('DISABLED') != -1

    def set_cluster_consistency_level(self, quorum_option):
        assert "DC_ONE" in quorum_option or \
               "DC_QUORUM" in quorum_option or \
               "DC_SAFE_QUORUM" in quorum_option
        for node in self.nodes:
            make_get_rest_call('http://%s:22222/set_consistency/read/%s' % \
                (node.ip, quorum_option))
            make_get_rest_call('http://%s:22222/set_consistency/write/%s' % \
                (node.ip, quorum_option))

    # Returns the name of the first DC with multiple racks along with the rack count.
    # Returns None if no DC has multiple racks.
    def get_multi_rack_dc(self):
        for dc, racks in self.counts_by_rack.items():
            if len(racks) > 1:
                return dc, racks

    # Returns the DynoNode object of the node that contains 'key' under 'dc' and 'rack'.
    def find_node_with_key(self, dc, rack, key):
        for node in self.nodes:
            if node.spec.dc == dc and node.spec.rack == rack:
                node_conn = node.get_data_store_connection()
                if node_conn.exists(key):
                    return node

    def get_connection(self):
        node = random.choice(self.nodes)
        return node.get_connection()

    # Returns a connection to a node in the DC returned by get_multi_rack_dc(), so
    # that quorum reads are coordinated in the same DC that tests inspect.
    # Returns None if no DC has multiple racks.
    def get_connection_to_multi_rack_dc(self):
        multi_rack_dc = self.get_multi_rack_dc()
        if multi_rack_dc is None:
            return None
        dc, racks = multi_rack_dc
        node = random.choice([n for n in self.nodes if n.spec.dc == dc])
        return node.get_connection()
