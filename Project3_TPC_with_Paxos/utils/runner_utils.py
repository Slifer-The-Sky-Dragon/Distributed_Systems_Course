import random
from threading import Timer, Lock
from queue import Queue

import time
import grpc

from generated.server.v1 import server_api_pb2, server_api_pb2_grpc
from generated.common.v1 import types_pb2
from generated.runner.v1 import runner_api_pb2, runner_api_pb2_grpc

SUCCESS_CODE = 1
FAILED_CODE = 0
SKIPPED_CODE = -1
ABORT_CODE = -2
NO_RESULT = -3


class RunnerState:
    MESSAGE_TAG = "REQUEST"
    SEND_MESSAGE_DELAY = 0.1
    MAX_RETRY = 2

    def initialize_server_stubs(self, servers_port):
        server_stubs = []
        for server_port in servers_port:
            server_channel = grpc.insecure_channel(f"localhost:{server_port}")
            server_stub = server_api_pb2_grpc.RequestProcessServiceStub(server_channel)
            server_stubs.append(server_stub)
        return server_stubs

    def initialize_cluster_leaders(self):
        leaders = []
        for cluster_ind in range(self.clusters_cnt):
            leaders.append(cluster_ind * self.clusters_size)
        return leaders

    def __init__(self, index, servers_port, clusters_cnt, clusters_size, data_item_cluster_info):
        self.index = index
        self.servers_port = servers_port
        self.server_stubs = self.initialize_server_stubs(servers_port)
        self.data_item_cluster_info = data_item_cluster_info
        self.clusters_cnt = clusters_cnt
        self.clusters_size = clusters_size
        self.cluster_leaders_ind = self.initialize_cluster_leaders()
        self.timer_timeout = random.uniform(9, 10)
        self.timer = None
        self.response_received = False
        self.retry_cnt = 0
        self.response_code = -4
        self.cur_message_timestamp = ""
        self.total_latency = 0.0
        self.successful_transaction_cnt = 0
        self.server_response_lock = Lock()

    def unicast_message_non_blocking(self, message, server_ind):
        server_stub = self.server_stubs[server_ind]
        server_stub.SendRequest(message)

    def broadcast_message_non_blocking(self, message, target_cluster_ind):
        with self.server_response_lock:
            if message.timestamp != self.cur_message_timestamp:
                return
            self.retry_cnt += 1
            if self.retry_cnt > self.MAX_RETRY:
                self.response_received = True
                self.response_code = NO_RESULT
                print(f"Runner {self.index} No Result, going to next request")
                return
        start_ind = target_cluster_ind * self.clusters_size
        end_ind = (target_cluster_ind + 1) * self.clusters_size

        for server_ind in range(start_ind, end_ind):
            server_stub = self.server_stubs[server_ind]
            server_stub.SendRequest(message)

        self.timer = Timer(self.timer_timeout, self.broadcast_message_non_blocking, (message, target_cluster_ind))
        self.timer.start()

    def run_one_transaction(self, transaction):
        self.cur_message_timestamp = str(time.time())
        sender_data_item_cluster_ind = self.data_item_cluster_info[transaction.sender_id]
        message = types_pb2.ClientRequest(tag=self.MESSAGE_TAG, transaction=transaction,
                                          timestamp=self.cur_message_timestamp,
                                          client_id=self.index)
        print(
            f"RUNNER = {self.index}, DATA_ITEM_CLUSTER = {sender_data_item_cluster_ind}, LEADER = {self.cluster_leaders_ind[sender_data_item_cluster_ind]}")
        self.unicast_message_non_blocking(message, self.cluster_leaders_ind[sender_data_item_cluster_ind])
        self.timer = Timer(self.timer_timeout, self.broadcast_message_non_blocking,
                           (message, sender_data_item_cluster_ind))
        self.timer.start()

        while not self.response_received:
            continue

        with self.server_response_lock:
            if self.timer is not None and self.timer.is_alive():
                self.timer.cancel()
            self.cur_message_timestamp = ""
            self.response_received = False
            self.retry_cnt = 0

    def run_transactions(self, transaction_list):
        for transaction in transaction_list:
            send_time = time.time()
            self.run_one_transaction(transaction)
            latency = time.time() - send_time
            if self.response_code != NO_RESULT:
                self.total_latency += latency
                self.successful_transaction_cnt += 1

    def process_received_result_from_server(self, ballot_number, timestamp, result_code):
        with self.server_response_lock:
            if timestamp == self.cur_message_timestamp:
                server_cluster = int(ballot_number.pid) // self.clusters_size
                self.cluster_leaders_ind[server_cluster] = int(ballot_number.pid)
                self.response_received = True
                self.response_code = result_code

    def get_performance_metric(self):
        return runner_api_pb2.PerformanceMetric(latency=self.total_latency,
                                                successful_transactions_cnt=self.successful_transaction_cnt)
