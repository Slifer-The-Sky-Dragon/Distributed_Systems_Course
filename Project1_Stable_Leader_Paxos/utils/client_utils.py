import random
from threading import Timer, Lock
from queue import Queue

import time
import grpc

from generated.server.v1 import server_api_pb2, server_api_pb2_grpc
from generated.common.v1 import types_pb2


class ClientState:
    MESSAGE_TAG = "REQUEST"
    SEND_MESSAGE_DELAY = 0.1

    def __init__(self, index, servers_port):
        self.index = index
        self.servers_port = servers_port
        self.leader_server_ind = 0
        self.timer_timeout = random.uniform(20, 25)
        self.timer = None
        self.write_lock = Lock()
        self.response_received = False
        self.cur_message_timestamp = ""
        self.remaining_transactions = Queue()

    def unicast_message_non_blocking(self, message, target_port):
        futures = []
        with grpc.insecure_channel(f"localhost:{target_port}") as channel:
            server_stub = server_api_pb2_grpc.RequestProcessServiceStub(channel)
            future = server_stub.SendRequest.future(message)
            futures.append(future)
            time.sleep(self.SEND_MESSAGE_DELAY)

    def broadcast_message_non_blocking(self, message):
        futures = []
        for server_port in self.servers_port:
            with grpc.insecure_channel(f"localhost:{server_port}") as channel:
                server_stub = server_api_pb2_grpc.RequestProcessServiceStub(channel)
                future = server_stub.SendRequest.future(message)
                futures.append(future)
                time.sleep(self.SEND_MESSAGE_DELAY)
        self.timer = Timer(self.timer_timeout, self.broadcast_message_non_blocking, (message,))
        self.timer.start()

    def run_one_transaction(self, transaction):
        self.cur_message_timestamp = str(time.time())
        message = types_pb2.ClientRequest(tag=self.MESSAGE_TAG, transaction=transaction,
                                          timestamp=self.cur_message_timestamp,
                                          client_id=self.index)
        self.unicast_message_non_blocking(message, self.servers_port[self.leader_server_ind])
        self.timer = Timer(self.timer_timeout, self.broadcast_message_non_blocking, (message,))
        self.timer.start()

        while not self.response_received:
            continue

        with self.write_lock:
            if self.timer is not None and self.timer.is_alive():
                self.timer.cancel()
            self.cur_message_timestamp = ""
            self.response_received = False
            if not self.remaining_transactions.empty():
                new_transaction = self.remaining_transactions.get()
                self.run_one_transaction(new_transaction)

    def run_transactions(self, transaction_list):
        run_flag = False
        if self.remaining_transactions.empty():
            run_flag = True

        with self.write_lock:
            for transaction in transaction_list:
                self.remaining_transactions.put(transaction)

            if run_flag:
                new_transaction = self.remaining_transactions.get()
                self.response_received = False
        if run_flag:
            self.run_one_transaction(new_transaction)


    def process_received_result_from_server(self, ballot_number, timestamp, result_code):
        with self.write_lock:
            if timestamp == self.cur_message_timestamp:
                self.leader_server_ind = int(ballot_number.pid)
                self.response_received = True
