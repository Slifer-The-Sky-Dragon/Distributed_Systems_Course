import random
from threading import Timer, Lock, Event
from queue import Queue

import time
import grpc

from google.protobuf.any_pb2 import Any

from generated.server.v1 import server_api_pb2, server_api_pb2_grpc
from generated.common.v1 import types_pb2
import utils.crypto_utils as crypto_utils

CLIENT_MESSAGE_TAG = "REQUEST"
READ_ONLY_MESSAGE_TAG = "READ_ONLY"


class ClientState:
    SEND_MESSAGE_TIMEOUT = 2
    PRIVATE_KEY_CONFIG_INDEX = 0
    PUBLIC_KEY_CONFIG_INDEX = 1

    SUCCESS_CODE = -1
    FAILED_CODE = -2

    def __init__(self, index, servers_port, client_crypto_config, all_servers_public_key, f_value):
        self.index = index
        self.servers_port = servers_port
        self.private_key = client_crypto_config[self.PRIVATE_KEY_CONFIG_INDEX]
        self.public_key = client_crypto_config[self.PUBLIC_KEY_CONFIG_INDEX]
        self.crypto_config = client_crypto_config
        self.all_servers_public_key = all_servers_public_key
        self.f_value = f_value

        self.primary_server_ind = 0
        self.timer_timeout = random.uniform(25, 26)
        self.timer = None
        self.client_state_lock = Lock()
        self.cur_request_timestamp = ""
        self.remaining_operations = Queue()
        self.response_list = Queue()
        self.operation_done_event = Event()
        self.is_cur_request_response_received = False
        self.result_votes = {}

    def unicast_message_non_blocking(self, message, target_port):
        with grpc.insecure_channel(f"localhost:{target_port}") as channel:
            server_stub = server_api_pb2_grpc.RequestProcessServiceStub(channel)
            server_stub.SendRequest(message, timeout=self.SEND_MESSAGE_TIMEOUT)

    def broadcast_message_non_blocking(self, message):
        for server_port in self.servers_port:
            with grpc.insecure_channel(f"localhost:{server_port}") as channel:
                server_stub = server_api_pb2_grpc.RequestProcessServiceStub(channel)
                server_stub.SendRequest(message, timeout=self.SEND_MESSAGE_TIMEOUT)
        self.timer = Timer(self.timer_timeout, self.broadcast_message_non_blocking, (message,))
        self.timer.start()

    def generate_operation_client_request(self, operation):
        self.cur_request_timestamp = str(time.time())

        operation = types_pb2.Operation(sender_id=operation.sender_id, receiver_id=operation.receiver_id,
                                        amount=operation.amount)
        message = types_pb2.ClientRequest(tag=CLIENT_MESSAGE_TAG, o=operation,
                                          t=self.cur_request_timestamp,
                                          c=self.index)
        message_signature = crypto_utils.sign(self.private_key, message.SerializeToString())
        signed_message = types_pb2.SignedClientRequest(request=message, signature=message_signature)

        content = Any()
        content.Pack(signed_message)
        request = server_api_pb2.Request(content=content)

        return request

    def generate_operation_readonly_request(self):
        self.cur_request_timestamp = str(time.time())
        message = types_pb2.ReadOnlyRequest(tag=READ_ONLY_MESSAGE_TAG, t=self.cur_request_timestamp, c=self.index)
        message_signature = crypto_utils.sign(self.private_key, message.SerializeToString())
        signed_message = types_pb2.SignedReadOnlyRequest(request=message, signature=message_signature)

        content = Any()
        content.Pack(signed_message)
        request = server_api_pb2.Request(content=content)

        return request

    def broadcast_client_request(self, client_request):
        self.timer = Timer(self.timer_timeout, self.broadcast_client_request, (client_request,))
        self.timer.start()
        self.broadcast_message_non_blocking(client_request)

        while not self.is_cur_request_response_received:
            continue

        self.timer.cancel()
        self.operation_done_event.set()

    def change_readonly_request_to_client_request(self, readonly_operation, timestamp):
        with self.client_state_lock:
            if self.is_cur_request_response_received or timestamp != self.cur_request_timestamp:
                return
            self.is_cur_request_response_received = False
            self.result_count = {}
        client_request = self.generate_operation_client_request(readonly_operation)
        self.timer = Timer(self.timer_timeout, self.broadcast_client_request, (client_request,))
        self.unicast_message_non_blocking(client_request, self.servers_port[self.primary_server_ind])

        while not self.is_cur_request_response_received:
            continue

        self.timer.cancel()
        self.operation_done_event.set()


    def run_one_operation(self, operation):
        with self.client_state_lock:
            self.is_cur_request_response_received = False
            self.result_votes = {}

        if operation.receiver_id != -1:
            request = self.generate_operation_client_request(operation)
            self.timer = Timer(self.timer_timeout, self.broadcast_client_request, (request,))
        else:
            request = self.generate_operation_readonly_request()
            self.timer = Timer(self.timer_timeout, self.change_readonly_request_to_client_request,
                               (operation, self.cur_request_timestamp))

        self.timer.start()
        if operation.receiver_id != -1:
            self.unicast_message_non_blocking(request, self.servers_port[self.primary_server_ind])
        else:
            self.broadcast_message_non_blocking(request)

        while not self.is_cur_request_response_received:
            continue

        self.timer.cancel()
        self.operation_done_event.set()

    def add_operations(self, operation_list):
        self.remaining_operations = Queue()
        self.response_list = Queue()

        for operation in operation_list:
            self.remaining_operations.put(operation)

    def run_operations(self):
        while not self.remaining_operations.empty():
            new_operation = self.remaining_operations.get()
            self.operation_done_event.clear()
            self.run_one_operation(new_operation)
            self.operation_done_event.wait()

    def process_reply_request(self, signed_reply_request):
        reply_request = signed_reply_request.request
        reply_request_signature = signed_reply_request.signature
        if not crypto_utils.verify(self.all_servers_public_key[reply_request.i], reply_request.SerializeToString(),
                                   reply_request_signature):
            return
        if reply_request.timestamp != self.cur_request_timestamp:
            return

        self.primary_server_ind = reply_request.v % len(self.all_servers_public_key)

        result_id = (reply_request.timestamp, reply_request.result)
        if result_id not in self.result_votes:
            self.result_votes[result_id] = {reply_request.i}
        else:
            self.result_votes[result_id].add(reply_request.i)

        if len(self.result_votes[result_id]) == 2 * self.f_value + 1:
            self.is_cur_request_response_received = True
