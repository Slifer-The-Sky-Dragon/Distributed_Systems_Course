import random
from multiprocessing.util import ForkAwareLocal
from threading import Timer, Lock
import time
import grpc
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import dsa
import utils.crypto_utils as crypto_utils
from utils.log_utils import ServerLogger

from generated.server.v1 import server_api_pb2, server_api_pb2_grpc
from generated.client.v1 import client_api_pb2, client_api_pb2_grpc
from generated.common.v1 import types_pb2
from google.protobuf.any_pb2 import Any

PRIMARY_ROLE = "Primary"
FOLLOWER_ROLE = "Follower"
VIEW_CHANGE_ROLE = "ViewChange"
DISABLED_ROLE = "Disabled"

CLIENT_MESSAGE_TAG = "REQUEST"
PRE_PREPARE_MESSAGE_TAG = "PRE-PREPARE"
PREPARE_MESSAGE_TAG = "PREPARE"
COLLECTOR_PREPARE_MESSAGE_TAG = "COLLECTOR_PREPARE"
COMMIT_MESSAGE_TAG = "COMMIT"
COLLECTOR_COMMIT_MESSAGE_TAG = "COLLECTOR_COMMIT"
REPLY_MESSAGE_TAG = "REPLY"
VIEW_CHANGE_MESSAGE_TAG = "VIEW-CHANGE"
NEW_VIEW_MESSAGE_TAG = "NEW-VIEW"

NO_STATUS = "X"
PRE_PREPARED_STATUS = "PP"
PREPARED_STATUS = "P"
COMMITTED_STATUS = "C"
EXEC_STATUS = "E"

START_TIMER_COMMAND = "Start"
RESTART_TIMER_COMMAND = "Restart"
STOP_TIMER_COMMAND = "Stop"


class ServerState:
    SEND_MESSAGE_TIMEOUT = 2

    PRIVATE_KEY_CONFIG_INDEX = 0
    PUBLIC_KEY_CONFIG_INDEX = 1

    SUCCESS_CODE = -1
    FAILED_CODE = -2
    NO_OP_ID = -1

    NULL_OP = b""

    def initialized_server_stubs(self):
        for server_port in self.all_servers_port:
            if server_port == self.port:
                continue
            channel = grpc.insecure_channel(f"localhost:{server_port}")
            server_stub = server_api_pb2_grpc.RequestProcessServiceStub(channel)
            self.all_server_stubs[server_port] = server_stub

    def initialized_client_stubs(self):
        for client_port in self.clients_port:
            channel = grpc.insecure_channel(f"localhost:{client_port}")
            client_stub = client_api_pb2_grpc.ClientServiceStub(channel)
            self.all_client_stubs[client_port] = client_stub

    def initialize_variable_fields(self):
        self.view_number = 0
        self.seq_num = 0
        self.role = DISABLED_ROLE
        self.db = {client_ind: 10 for client_ind in range(self.clients_cnt)}
        self.is_byz = False
        self.sign_attack = 0
        self.crash_attack = 0
        self.time_attack = 0
        self.dark_attack = []
        self.equivocation_attack = []
        self.logger = ServerLogger()

        self.digest_to_client_request = {}
        self.digest_to_seq_num = {}
        self.seq_num_to_digest = {}
        self.pre_prepared_client_requests_digest = []
        self.accepted_pre_prepare_requests = {}  # no need to reset (v, n)
        self.accepted_prepare_requests = {}  # no need to reset with v
        self.prepare_request_count = {}  # no need to reset with v
        self.commit_request_count = {}  # no need to reset with v
        self.logged_prepare_requests_signature_info = {}  # no need to reset with v
        self.logged_commit_requests_signature_info = {}  # no need to reset with v
        self.logged_collector_prepare_requests_seq_num = set()
        self.logged_collector_prepare_requests = {}
        self.logged_view_change_requests = {}
        self.seq_num_status = {}

        self.liveness_timer_timeout = random.uniform(15, 16)
        self.liveness_timer_started = False
        self.liveness_timer = None
        self.new_executed = False

        self.view_timer_timeout = self.base_T
        self.view_timer_started = False
        self.view_timer = None

        self.server_state_lock = Lock()
        self.execution_waiting_set = set()

    def __init__(self, index, port, all_servers_port, server_crypto_config, all_servers_public_key, clients_port,
                 all_clients_public_key, f_value):
        self.index = index
        self.port = port
        self.all_servers_port = all_servers_port
        self.servers_cnt = len(self.all_servers_port)
        self.private_key = server_crypto_config[self.PRIVATE_KEY_CONFIG_INDEX]
        self.fake_key = dsa.generate_private_key(key_size=2048)
        self.public_key = server_crypto_config[self.PUBLIC_KEY_CONFIG_INDEX]
        self.all_servers_public_key = all_servers_public_key
        self.clients_port = clients_port
        self.clients_cnt = len(clients_port)
        self.all_clients_public_key = all_clients_public_key
        self.f_value = f_value
        self.role = DISABLED_ROLE
        self.base_T = 10
        self.time_attack_delay = 1

        self.all_server_stubs = {}
        self.all_client_stubs = {}
        self.initialized_server_stubs()
        self.initialized_client_stubs()

        self.initialize_variable_fields()

    def get_sign_key(self):
        if self.sign_attack:
            return self.fake_key
        else:
            return self.private_key

    def reset(self):
        self.role = DISABLED_ROLE
        self.config_liveness_timer(STOP_TIMER_COMMAND)
        self.config_view_timer(STOP_TIMER_COMMAND)
        self.initialize_variable_fields()

    def enable(self, is_byz, attack_list=None):
        if self.index == 0:
            self.role = PRIMARY_ROLE
        else:
            self.role = FOLLOWER_ROLE

        if self.role != PRIMARY_ROLE:
            self.config_view_timer(START_TIMER_COMMAND)

        self.is_byz = is_byz
        if is_byz:
            self.sign_attack = attack_list[0]
            self.crash_attack = attack_list[1]
            self.time_attack = attack_list[2]
            self.dark_attack = attack_list[3]
            self.equivocation_attack = attack_list[4]

    def is_primary_for_view(self, view_number):
        return view_number % self.servers_cnt == self.index

    def convert_pid_to_server_port(self, pid):
        return self.all_servers_port[pid]

    def convert_server_port_to_ind(self, server_port):
        for server_ind in range(len(self.all_servers_port)):
            if self.all_servers_port[server_ind] == server_port:
                return server_ind

    def get_primary_port(self):
        return self.convert_pid_to_server_port(self.view_number % self.servers_cnt)

    def get_primary_index(self):
        return self.view_number % self.servers_cnt

    def is_enable(self):
        return self.role != DISABLED_ROLE

    def get_client_request_unique_id(self, client_request):
        unique_id = (client_request.c, client_request.t)
        return unique_id

    def get_accepted_request_unique_id(self, request):
        unique_id = (request.v, request.n, request.d)
        return unique_id

    def get_seq_num_status(self, seq_num):
        if seq_num in self.seq_num_status:
            return self.seq_num_status[seq_num]
        return NO_STATUS

    def config_liveness_timer(self, timer_command):
        if timer_command == STOP_TIMER_COMMAND:
            if self.liveness_timer_started:
                self.liveness_timer_started = False
                self.liveness_timer.cancel()
                self.liveness_timer = None
        elif timer_command == RESTART_TIMER_COMMAND:
            if self.liveness_timer_started:
                self.liveness_timer.cancel()
            self.liveness_timer_started = True
            self.liveness_timer = Timer(self.liveness_timer_timeout, self.send_view_change_timer_callback)
            self.liveness_timer.start()
        elif timer_command == START_TIMER_COMMAND:
            if not self.liveness_timer_started:
                self.liveness_timer_started = True
                self.liveness_timer = Timer(self.liveness_timer_timeout, self.send_view_change_timer_callback)
                self.liveness_timer.start()


    def config_view_timer(self, timer_command):
        if timer_command == STOP_TIMER_COMMAND:
            if self.view_timer_started:
                self.view_timer_started = False
                self.view_timer.cancel()
                self.view_timer = None
                self.view_timer_timeout = self.base_T
        elif timer_command == START_TIMER_COMMAND:
            self.view_timer_started = True
            self.view_timer = Timer(self.view_timer_timeout, self.send_view_change_timer_callback)
            self.view_timer_timeout += self.base_T
            self.new_executed = False
            self.view_timer.start()

    def update_logged_collector_prepare_requests(self, collector_prepare_request):
        if collector_prepare_request.n not in self.logged_collector_prepare_requests_seq_num:
            self.logged_collector_prepare_requests_seq_num.add(collector_prepare_request.n)
            self.logged_collector_prepare_requests[collector_prepare_request.n] = collector_prepare_request
        else:
            prev_logged_collector_prepare_request = self.logged_collector_prepare_requests[collector_prepare_request.n]
            if prev_logged_collector_prepare_request.v < collector_prepare_request.v:
                self.logged_collector_prepare_requests[collector_prepare_request.n] = collector_prepare_request

    def unicast_message_non_blocking(self, message, server_target_port):
        server_ind = self.convert_server_port_to_ind(server_target_port)
        if server_ind in self.dark_attack:
            return
        if self.role == PRIMARY_ROLE and self.time_attack == 1:
            time.sleep(self.time_attack_delay)

        server_stub = self.all_server_stubs[server_target_port]
        try:
            server_stub.SendRequest(message, timeout=self.SEND_MESSAGE_TIMEOUT)
        except:
            print("Error in sending messages")

    def broadcast_message_non_blocking(self, message):
        if self.role == PRIMARY_ROLE and self.time_attack == 1:
            time.sleep(self.time_attack_delay)
        for server_ind in range(len(self.all_servers_port)):
            if server_ind in self.dark_attack:
                continue
            server_port = self.all_servers_port[server_ind]
            if server_port == self.port:
                continue
            server_stub = self.all_server_stubs[server_port]
            try:
                server_stub.SendRequest(message, timeout=self.SEND_MESSAGE_TIMEOUT)
            except:
                print("Error in sending messages")

    def equivocation_broadcast_message_non_blocking(self, message1, message2):
        for server_ind in range(len(self.all_servers_port)):
            if server_ind in self.dark_attack:
                continue
            server_port = self.all_servers_port[server_ind]
            if server_port == self.port:
                continue
            server_stub = self.all_server_stubs[server_port]
            try:
                if server_ind in self.equivocation_attack:
                    server_stub.SendRequest(message1, timeout=self.SEND_MESSAGE_TIMEOUT)
                else:
                    server_stub.SendRequest(message2, timeout=self.SEND_MESSAGE_TIMEOUT)
            except:
                print("Error in sending messages")

    def unicast_to_client(self, message, client_port):
        client_stub = self.all_client_stubs[client_port]
        try:
            client_stub.SendReplyResult(message, timeout=self.SEND_MESSAGE_TIMEOUT)
        except:
            print("Error in sending Reply Request")

    def change_to_primary_role(self, new_seq_num):
        self.role = PRIMARY_ROLE
        self.seq_num = new_seq_num - 1

    def change_to_follower_role(self, new_view_number):
        self.view_number = new_view_number
        self.role = FOLLOWER_ROLE
        self.new_executed = False
        self.config_view_timer(RESTART_TIMER_COMMAND)
        self.config_liveness_timer(STOP_TIMER_COMMAND)
        self.execution_waiting_set = set()

    def generate_view_change_request(self):
        all_logged_collector_prepare_requests = []
        for seq_num in self.logged_collector_prepare_requests_seq_num:
            all_logged_collector_prepare_requests.append(self.logged_collector_prepare_requests[seq_num])
        view_change_request = server_api_pb2.ViewChangeRequest(tag=VIEW_CHANGE_MESSAGE_TAG, v=self.view_number,
                                                               n=0, c=0,
                                                               p=all_logged_collector_prepare_requests,
                                                               i=self.index)
        sign_key = self.get_sign_key()
        view_change_request_signature = crypto_utils.sign(sign_key, view_change_request.SerializeToString())
        signed_view_change_request = server_api_pb2.SignedViewChangeRequest(request=view_change_request,
                                                                            signature=view_change_request_signature)
        if self.view_number not in self.logged_view_change_requests:
            self.logged_view_change_requests[self.view_number] = []
        self.logged_view_change_requests[self.view_number].append(signed_view_change_request)

        content = Any()
        content.Pack(signed_view_change_request)
        final_view_change_request = server_api_pb2.Request(content=content)

        return final_view_change_request

    def send_view_change_timer_callback(self):
        with self.server_state_lock:
            self.role = VIEW_CHANGE_ROLE
            self.view_number += 1
            self.execution_waiting_set = set()
            view_change_request = self.generate_view_change_request()
            #print(f"Send View Change {self.index} for v = {self.view_number}")
            self.config_view_timer(START_TIMER_COMMAND)
            self.config_liveness_timer(STOP_TIMER_COMMAND)
            self.broadcast_message_non_blocking(view_change_request)

    def send_view_change_request(self):
        self.role = VIEW_CHANGE_ROLE
        self.view_number += 1
        self.execution_waiting_set = set()
        view_change_request = self.generate_view_change_request()
        #print(f"Send View Change {self.index} for v = {self.view_number}")
        self.config_view_timer(START_TIMER_COMMAND)
        self.broadcast_message_non_blocking(view_change_request)

    def log_prepare_request_for_primary(self, client_request_digest, pre_prepare_request):
        prepare_request_unique_id = (self.view_number, self.seq_num, client_request_digest)
        self.prepare_request_count[prepare_request_unique_id] = 1

        prepare_request = server_api_pb2.PrepareRequest(tag=PREPARE_MESSAGE_TAG, v=pre_prepare_request.v,
                                                        n=pre_prepare_request.n, d=pre_prepare_request.d, i=self.index)
        sign_key = self.get_sign_key()
        prepare_request_signature = crypto_utils.sign(sign_key, prepare_request.SerializeToString())
        self.logged_prepare_requests_signature_info[prepare_request_unique_id] = [
            (self.index, prepare_request_signature)]

    def generate_pre_prepare_request(self, client_request, signed_client_request):
        self.seq_num += 1
        client_request_digest = crypto_utils.calculate_digest(client_request.SerializeToString())
        self.digest_to_client_request[client_request_digest] = signed_client_request
        self.digest_to_seq_num[client_request_digest] = self.seq_num
        self.seq_num_to_digest[self.seq_num] = client_request_digest
        pre_prepare_request = server_api_pb2.PrePrepareRequest(tag=PRE_PREPARE_MESSAGE_TAG, v=self.view_number,
                                                               n=self.seq_num, d=client_request_digest)
        sign_key = self.get_sign_key()
        pre_prepare_request_signature = crypto_utils.sign(sign_key, pre_prepare_request.SerializeToString())
        signed_pre_prepare_request = server_api_pb2.SignedPrePrepareRequest(request=pre_prepare_request,
                                                                            signature=pre_prepare_request_signature,
                                                                            m=signed_client_request)
        content = Any()
        content.Pack(signed_pre_prepare_request)
        final_pre_prepare_request = server_api_pb2.Request(content=content)
        self.log_prepare_request_for_primary(client_request_digest, pre_prepare_request)

        return final_pre_prepare_request

    def manage_correct_client_request(self, signed_client_request):
        client_request = signed_client_request.request
        client_request_digest = crypto_utils.calculate_digest(client_request.SerializeToString())
        if client_request_digest not in self.digest_to_client_request:
            self.digest_to_client_request[client_request_digest] = signed_client_request

        if client_request_digest in self.digest_to_seq_num:
            client_request_seq_num = self.digest_to_seq_num[client_request_digest]
            client_request_status = self.get_seq_num_status(client_request_seq_num)
        else:
            client_request_status = NO_STATUS

        if client_request_status != EXEC_STATUS:
            self.execution_waiting_set.add(client_request_digest)
            self.config_liveness_timer(START_TIMER_COMMAND)

    def manage_correct_client_request_digest(self, client_request_digest):
        if client_request_digest in self.digest_to_seq_num:
            client_request_seq_num = self.digest_to_seq_num[client_request_digest]
            client_request_status = self.get_seq_num_status(client_request_seq_num)
        else:
            client_request_status = NO_STATUS

        if client_request_status != EXEC_STATUS:
            self.execution_waiting_set.add(client_request_digest)
            self.config_liveness_timer(START_TIMER_COMMAND)

    def process_client_request(self, raw_request, signed_client_request):
        client_request = signed_client_request.request
        client_request_signature = signed_client_request.signature
        client_request_digest = crypto_utils.calculate_digest(client_request.SerializeToString())
        self.logger.add_log(str(signed_client_request))
        if not crypto_utils.verify(self.all_clients_public_key[client_request.c], client_request.SerializeToString(),
                                   client_request_signature):
            return
        if self.role == PRIMARY_ROLE:
            if client_request_digest in self.pre_prepared_client_requests_digest:
                return
            self.pre_prepared_client_requests_digest.append(client_request_digest)
            pre_prepare_request = self.generate_pre_prepare_request(client_request, signed_client_request)
            self.seq_num_status[self.seq_num] = PRE_PREPARED_STATUS
            if self.equivocation_attack == []:
                self.broadcast_message_non_blocking(pre_prepare_request)
            else:
                pre_prepare_request_2 = self.generate_pre_prepare_request(client_request, signed_client_request)
                self.seq_num_status[self.seq_num] = PRE_PREPARED_STATUS
                self.equivocation_broadcast_message_non_blocking(pre_prepare_request, pre_prepare_request_2)
        elif self.role == FOLLOWER_ROLE:
            self.manage_correct_client_request(signed_client_request)
            self.unicast_message_non_blocking(raw_request, self.get_primary_port())

    def process_read_only_request(self, signed_read_only_request):
        if self.crash_attack == 1:
            return

        read_only_request = signed_read_only_request.request
        read_only_signature = signed_read_only_request.signature
        self.logger.add_log(str(signed_read_only_request))
        if not crypto_utils.verify(self.all_clients_public_key[read_only_request.c],
                                   read_only_request.SerializeToString(),
                                   read_only_signature):
            return
        result = self.db[read_only_request.c]
        reply_request = self.generate_reply_request(read_only_request.t, read_only_request.c, result)
        self.unicast_to_client(reply_request, self.clients_port[read_only_request.c])

    def is_acceptable_pre_prepare_request(self, pre_prepare_request, pre_prepare_signature, signed_client_request):
        client_request = signed_client_request.request
        client_request_signature = signed_client_request.signature
        if pre_prepare_request.v != self.view_number:
            return False
        if (pre_prepare_request.v, pre_prepare_request.n) in self.accepted_pre_prepare_requests:
            return False

        if crypto_utils.verify(self.all_clients_public_key[client_request.c], client_request.SerializeToString(),
                               client_request_signature):
            self.manage_correct_client_request(signed_client_request)
        else:
            return False

        primary_server_ind = self.get_primary_index()
        if not crypto_utils.verify(self.all_servers_public_key[primary_server_ind],
                                   pre_prepare_request.SerializeToString(),
                                   pre_prepare_signature):
            return False
        if crypto_utils.calculate_digest(client_request.SerializeToString()) != pre_prepare_request.d:
            return False
        # low water mark and high water mark (Check point)
        return True

    def generate_prepare_request(self, pre_prepare_request):
        prepare_request = server_api_pb2.PrepareRequest(tag=PREPARE_MESSAGE_TAG, v=pre_prepare_request.v,
                                                        n=pre_prepare_request.n, d=pre_prepare_request.d, i=self.index)
        sign_key = self.get_sign_key()
        prepare_request_signature = crypto_utils.sign(sign_key, prepare_request.SerializeToString())
        signed_prepare_request = server_api_pb2.SignedPrepareRequest(request=prepare_request,
                                                                     signature=prepare_request_signature)
        content = Any()
        content.Pack(signed_prepare_request)
        final_prepare_request = server_api_pb2.Request(content=content)
        return final_prepare_request

    def process_pre_prepare_request(self, signed_pre_prepare_request):
        if self.role == PRIMARY_ROLE or self.role == VIEW_CHANGE_ROLE:
            return
        pre_prepare_request = signed_pre_prepare_request.request
        pre_prepare_signature = signed_pre_prepare_request.signature
        signed_client_request = signed_pre_prepare_request.m
        self.logger.add_log(str(signed_pre_prepare_request))
        if not self.is_acceptable_pre_prepare_request(pre_prepare_request, pre_prepare_signature,
                                                      signed_client_request):
            return
        self.digest_to_seq_num[pre_prepare_request.d] = pre_prepare_request.n
        self.seq_num_to_digest[pre_prepare_request.n] = pre_prepare_request.d
        self.accepted_pre_prepare_requests[(pre_prepare_request.v, pre_prepare_request.n)] = pre_prepare_request.d
        self.seq_num_status[pre_prepare_request.n] = PRE_PREPARED_STATUS
        prepare_request = self.generate_prepare_request(pre_prepare_request)
        self.unicast_message_non_blocking(prepare_request, self.get_primary_port())

    def generate_collector_prepare_request(self, prepare_request, prepare_request_unique_id):
        collected_signatures_info = []
        for signature_info_tuple in self.logged_prepare_requests_signature_info[prepare_request_unique_id]:
            i_value = signature_info_tuple[0]
            signature = signature_info_tuple[1]
            collected_signatures_info.append(server_api_pb2.SignatureInfo(i=i_value, signature=signature))

        collector_prepare_request = server_api_pb2.CollectorPrepareRequest(tag=COLLECTOR_PREPARE_MESSAGE_TAG,
                                                                           v=prepare_request.v, n=prepare_request.n,
                                                                           d=prepare_request.d,
                                                                           collected_signatures=collected_signatures_info)
        sign_key = self.get_sign_key()
        collector_prepare_request_signature = crypto_utils.sign(sign_key,
                                                                collector_prepare_request.SerializeToString())
        signed_collector_prepare_request = server_api_pb2.SignedCollectorPrepareRequest(
            request=collector_prepare_request,
            signature=collector_prepare_request_signature)
        content = Any()
        content.Pack(signed_collector_prepare_request)
        final_collector_prepare_request = server_api_pb2.Request(content=content)
        self.update_logged_collector_prepare_requests(collector_prepare_request)
        return final_collector_prepare_request

    def log_commit_request_for_primary(self, prepare_request):
        commit_request_unique_id = (prepare_request.v, prepare_request.n, prepare_request.d)
        self.commit_request_count[commit_request_unique_id] = 1

        commit_request = server_api_pb2.CommitRequest(tag=COMMIT_MESSAGE_TAG, v=prepare_request.v,
                                                      n=prepare_request.n, d=prepare_request.d, i=self.index)
        sign_key = self.get_sign_key()
        commit_request_signature = crypto_utils.sign(sign_key, commit_request.SerializeToString())
        self.logged_commit_requests_signature_info[commit_request_unique_id] = [
            (self.index, commit_request_signature)]

    def process_prepare_request(self, signed_prepare_request):
        if self.role != PRIMARY_ROLE:
            return
        prepare_request = signed_prepare_request.request
        prepare_signature = signed_prepare_request.signature
        self.logger.add_log(str(signed_prepare_request))
        if not crypto_utils.verify(self.all_servers_public_key[prepare_request.i], prepare_request.SerializeToString(),
                                   prepare_signature):
            return
        prepare_request_unique_id = self.get_accepted_request_unique_id(prepare_request)
        if self.crash_attack == 0:
            if prepare_request_unique_id in self.prepare_request_count:
                self.prepare_request_count[prepare_request_unique_id] += 1
                self.logged_prepare_requests_signature_info[prepare_request_unique_id].append(
                    (prepare_request.i, prepare_signature))
            else:
                self.prepare_request_count[prepare_request_unique_id] = 1
                self.logged_prepare_requests_signature_info[prepare_request_unique_id] = [
                    (prepare_request.i, prepare_signature)]

        if self.crash_attack == 0 and self.prepare_request_count[prepare_request_unique_id] == 2 * self.f_value + 1:
            collector_prepare_request = self.generate_collector_prepare_request(prepare_request,
                                                                                prepare_request_unique_id)
            if self.seq_num_status[prepare_request.n] == PRE_PREPARED_STATUS:
                self.seq_num_status[prepare_request.n] = PREPARED_STATUS
            self.log_commit_request_for_primary(prepare_request)
            self.broadcast_message_non_blocking(collector_prepare_request)

    def is_acceptable_collector_prepare_request(self, collector_prepare_request, collector_prepare_signature):
        primary_server_ind = self.get_primary_index()
        request_unique_id = (collector_prepare_request.v, collector_prepare_request.n)
        if not crypto_utils.verify(self.all_servers_public_key[primary_server_ind],
                                   collector_prepare_request.SerializeToString(),
                                   collector_prepare_signature):
            return False
        for collected_signature_info in collector_prepare_request.collected_signatures:
            server_index = collected_signature_info.i
            server_prepare_signature = collected_signature_info.signature
            server_prepare_request = server_api_pb2.PrepareRequest(tag=PREPARE_MESSAGE_TAG,
                                                                   v=collector_prepare_request.v,
                                                                   n=collector_prepare_request.n,
                                                                   d=collector_prepare_request.d,
                                                                   i=server_index)
            if not crypto_utils.verify(self.all_servers_public_key[server_index],
                                       server_prepare_request.SerializeToString(),
                                       server_prepare_signature):
                return False
        if request_unique_id not in self.accepted_pre_prepare_requests or \
                self.accepted_pre_prepare_requests[request_unique_id] != collector_prepare_request.d:
            return False
        return True

    def generate_commit_request(self, collector_prepare_request):
        commit_request = server_api_pb2.CommitRequest(tag=COMMIT_MESSAGE_TAG, v=collector_prepare_request.v,
                                                      n=collector_prepare_request.n, d=collector_prepare_request.d,
                                                      i=self.index)
        sign_key = self.get_sign_key()
        commit_request_signature = crypto_utils.sign(sign_key, commit_request.SerializeToString())
        signed_commit_request = server_api_pb2.SignedCommitRequest(request=commit_request,
                                                                   signature=commit_request_signature)
        content = Any()
        content.Pack(signed_commit_request)
        final_commit_request = server_api_pb2.Request(content=content)
        return final_commit_request

    def process_collector_prepare_request(self, signed_collector_prepare_request):
        if self.role == PRIMARY_ROLE or self.role == VIEW_CHANGE_ROLE:
            return
        collector_prepare_request = signed_collector_prepare_request.request
        collector_prepare_signature = signed_collector_prepare_request.signature
        self.logger.add_log(str(signed_collector_prepare_request))
        if not self.is_acceptable_collector_prepare_request(collector_prepare_request, collector_prepare_signature):
            return
        if self.crash_attack == 0:
            self.update_logged_collector_prepare_requests(collector_prepare_request)
            self.accepted_prepare_requests[
                (collector_prepare_request.v, collector_prepare_request.n)] = collector_prepare_request.d
            if self.seq_num_status[collector_prepare_request.n] == PRE_PREPARED_STATUS:
                self.seq_num_status[collector_prepare_request.n] = PREPARED_STATUS
            commit_request = self.generate_commit_request(collector_prepare_request)
            self.unicast_message_non_blocking(commit_request, self.get_primary_port())

    def generate_collector_commit_request(self, commit_request, commit_request_unique_id):
        collected_signatures_info = []
        for signature_info_tuple in self.logged_commit_requests_signature_info[commit_request_unique_id]:
            i_value = signature_info_tuple[0]
            signature = signature_info_tuple[1]
            collected_signatures_info.append(server_api_pb2.SignatureInfo(i=i_value, signature=signature))

        collector_commit_request = server_api_pb2.CollectorCommitRequest(tag=COLLECTOR_COMMIT_MESSAGE_TAG,
                                                                         v=commit_request.v, n=commit_request.n,
                                                                         d=commit_request.d,
                                                                         collected_signatures=collected_signatures_info)
        sign_key = self.get_sign_key()
        collector_commit_request_signature = crypto_utils.sign(sign_key,
                                                               collector_commit_request.SerializeToString())
        signed_collector_commit_request = server_api_pb2.SignedCollectorCommitRequest(
            request=collector_commit_request,
            signature=collector_commit_request_signature)
        content = Any()
        content.Pack(signed_collector_commit_request)
        final_collector_commit_request = server_api_pb2.Request(content=content)
        return final_collector_commit_request

    def execute_operation(self, operation):
        receiver_id = operation.receiver_id
        sender_id = operation.sender_id
        amount = operation.amount

        if operation.receiver_id == -1:
            return self.db[sender_id]
        else:
            if self.db[sender_id] >= amount:
                self.db[sender_id] -= amount
                self.db[receiver_id] += amount
                return self.SUCCESS_CODE
            else:
                return self.FAILED_CODE

    def generate_client_request_query(self, client_request_digest):
        client_request_query = server_api_pb2.ClientRequestQuery(d=client_request_digest, i=self.index)
        sign_key = self.get_sign_key()
        client_request_query_signature = crypto_utils.sign(sign_key, client_request_query.SerializeToString())
        signed_client_request_query = server_api_pb2.SignedClientRequestQuery(request=client_request_query,
                                                                              signature=client_request_query_signature)
        content = Any()
        content.Pack(signed_client_request_query)
        final_client_request_query = server_api_pb2.Request(content=content)
        return final_client_request_query

    def generate_client_request_query_response(self, signed_client_request):
        sign_key = self.get_sign_key()
        client_request_query_response_signature = crypto_utils.sign(sign_key,
                                                                    signed_client_request.SerializeToString())
        signed_client_query_response = server_api_pb2.SignedClientRequestQueryResponse(m=signed_client_request,
                                                                                       signature=client_request_query_response_signature)
        content = Any()
        content.Pack(signed_client_query_response)
        final_signed_client_query_response = server_api_pb2.Request(content=content)
        return final_signed_client_query_response

    def process_client_request_query(self, signed_client_request_query):
        client_request_query = signed_client_request_query.request
        client_request_query_signature = signed_client_request_query.signature
        self.logger.add_log(str(signed_client_request_query))
        if not crypto_utils.verify(self.all_servers_public_key[client_request_query.i],
                                   client_request_query.SerializeToString(),
                                   client_request_query_signature):
            return
        if client_request_query.d in self.digest_to_client_request:
            signed_client_request = self.digest_to_client_request[client_request_query.d]
            query_response_request = self.generate_client_request_query_response(signed_client_request)
            self.unicast_message_non_blocking(query_response_request, self.all_servers_port[client_request_query.i])

    def process_client_request_query_response(self, signed_client_request_query_response):
        self.logger.add_log(str(signed_client_request_query_response))
        signed_client_request = signed_client_request_query_response.m
        client_request = signed_client_request.request
        client_request_digest = crypto_utils.calculate_digest(client_request.SerializeToString())
        if client_request_digest not in self.digest_to_client_request:
            self.digest_to_client_request[client_request_digest] = signed_client_request
            client_request_seq_num = self.digest_to_seq_num[client_request_digest]
            self.execute_request(client_request_seq_num)

    def generate_reply_request(self, request_ts, client_index, result):
        reply_request = client_api_pb2.ReplyRequest(tag=REPLY_MESSAGE_TAG, v=self.view_number,
                                                    timestamp=request_ts, c=client_index, i=self.index, result=result)
        sign_key = self.get_sign_key()
        reply_request_signature = crypto_utils.sign(sign_key, reply_request.SerializeToString())
        signed_reply_request = client_api_pb2.SignedReplyRequest(request=reply_request,
                                                                 signature=reply_request_signature)
        return signed_reply_request

    def execute_request(self, seq_num):
        if seq_num > 1:
            if seq_num - 1 not in self.seq_num_status or self.seq_num_status[seq_num - 1] != EXEC_STATUS:
                return
        if seq_num not in self.seq_num_to_digest:
            return
        if self.seq_num_status[seq_num] == EXEC_STATUS:
            return

        client_request_digest = self.seq_num_to_digest[seq_num]
        if client_request_digest not in self.digest_to_client_request and client_request_digest != crypto_utils.calculate_digest(
                self.NULL_OP):
            client_request_query = self.generate_client_request_query(client_request_digest)
            self.broadcast_message_non_blocking(client_request_query)
            return
        #print(f"Request for Execute {self.index} {self.view_number} {seq_num} {self.seq_num_status[seq_num]}")
        self.seq_num_status[seq_num] = EXEC_STATUS

        if client_request_digest != crypto_utils.calculate_digest(self.NULL_OP):
            client_request = self.digest_to_client_request[client_request_digest].request
            #print(
            #    f"Request Executed {self.index} {self.view_number} {seq_num} {client_request.o.sender_id} {client_request.o.receiver_id} {client_request.o.amount}")
            result = self.execute_operation(client_request.o)
            if not self.new_executed:
                self.new_executed = True
                self.config_view_timer(STOP_TIMER_COMMAND)

            if self.role != PRIMARY_ROLE:
                self.execution_waiting_set.remove(client_request_digest)
                if len(self.execution_waiting_set) == 0:
                    self.config_liveness_timer(STOP_TIMER_COMMAND)
                else:
                    self.config_liveness_timer(RESTART_TIMER_COMMAND)
            reply_request = self.generate_reply_request(client_request.t, client_request.c, result)
            self.unicast_to_client(reply_request, self.clients_port[client_request.c])
        else:
            if client_request_digest in self.execution_waiting_set:
                self.execution_waiting_set.remove(client_request_digest)
            self.config_view_timer(STOP_TIMER_COMMAND)
            self.config_liveness_timer(RESTART_TIMER_COMMAND)
            self.new_executed = True
        self.execute_request(seq_num + 1)

    def process_commit_request(self, signed_commit_request):
        if self.role != PRIMARY_ROLE:
            return
        commit_request = signed_commit_request.request
        commit_signature = signed_commit_request.signature
        self.logger.add_log(str(signed_commit_request))
        if not crypto_utils.verify(self.all_servers_public_key[commit_request.i], commit_request.SerializeToString(),
                                   commit_signature):
            return

        commit_request_unique_id = self.get_accepted_request_unique_id(commit_request)
        if commit_request_unique_id in self.commit_request_count:
            self.commit_request_count[commit_request_unique_id] += 1
            self.logged_commit_requests_signature_info[commit_request_unique_id].append(
                (commit_request.i, commit_signature))
        else:
            self.commit_request_count[commit_request_unique_id] = 1
            self.logged_commit_requests_signature_info[commit_request_unique_id] = [
                (commit_request.i, commit_signature)]

        if self.commit_request_count[commit_request_unique_id] == 2 * self.f_value + 1:
            collector_commit_request = self.generate_collector_commit_request(commit_request,
                                                                              commit_request_unique_id)
            if self.seq_num_status[commit_request.n] == PREPARED_STATUS:
                self.seq_num_status[commit_request.n] = COMMITTED_STATUS
            self.broadcast_message_non_blocking(collector_commit_request)
            self.execute_request(commit_request.n)

    def is_acceptable_collector_commit_request(self, collector_commit_request, collector_commit_signature):
        primary_server_ind = self.get_primary_index()
        request_unique_id = (collector_commit_request.v, collector_commit_request.n)
        if not crypto_utils.verify(self.all_servers_public_key[primary_server_ind],
                                   collector_commit_request.SerializeToString(),
                                   collector_commit_signature):
            return False
        for collected_signature_info in collector_commit_request.collected_signatures:
            server_index = collected_signature_info.i
            server_commit_signature = collected_signature_info.signature
            server_commit_request = server_api_pb2.CommitRequest(tag=COMMIT_MESSAGE_TAG,
                                                                 v=collector_commit_request.v,
                                                                 n=collector_commit_request.n,
                                                                 d=collector_commit_request.d,
                                                                 i=server_index)
            if not crypto_utils.verify(self.all_servers_public_key[server_index],
                                       server_commit_request.SerializeToString(),
                                       server_commit_signature):
                return False
        if request_unique_id not in self.accepted_prepare_requests or \
                self.accepted_prepare_requests[request_unique_id] != collector_commit_request.d:
            return False
        return True

    def process_collector_commit_request(self, signed_collector_commit_request):
        if self.role == PRIMARY_ROLE or self.role == VIEW_CHANGE_ROLE:
            return
        collector_commit_request = signed_collector_commit_request.request
        collector_commit_signature = signed_collector_commit_request.signature
        self.logger.add_log(str(signed_collector_commit_request))
        if not self.is_acceptable_collector_commit_request(collector_commit_request, collector_commit_signature):
            return
        print("Request Commited")
        if self.seq_num_status[collector_commit_request.n] == PREPARED_STATUS:
            self.seq_num_status[collector_commit_request.n] = COMMITTED_STATUS
            self.execute_request(collector_commit_request.n)

    def is_acceptable_view_change_request(self, view_change_request, view_change_signature):
        if not crypto_utils.verify(self.all_servers_public_key[view_change_request.i],
                                   view_change_request.SerializeToString(),
                                   view_change_signature):
            return False
        for collector_prepare_request in view_change_request.p:
            for collected_signature_info in collector_prepare_request.collected_signatures:
                server_index = collected_signature_info.i
                server_prepare_signature = collected_signature_info.signature
                server_prepare_request = server_api_pb2.PrepareRequest(tag=PREPARE_MESSAGE_TAG,
                                                                       v=collector_prepare_request.v,
                                                                       n=collector_prepare_request.n,
                                                                       d=collector_prepare_request.d,
                                                                       i=server_index)
                if not crypto_utils.verify(self.all_servers_public_key[server_index],
                                           server_prepare_request.SerializeToString(),
                                           server_prepare_signature):
                    return False
        return True

    def generate_new_view_request_o_list(self, view_number, all_signed_view_change_requests, primary_update=False):
        o_list = []
        seq_nums = set()
        seq_num_digest = {}
        seq_num_v = {}

        for signed_view_change_request in all_signed_view_change_requests:
            view_change_request = signed_view_change_request.request
            for collector_prepare_request in view_change_request.p:
                if collector_prepare_request.n not in seq_nums:
                    seq_nums.add(collector_prepare_request.n)
                    seq_num_digest[collector_prepare_request.n] = collector_prepare_request.d
                    seq_num_v[collector_prepare_request.n] = collector_prepare_request.v
                else:
                    if collector_prepare_request.v > seq_num_v[collector_prepare_request.n]:
                        seq_num_digest[collector_prepare_request.n] = collector_prepare_request.d
                        seq_num_v[collector_prepare_request.n] = collector_prepare_request.v

        if primary_update:
            self.pre_prepared_client_requests_digest = []
            self.digest_to_seq_num = {}
            self.seq_num_to_digest = {}

        if len(seq_nums) == 0:
            max_seq_num = 0
        else:
            max_seq_num = max(seq_nums)

        for seq_num in range(1, max_seq_num + 1):
            if seq_num in seq_nums:
                d_value = seq_num_digest[seq_num]
            else:
                d_value = crypto_utils.calculate_digest(self.NULL_OP)

            if primary_update:
                self.pre_prepared_client_requests_digest.append(d_value)
                if seq_num not in self.seq_num_status:
                    self.seq_num_status[seq_num] = PRE_PREPARED_STATUS
                self.digest_to_seq_num[d_value] = seq_num
                self.seq_num_to_digest[seq_num] = d_value

            pre_prepare_request = server_api_pb2.PrePrepareRequest(tag=PRE_PREPARE_MESSAGE_TAG, v=view_number,
                                                                   n=seq_num, d=d_value)
            sign_key = self.get_sign_key()
            pre_prepare_request_signature = crypto_utils.sign(sign_key, pre_prepare_request.SerializeToString())
            signed_pre_prepare_request = server_api_pb2.SignedPrePrepareRequestWithNoMessage(
                request=pre_prepare_request,
                signature=pre_prepare_request_signature)

            o_list.append(signed_pre_prepare_request)

        return o_list

    def generate_new_view_request(self, view_number, primary_update=False):
        new_view_request_o = self.generate_new_view_request_o_list(view_number,
                                                                   self.logged_view_change_requests[view_number],
                                                                   primary_update)
        new_view_request = server_api_pb2.NewViewRequest(tag=NEW_VIEW_MESSAGE_TAG,
                                                         v=view_number,
                                                         signed_view_change_requests=self.logged_view_change_requests[
                                                             view_number],
                                                         o=new_view_request_o)
        sign_key = self.get_sign_key()
        new_view_request_signature = crypto_utils.sign(sign_key,
                                                       new_view_request.SerializeToString())
        signed_new_view_request = server_api_pb2.SignedNewViewRequest(request=new_view_request,
                                                                      signature=new_view_request_signature)
        content = Any()
        content.Pack(signed_new_view_request)
        final_new_view_request = server_api_pb2.Request(content=content)
        return final_new_view_request, len(new_view_request_o) + 1

    def process_view_change_request(self, signed_view_change_request):
        view_change_request = signed_view_change_request.request
        view_change_signature = signed_view_change_request.signature
        self.logger.add_log(signed_view_change_request)
        if not self.is_acceptable_view_change_request(view_change_request, view_change_signature):
            return
        #print(f"Correct VIEW CHANGE REQUEST {self.index} for v = {view_change_request.v}")
        if view_change_request.v not in self.logged_view_change_requests.keys():
            self.logged_view_change_requests[view_change_request.v] = []
        self.logged_view_change_requests[view_change_request.v].append(signed_view_change_request)

        if self.role == PRIMARY_ROLE or self.role == FOLLOWER_ROLE:
            if view_change_request.v > self.view_number and len(
                    self.logged_view_change_requests[view_change_request.v]) == self.f_value + 1:
                self.config_liveness_timer(STOP_TIMER_COMMAND)
                self.view_number = view_change_request.v - 1
                self.send_view_change_request()
        elif self.role == VIEW_CHANGE_ROLE:
            if self.is_primary_for_view(view_change_request.v) and (view_change_request.v >= self.view_number) and len(
                    self.logged_view_change_requests[
                        view_change_request.v]) == 2 * self.f_value + 1 and self.crash_attack == 0:
                new_view_request, new_seq_num = self.generate_new_view_request(view_change_request.v,
                                                                               primary_update=True)
                self.change_to_primary_role(new_seq_num)
                #print(f"Send NEW VIEW MESSAGE {self.index} for v={view_change_request.v}")
                self.broadcast_message_non_blocking(new_view_request)

    def is_correct_o_list(self, new_view_request):
        new_view_primary_index = new_view_request.v % self.servers_cnt
        o_list = self.generate_new_view_request_o_list(new_view_request.v, new_view_request.signed_view_change_requests)
        if len(o_list) != len(new_view_request.o):
            return False

        for i in range(len(o_list)):
            new_view_pre_prepare_request = new_view_request.o[i].request
            new_view_pre_prepare_signature = new_view_request.o[i].signature
            my_pre_prepare_request = o_list[i].request
            if new_view_pre_prepare_request != my_pre_prepare_request:
                return False

            if not crypto_utils.verify(self.all_servers_public_key[new_view_primary_index],
                                       new_view_pre_prepare_request.SerializeToString(),
                                       new_view_pre_prepare_signature):
                return False

        return True

    def is_acceptable_new_view_request(self, new_view_request, new_view_signature):
        new_view_primary_index = new_view_request.v % self.servers_cnt

        if not crypto_utils.verify(self.all_servers_public_key[new_view_primary_index],
                                   new_view_request.SerializeToString(),
                                   new_view_signature):
            return False

        for signed_view_change_request in new_view_request.signed_view_change_requests:
            view_change_request = signed_view_change_request.request
            view_change_signature = signed_view_change_request.signature
            if not self.is_acceptable_view_change_request(view_change_request,
                                                          view_change_signature) or not view_change_request.v == new_view_request.v:
                return False

        if not self.is_correct_o_list(new_view_request):
            return False

        return True

    def process_new_view_pre_prepare_requests(self, new_view_signed_pre_prepare_request):
        pre_prepare_request = new_view_signed_pre_prepare_request.request
        self.digest_to_seq_num[pre_prepare_request.d] = pre_prepare_request.n
        self.seq_num_to_digest[pre_prepare_request.n] = pre_prepare_request.d
        self.accepted_pre_prepare_requests[(pre_prepare_request.v, pre_prepare_request.n)] = pre_prepare_request.d
        self.manage_correct_client_request_digest(pre_prepare_request.d)
        if pre_prepare_request.n not in self.seq_num_status:
            self.seq_num_status[pre_prepare_request.n] = PRE_PREPARED_STATUS
        prepare_request = self.generate_prepare_request(pre_prepare_request)
        self.unicast_message_non_blocking(prepare_request, self.get_primary_port())

    def process_new_view_request(self, signed_new_view_request):
        new_view_request = signed_new_view_request.request
        new_view_signature = signed_new_view_request.signature
        self.logger.add_log(signed_new_view_request, is_new_view=True)
        if not self.is_acceptable_new_view_request(new_view_request, new_view_signature):
            return
        #print(f"Correct New View Message {self.index} for View = {new_view_request.v}")
        if self.role == PRIMARY_ROLE or self.role == FOLLOWER_ROLE:
            if new_view_request.v <= self.view_number:
                return
        else:
            if new_view_request.v < self.view_number:
                return
        self.change_to_follower_role(new_view_request.v)
        self.digest_to_seq_num = {}
        self.seq_num_to_digest = {}
        for new_view_signed_pre_prepare_request in new_view_request.o:
            self.process_new_view_pre_prepare_requests(new_view_signed_pre_prepare_request)

    def get_database(self):
        result = []
        for client_ind in range(self.clients_cnt):
            client_name = chr(ord('A') + client_ind)
            client_balance = self.db[client_ind]
            result.append(f"({client_name} : {client_balance})")
        return server_api_pb2.StringResult(result=" | ".join(result))

    def get_seq_info(self, seq_num):
        return server_api_pb2.StringResult(result=self.get_seq_num_status(seq_num))

    def get_logs(self):
        return server_api_pb2.StringResult(result=self.logger.get_logs())

    def get_view_logs(self):
        return server_api_pb2.StringResult(result=self.logger.get_view_logs())
