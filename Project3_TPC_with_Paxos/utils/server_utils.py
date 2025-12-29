import random
from threading import Timer, Lock
import time
import grpc

from generated.server.v1 import server_api_pb2, server_api_pb2_grpc
from generated.runner.v1 import runner_api_pb2, runner_api_pb2_grpc
from generated.common.v1 import types_pb2

INITIATED_ROLE = "Initiated"
CANDIDATE_ROLE = "Candidate"
LEADER_ROLE = "Leader"
FOLLOWER_ROLE = "Follower"
DISABLED_ROLE = "Disabled"

client_MESSAGE_TAG = "REQUEST"
PREPARE_MESSAGE_TAG = "PREPARE"
ACK_MESSAGE_TAG = "ACK"
ACCEPT_MESSAGE_TAG = "ACCEPT"
ACCEPTED_MESSAGE_TAG = "ACCEPTED"
COMMIT_MESSAGE_TAG = "COMMIT"
REPLY_MESSAGE_TAG = "REPLY"
NEW_VIEW_MESSAGE_TAG = "NEW-VIEW"

TPC_PREPARE_TAG = "TPC_PREPARE"
TPC_PREPARED_TAG = "TPC_PREPARED"
TPC_COMMIT_TAG = "TPC_COMMIT"
TPC_ABORT_TAG = "TPC_ABORT"
TPC_ACK_TAG = "TPC_ACK"


class ServerState:
    SEND_MESSAGE_DELAY = 0.1
    RESET_TIMER_COMMAND = "RESET_TIMER_COMMAND"
    STOP_TIMER_COMMAND = "STOP_TIMER_COMMAND"
    START_TIMER_COMMAND = "START_TIMER_COMMAND"

    ACCEPTED_REQUESTS_LIST_BALLOT_IND = 0
    ACCEPTED_REQUESTS_LIST_SEQ_IND = 1
    ACCEPTED_REQUESTS_LIST_client_REQUEST_IND = 2

    NO_STATUS = "X"
    ACCEPT_STATUS = "A"
    COMMIT_STATUS = "C"
    EXEC_STATUS = "E"

    TPC_NONE = "N"
    TPC_PREPARE = "P"
    TPC_PREPARED = "PP"
    TPC_COMMIT = "C"
    TPC_ABORT = "A"

    SUCCESS_CODE = 1
    FAILED_CODE = 0
    SKIPPED_CODE = -1
    ABORT_CODE = -2

    NO_OP_ID = -1

    DB_DEFAULT_VALUE = 10

    def initialize_server_stubs(self, servers_port):
        server_stubs = []
        for server_port in servers_port:
            server_channel = grpc.insecure_channel(f"localhost:{server_port}")
            server_stub = server_api_pb2_grpc.RequestProcessServiceStub(server_channel)
            server_stubs.append(server_stub)
        return server_stubs

    def initialize_server_db(self):
        db = {}
        wal = {}
        for data_item_ind in self.data_item_cluster_info.keys():
            data_item_cluster = self.data_item_cluster_info[data_item_ind]
            if data_item_cluster == self.cluster_index:
                db[data_item_ind] = self.DB_DEFAULT_VALUE
                wal[data_item_ind] = ""
        return db, wal

    def initialize_cluster_leaders(self):
        leaders = []
        for cluster_ind in range(self.clusters_cnt):
            leaders.append(cluster_ind * self.clusters_size)
        return leaders

    def initialize_state_data(self, data_item_cluster_info):
        self.role = INITIATED_ROLE
        self.complete_log = []
        self.new_view_log = []
        self.votes_cnt = 0
        self.seq_number = 1
        self.ballot_number = types_pb2.BallotNumber(num=0, pid=self.index)
        self.logged_prepare_messages_ballot_number = []
        self.logged_client_requests = []
        self.logged_accept_requests = []
        self.waiting_requests = set()
        self.requests_status = {}
        self.received_participant_leader_prepared = {}
        self.leader_accept_requests_votes = {}
        self.leader_accept_logs = []
        self.received_tpc_ack = {}
        self.received_ballot_number_new_view = {}
        self.logged_request_results = {}

        self.data_item_cluster_info = data_item_cluster_info
        self.db, self.wal = self.initialize_server_db()
        self.leader_locks = {}
        self.cluster_leaders_ind = self.initialize_cluster_leaders()

        self.tpc_prepare_broadcast_timer = {}
        self.tpc_prepare_abort_timer = {}
        self.tpc_prepared_broadcast_timer = {}
        self.tpc_ack_broadcast_timer = {}

    def __init__(self, index, cluster_index, clusters_size, clusters_cnt, port, server_ports, runner_ports,
                 data_item_cluster_info, f_value):
        self.index = index
        self.cluster_index = cluster_index
        self.clusters_size = clusters_size
        self.clusters_cnt = clusters_cnt
        self.port = port
        self.all_server_ports = server_ports
        self.all_client_ports = runner_ports
        self.f_value = f_value
        self.all_server_stubs = self.initialize_server_stubs(server_ports)

        self.initialize_state_data(data_item_cluster_info)

        self.timer_timeout = random.uniform(5, 6)
        self.tpc_prepare_broadcast_timeout = random.uniform(6, 7)
        self.tpc_prepared_broadcast_timeout = random.uniform(6, 7)
        self.tpc_ack_broadcast_timeout = random.uniform(6, 7)
        self.tpc_prepare_abort_timeout = random.uniform(12, 15)
        self.tp = 6
        self.timer_started = False
        self.timer = None
        self.__write_lock = Lock()
        self.log = []

    @staticmethod
    def requires_enable_server(func):
        def wrapper(self, *args, **kwargs):
            if self.role != DISABLED_ROLE:
                func(self, *args, **kwargs)

        return wrapper

    def is_enable(self):
        return self.role != DISABLED_ROLE

    def __reset_leader_timers(self):
        for timer_el in self.tpc_prepare_broadcast_timer.keys():
            if self.tpc_prepare_broadcast_timer[timer_el] is not None:
                self.tpc_prepare_broadcast_timer[timer_el].cancel()
        for timer_el in self.tpc_prepare_abort_timer.keys():
            if self.tpc_prepare_abort_timer[timer_el] is not None:
                self.tpc_prepare_abort_timer[timer_el].cancel()
        for timer_el in self.tpc_prepared_broadcast_timer.keys():
            if self.tpc_prepared_broadcast_timer[timer_el] is not None:
                self.tpc_prepared_broadcast_timer[timer_el].cancel()
        for timer_el in self.tpc_ack_broadcast_timer.keys():
            if self.tpc_ack_broadcast_timer[timer_el] is not None:
                self.tpc_ack_broadcast_timer[timer_el].cancel()
        self.tpc_prepare_broadcast_timer = {}
        self.tpc_prepare_abort_timer = {}
        self.tpc_prepared_broadcast_timer = {}
        self.tpc_ack_broadcast_timer = {}


    def __get_leader_index(self):
        return self.ballot_number.pid

    def __is_match_ballot_number(self, req_ballot_number):
        return (self.ballot_number.num == req_ballot_number.num) and (self.ballot_number.pid == req_ballot_number.pid)

    def __is_higher_ballot_number(self, req_ballot_number):
        if req_ballot_number.num > self.ballot_number.num:
            return True
        elif req_ballot_number.num == self.ballot_number.num and req_ballot_number.pid > self.ballot_number.pid:
            return True
        return False

    def __is_in_same_cluster(self, data_item_ind):
        if self.data_item_cluster_info[data_item_ind] == self.cluster_index:
            return True
        return False

    def __is_in_logged_accepted_requests(self, client_request_key):
        for cur_accepted_request_ind in range(len(self.logged_accept_requests)):
            cur_accepted_request_info = self.logged_accept_requests[cur_accepted_request_ind]
            cur_accepted_client_request_key = self.__generate_client_request_key_value(
                cur_accepted_request_info.accept_val)
            if client_request_key == cur_accepted_client_request_key:
                return True, cur_accepted_request_ind
        return False, -1

    def __update_clusters_leader(self, new_sender_ballot_number):
        sender_cluster_ind = new_sender_ballot_number.pid // self.clusters_cnt
        self.cluster_leaders_ind[sender_cluster_ind] = new_sender_ballot_number.pid

    def __generate_key_value(self, ballot_number, seq_number, client_request):
        key_tuple = (
            ballot_number.num, ballot_number.pid, seq_number, client_request.timestamp, client_request.client_id)
        return key_tuple

    def __generate_client_request_key_value(self, client_request):
        key_value = (client_request.client_id, client_request.timestamp)
        return key_value

    def __get_request_status(self, client_request):
        client_request_key = self.__generate_client_request_key_value(client_request)
        if (client_request_key, self.TPC_NONE) in self.requests_status.keys():
            return self.requests_status[(client_request_key, self.TPC_NONE)]
        elif (client_request_key, self.TPC_COMMIT) in self.requests_status.keys():
            return self.requests_status[(client_request_key, self.TPC_COMMIT)]
        elif (client_request_key, self.TPC_ABORT) in self.requests_status.keys():
            return self.requests_status[(client_request_key, self.TPC_ABORT)]
        elif (client_request_key, self.TPC_PREPARE) in self.requests_status.keys():
            return self.requests_status[(client_request_key, self.TPC_PREPARE)]
        else:
            return self.NO_STATUS

    def __get_request_status_with_tpc(self, client_request, tpc_phase):
        client_request_key = self.__generate_client_request_key_value(client_request)
        if (client_request_key, tpc_phase) not in self.requests_status.keys():
            return self.NO_STATUS
        else:
            return self.requests_status[(client_request_key, tpc_phase)]

    def __config_timer(self, timer_command):
        if timer_command == self.STOP_TIMER_COMMAND:
            if self.timer_started:
                self.timer_started = False
                self.timer.cancel()
                self.timer = None
        elif timer_command == self.RESET_TIMER_COMMAND:
            if self.timer_started:
                self.timer.cancel()
            self.timer_started = True
            self.timer = Timer(self.timer_timeout, self.__timeout_callback)
            self.timer.start()
        elif timer_command == self.START_TIMER_COMMAND:
            if not self.timer_started:
                self.timer_started = True
                self.timer = Timer(self.timer_timeout, self.__timeout_callback)
                self.timer.start()

    def __update_state(self, new_ballot_number=None, new_role=None, reset_logged_prepare=False,
                       new_prepare_ballot_number=None, vote_received=False, reset_votes=False, timer_command=None,
                       new_client_request=None, increase_seq_number=False, reset_seq_number=False, new_accept_log=None,
                       reset_waiting_requests=False, reset_leader_accept_log=False):
        if not self.__write_lock.locked():
            return
        if new_ballot_number is not None:
            self.ballot_number = new_ballot_number
        if new_role is not None:
            self.role = new_role
        if new_prepare_ballot_number is not None:
            self.logged_prepare_messages_ballot_number.append((new_prepare_ballot_number, time.time()))
        if timer_command is not None:
            self.__config_timer(timer_command)
        if new_client_request is not None:
            self.logged_client_requests.append(new_client_request)
        if new_accept_log is not None:
            self.leader_accept_logs += new_accept_log
        if reset_logged_prepare:
            self.logged_prepare_messages_ballot_number = []
        if reset_votes:
            self.votes_cnt = 1
        if vote_received:
            self.votes_cnt += 1
        if increase_seq_number:
            self.seq_number += 1
        if reset_seq_number:
            self.seq_number = 1
        if reset_waiting_requests:
            self.waiting_requests = set()
        if reset_leader_accept_log:
            self.leader_accept_logs = [req for req in self.logged_accept_requests]

    # done
    def __find_max_logged_ballot_number(self, cur_time):
        max_ballot_number = types_pb2.BallotNumber(num=0, pid=0)
        for logged_ballot_number_info in self.logged_prepare_messages_ballot_number:
            logged_ballot_number = logged_ballot_number_info[0]
            logged_ballot_number_time = logged_ballot_number_info[1]

            # if float(cur_time) - float(logged_ballot_number_time) > self.tp:
            #     continue

            if logged_ballot_number.num > max_ballot_number.num:
                max_ballot_number = logged_ballot_number
            elif logged_ballot_number.num == max_ballot_number.num and logged_ballot_number.pid > max_ballot_number.pid:
                max_ballot_number = logged_ballot_number
        return max_ballot_number

    # done
    def __timeout_callback(self):
        with self.__write_lock:
            #print(f"Timeout! Server={self.index + 1}")
            #self.complete_log.append(f"Timeout! Server={self.index + 1}")
            if self.role == FOLLOWER_ROLE:
                max_ballot_number = self.__find_max_logged_ballot_number(time.time())
                if self.__is_higher_ballot_number(max_ballot_number):
                    self.__change_to_follower_role(new_ballot_number=max_ballot_number,
                                                   timer_command=self.STOP_TIMER_COMMAND)
                else:
                    self.__change_to_candidate_role()

            elif self.role == INITIATED_ROLE:
                self.__change_to_candidate_role()

    # done
    def __update_logged_accept_requests(self, new_accept_log):
        self.logged_accept_requests.append(new_accept_log)
        client_request_key = self.__generate_client_request_key_value(new_accept_log.accept_val)
        self.requests_status[(client_request_key, new_accept_log.tpc_phase)] = self.ACCEPT_STATUS
        if self.role == LEADER_ROLE:
            self.leader_accept_requests_votes[(client_request_key, new_accept_log.tpc_phase)] = set()
            self.leader_accept_requests_votes[(client_request_key, new_accept_log.tpc_phase)].add(self.index)
        self.logged_accept_requests.sort(
            key=lambda x: [x.accept_num.num, x.accept_num.pid,
                           x.accept_seq])

    #
    def __unicast_message_non_blocking(self, message, server_ind):
        server_stub = self.all_server_stubs[server_ind]
        if message.tag == ACK_MESSAGE_TAG:
            server_stub.SendAcknowledgeResponse(message)
        elif message.tag == ACCEPTED_MESSAGE_TAG:
            server_stub.SendAcceptedMessage(message)
        elif message.tag == client_MESSAGE_TAG:
            server_stub.SendRequest(message)
        elif message.tag == TPC_PREPARE_TAG or message.tag == TPC_PREPARED_TAG or message.tag == TPC_COMMIT_TAG or message.tag == TPC_ABORT_TAG or message.tag == TPC_ACK_TAG:
            server_stub.SendTpcMessage(message)

    #
    def __broadcast_message_to_cluster_non_blocking(self, message, target_cluster_ind):
        start_ind = target_cluster_ind * self.clusters_size
        end_ind = (target_cluster_ind + 1) * self.clusters_size

        for server_ind in range(start_ind, end_ind):
            if server_ind == self.index:
                continue
            server_stub = self.all_server_stubs[server_ind]
            if message.tag == PREPARE_MESSAGE_TAG:
                server_stub.SendPrepareRequest(message)
            elif message.tag == ACCEPT_MESSAGE_TAG:
                server_stub.SendAcceptMessage(message)
            elif message.tag == COMMIT_MESSAGE_TAG:
                server_stub.SendCommitMessage(message)
            elif message.tag == NEW_VIEW_MESSAGE_TAG:
                server_stub.SendNewViewMessage(message)
            elif message.tag == TPC_PREPARE_TAG or message.tag == TPC_PREPARED_TAG or message.tag == TPC_COMMIT_TAG or message.tag == TPC_ABORT_TAG or message.tag == TPC_ACK_TAG:
                server_stub.SendTpcMessage(message)

    #
    def __unicast_to_client(self, message, client_port):
        futures = []
        with grpc.insecure_channel(f"localhost:{client_port}") as channel:
            client_stub = runner_api_pb2_grpc.RunnerServiceStub(channel)
            future = client_stub.SendRequestResult.future(message)
            futures.append(future)
            time.sleep(self.SEND_MESSAGE_DELAY)

    # done / Check
    def forward_logged_client_requests_to_leader(self):
        for client_request in self.logged_client_requests:
            if self.__get_request_status(client_request) == self.NO_STATUS:
                self.__unicast_message_non_blocking(client_request, self.__get_leader_index())
                client_request_key_value = self.__generate_client_request_key_value(client_request)
                if self.__is_read_only_request(client_request):
                    self.waiting_requests.add((client_request_key_value, self.TPC_NONE))
                elif self.__is_intra_shard_client_request(client_request):
                    self.waiting_requests.add((client_request_key_value, self.TPC_NONE))
                else:
                    self.waiting_requests.add((client_request_key_value, self.TPC_PREPARE))
        self.logged_client_requests = []

    #
    def __manage_new_view_accept_message(self, accept_log):
        self.__update_state(timer_command=self.RESET_TIMER_COMMAND)

        if self.__get_request_status_with_tpc(accept_log.accept_val, accept_log.tpc_phase) != self.EXEC_STATUS:
            client_request_key = self.__generate_client_request_key_value(accept_log.accept_val)
            self.waiting_requests.add((client_request_key, accept_log.tpc_phase))

        client_message_key_value = self.__generate_client_request_key_value(accept_log.accept_val)
        if (client_message_key_value, accept_log.tpc_phase) not in self.requests_status:
            self.requests_status[(client_message_key_value, accept_log.tpc_phase)] = self.ACCEPT_STATUS

        new_accepted_message = server_api_pb2.AcceptedMessage(tag=ACCEPTED_MESSAGE_TAG, b=accept_log.accept_num,
                                                              s=accept_log.accept_seq, tpc_phase=accept_log.tpc_phase,
                                                              m=accept_log.accept_val, n=self.index)

        self.__unicast_message_non_blocking(new_accepted_message, self.ballot_number.pid)

    # done
    def __accept_all_new_view_accept_log(self, new_view_accept_log):
        self.logged_accept_requests = new_view_accept_log
        for cur_new_accept_log in self.logged_accept_requests:
            self.__manage_new_view_accept_message(cur_new_accept_log)

    # done
    def __change_to_follower_role(self, new_ballot_number, timer_command, send_ack=True, new_view_accept_log=None):
        self.__reset_leader_timers()
        if len(self.logged_client_requests) > 0:
            timer_command = self.RESET_TIMER_COMMAND
        if new_view_accept_log is not None and len(new_view_accept_log) > 0:
            timer_command = self.RESET_TIMER_COMMAND
        self.__update_state(new_ballot_number=new_ballot_number, new_role=FOLLOWER_ROLE, reset_logged_prepare=True,
                            timer_command=timer_command, reset_votes=True, reset_waiting_requests=True)
        if new_view_accept_log is not None:
            self.__accept_all_new_view_accept_log(new_view_accept_log)
        elif send_ack:
            new_ack_message = server_api_pb2.AckMessage(tag=ACK_MESSAGE_TAG, b=new_ballot_number,
                                                        accept_sequence=self.logged_accept_requests)
            self.__unicast_message_non_blocking(new_ack_message, new_ballot_number.pid)
        self.forward_logged_client_requests_to_leader()

    # done
    def __change_to_candidate_role(self):
        self.__reset_leader_timers()
        new_ballot_number = types_pb2.BallotNumber(num=self.ballot_number.num + 1, pid=self.index)
        self.__update_state(new_ballot_number=new_ballot_number, new_role=CANDIDATE_ROLE, reset_logged_prepare=True,
                            reset_votes=True, timer_command=self.STOP_TIMER_COMMAND, reset_leader_accept_log=True)
        new_prepare_message = server_api_pb2.PrepareMessage(tag=PREPARE_MESSAGE_TAG, b=self.ballot_number)
        self.__broadcast_message_to_cluster_non_blocking(new_prepare_message, self.cluster_index)

    def __check_read_only_locks(self, client_request):
        client_transaction = client_request.transaction
        if self.data_item_cluster_info[client_transaction.sender_id] == self.cluster_index and \
                client_transaction.sender_id not in self.leader_locks:
            self.leader_locks[client_transaction.sender_id] = 0

        if client_transaction.sender_id in self.leader_locks and self.leader_locks[client_transaction.sender_id] != 0:
            return False

        return True

    def __check_leader_locks(self, client_request):
        client_transaction = client_request.transaction
        if self.data_item_cluster_info[client_transaction.sender_id] == self.cluster_index and \
                client_transaction.sender_id not in self.leader_locks:
            self.leader_locks[client_transaction.sender_id] = 0
        if self.data_item_cluster_info[client_transaction.receiver_id] == self.cluster_index and \
                client_transaction.receiver_id not in self.leader_locks:
            self.leader_locks[client_transaction.receiver_id] = 0

        if client_transaction.sender_id in self.leader_locks and self.leader_locks[client_transaction.sender_id] != 0:
            return False
        if client_transaction.receiver_id in self.leader_locks and self.leader_locks[
            client_transaction.receiver_id] != 0:
            return False

        return True

    def __get_client_request_lock(self, client_request):
        client_transaction = client_request.transaction

        if self.data_item_cluster_info[client_transaction.sender_id] == self.cluster_index:
            if client_transaction.sender_id not in self.leader_locks:
                self.leader_locks[client_transaction.sender_id] = 0
            self.leader_locks[client_transaction.sender_id] += 1
        if self.data_item_cluster_info[client_transaction.receiver_id] == self.cluster_index:
            if client_transaction.receiver_id not in self.leader_locks:
                self.leader_locks[client_transaction.receiver_id] = 0
            self.leader_locks[client_transaction.receiver_id] += 1

    def __release_client_request_lock(self, client_request):
        client_transaction = client_request.transaction
        if self.data_item_cluster_info[client_transaction.sender_id] == self.cluster_index:
            self.leader_locks[client_transaction.sender_id] -= 1
        if self.data_item_cluster_info[client_transaction.receiver_id] == self.cluster_index:
            self.leader_locks[client_transaction.receiver_id] -= 1

    def __is_sender_balance_sufficient(self, client_request):
        client_transaction = client_request.transaction
        if self.db[client_transaction.sender_id] < client_transaction.amount:
            return False
        return True

    def __manage_tpc_prepare_message_broadcast(self, new_tpc_prepare_message, target_cluster_ind):
        with self.__write_lock:
            client_request = new_tpc_prepare_message.m
            client_request_key_value = self.__generate_client_request_key_value(client_request)
            if self.role == LEADER_ROLE and client_request_key_value not in self.received_participant_leader_prepared.keys():
                if self.__get_request_status_with_tpc(client_request, self.TPC_ABORT) == self.NO_STATUS and \
                        self.__get_request_status_with_tpc(client_request, self.TPC_COMMIT) == self.NO_STATUS:
                    self.__broadcast_message_to_cluster_non_blocking(new_tpc_prepare_message, target_cluster_ind)
                    self.tpc_prepare_broadcast_timer[client_request_key_value] = Timer(self.tpc_prepare_broadcast_timeout,
                                                                                       self.__manage_tpc_prepare_message_broadcast,
                                                                                       args=(
                                                                                           new_tpc_prepare_message,
                                                                                           target_cluster_ind))
                    self.tpc_prepare_broadcast_timer[client_request_key_value].start()

    def __manage_tpc_prepare_message_abort(self, new_tpc_prepare_message):
        with self.__write_lock:
            client_request = new_tpc_prepare_message.m
            client_request_key_value = self.__generate_client_request_key_value(client_request)

            if client_request_key_value in self.tpc_prepare_broadcast_timer and \
                    self.tpc_prepare_broadcast_timer[client_request_key_value].is_alive():
                self.tpc_prepare_broadcast_timer[client_request_key_value].cancel()
                self.tpc_prepare_broadcast_timer[client_request_key_value] = None

            if self.role == LEADER_ROLE and self.__get_request_status_with_tpc(client_request, self.TPC_ABORT) == self.NO_STATUS and \
                    client_request_key_value not in self.received_participant_leader_prepared.keys():
                _, request_ind = self.__is_in_logged_accepted_requests(client_request_key_value)
                seq_num = self.logged_accept_requests[request_ind].accept_seq
                new_accept_message = server_api_pb2.AcceptMessage(tag=ACCEPT_MESSAGE_TAG, b=self.ballot_number,
                                                                  s=seq_num, tpc_phase=self.TPC_ABORT,
                                                                  m=client_request)
                self.requests_status[(client_request_key_value, self.TPC_ABORT)] = self.ACCEPT_STATUS
                self.leader_accept_requests_votes[(client_request_key_value, self.TPC_ABORT)] = set()
                self.leader_accept_requests_votes[(client_request_key_value, self.TPC_ABORT)].add(
                    self.index)
                self.__broadcast_message_to_cluster_non_blocking(new_accept_message, self.cluster_index)

    def __send_tpc_prepare_message_to_participant_cluster(self, client_request):
        client_request_key_value = self.__generate_client_request_key_value(client_request)
        new_tpc_prepare_message = server_api_pb2.TpcMessage(tag=TPC_PREPARE_TAG, b=self.ballot_number, m=client_request)
        target_cluster_ind = self.data_item_cluster_info[client_request.transaction.receiver_id]
        self.__unicast_message_non_blocking(new_tpc_prepare_message, self.cluster_leaders_ind[target_cluster_ind])
        self.tpc_prepare_broadcast_timer[client_request_key_value] = Timer(self.tpc_prepare_broadcast_timeout,
                                                                           self.__manage_tpc_prepare_message_broadcast,
                                                                           args=(
                                                                           new_tpc_prepare_message, target_cluster_ind))
        self.tpc_prepare_broadcast_timer[client_request_key_value].start()
        self.tpc_prepare_abort_timer[client_request_key_value] = Timer(self.tpc_prepare_abort_timeout,
                                                                           self.__manage_tpc_prepare_message_abort,
                                                                           args=(new_tpc_prepare_message,))
        self.tpc_prepare_abort_timer[client_request_key_value].start()

    def __coordinator_leader_accept_process(self, client_request):
        if not self.__check_leader_locks(client_request):
            print("")
            #self.__send_reply_message_to_client(self.ballot_number, client_request, self.SKIPPED_CODE)
            return
        if not self.__is_sender_balance_sufficient(client_request):
            print("")
            #self.__send_reply_message_to_client(self.ballot_number, client_request, self.SKIPPED_CODE)
            return

        self.__get_client_request_lock(client_request)
        tpc_phase = self.TPC_NONE if self.__is_intra_shard_client_request(client_request) else self.TPC_PREPARE
        new_seq_number = self.seq_number
        new_accept_log = server_api_pb2.AcceptInfo(accept_num=self.ballot_number, accept_seq=new_seq_number,
                                                   accept_val=client_request, tpc_phase=tpc_phase)
        self.__update_logged_accept_requests(new_accept_log)
        self.__update_state(increase_seq_number=True)
        if not self.__is_intra_shard_client_request(client_request):
            self.__send_tpc_prepare_message_to_participant_cluster(client_request)
        new_accept_message = server_api_pb2.AcceptMessage(tag=ACCEPT_MESSAGE_TAG, b=self.ballot_number,
                                                          s=new_seq_number, tpc_phase=tpc_phase, m=client_request)
        self.__broadcast_message_to_cluster_non_blocking(new_accept_message, self.cluster_index)

    def __participant_leader_accept_process(self, client_request):
        if self.__check_leader_locks(client_request):
            tpc_phase = self.TPC_PREPARE
        else:
            tpc_phase = self.TPC_ABORT

        if tpc_phase != self.TPC_ABORT:
            self.__get_client_request_lock(client_request)
        new_seq_number = self.seq_number
        new_accept_log = server_api_pb2.AcceptInfo(accept_num=self.ballot_number, accept_seq=new_seq_number,
                                                   accept_val=client_request, tpc_phase=tpc_phase)
        self.__update_logged_accept_requests(new_accept_log)
        self.__update_state(increase_seq_number=True)
        new_accept_message = server_api_pb2.AcceptMessage(tag=ACCEPT_MESSAGE_TAG, b=self.ballot_number,
                                                          s=new_seq_number, tpc_phase=tpc_phase, m=client_request)
        self.__broadcast_message_to_cluster_non_blocking(new_accept_message, self.cluster_index)

    def __is_read_only_request(self, client_request):
        if client_request.transaction.receiver_id == -1:
            return True
        return False

    def __read_only_accept_process(self, client_request):
        if self.__check_read_only_locks(client_request):
            self.__send_reply_message_to_client(self.ballot_number, client_request, self.SUCCESS_CODE)
        else:
            print("")
            #self.__send_reply_message_to_client(self.ballot_number, client_request, self.SKIPPED_CODE)

    def __leader_accept_process(self, client_request):
        client_transaction = client_request.transaction
        if self.__is_read_only_request(client_request):
            self.__read_only_accept_process(client_request)
        elif self.__is_in_same_cluster(client_transaction.sender_id) and self.__is_in_same_cluster(
                client_transaction.receiver_id):
            self.__coordinator_leader_accept_process(client_request)
        elif self.__is_in_same_cluster(client_transaction.sender_id):
            self.__coordinator_leader_accept_process(client_request)
        elif self.__is_in_same_cluster(client_transaction.receiver_id):
            self.__participant_leader_accept_process(client_request)

    #
    def __generate_no_op_request(self, seq_num):
        no_op_transaction = types_pb2.Transaction(sender_id=-1, receiver_id=-1, amount=0)
        no_op_request = types_pb2.ClientRequest(tag=client_MESSAGE_TAG, transaction=no_op_transaction,
                                                timestamp=str(time.time()), client_id=-1)
        return server_api_pb2.AcceptInfo(accept_num=self.ballot_number, accept_seq=seq_num, accept_val=no_op_request,
                                         tpc_phase=self.TPC_NONE)

    def get_new_view_message_lock(self, new_view_message_log):
        client_request = new_view_message_log.accept_val
        tpc_phase = new_view_message_log.tpc_phase
        if tpc_phase == self.TPC_NONE:
            if self.__get_request_status(client_request) != self.EXEC_STATUS:
                self.__get_client_request_lock(client_request)
        if tpc_phase == self.TPC_PREPARE or tpc_phase == self.TPC_PREPARED:
            self.__get_client_request_lock(client_request)
        if tpc_phase == self.TPC_COMMIT or tpc_phase == self.TPC_ABORT:
            if self.__get_request_status_with_tpc(client_request, tpc_phase) != self.EXEC_STATUS:
                self.__get_client_request_lock(client_request)

    #
    def __prepare_new_view_accept_log(self):
        new_view_accept_log = []
        temp_new_view_accept_log = []
        logged_tpc_required_client_request = []
        self.leader_accept_logs.sort(key=lambda x: [x.accept_num.num, x.accept_num.pid, x.accept_seq])
        log_flag = {}

        for accept_log_ind in range(len(self.leader_accept_logs) - 1, -1, -1):
            cur_accept_log = self.leader_accept_logs[accept_log_ind]
            cur_accept_log_key_val = self.__generate_client_request_key_value(cur_accept_log.accept_val)
            cur_accept_log_tpc_phase = cur_accept_log.tpc_phase
            if cur_accept_log_key_val not in log_flag.keys():
                if (cur_accept_log_key_val, cur_accept_log_tpc_phase) not in self.requests_status:
                    self.requests_status[(cur_accept_log_key_val, cur_accept_log_tpc_phase)] = self.ACCEPT_STATUS
                new_accept_log = server_api_pb2.AcceptInfo(accept_num=self.ballot_number,
                                                           accept_seq=cur_accept_log.accept_seq,
                                                           accept_val=cur_accept_log.accept_val,
                                                           tpc_phase=cur_accept_log_tpc_phase)
                temp_new_view_accept_log.append(new_accept_log)
                log_flag[cur_accept_log_key_val] = (cur_accept_log_tpc_phase, len(temp_new_view_accept_log) - 1)
            else:
                logged_tpc = log_flag[cur_accept_log_key_val][0]
                logged_ind = log_flag[cur_accept_log_key_val][1]

                if cur_accept_log_tpc_phase == self.TPC_PREPARED and logged_tpc == self.TPC_PREPARE:
                    temp_new_view_accept_log[logged_ind].tpc_phase = self.TPC_PREPARED
                    if (cur_accept_log_key_val, self.TPC_PREPARED) not in self.requests_status:
                        self.requests_status[(cur_accept_log_key_val, self.TPC_PREPARED)] = self.ACCEPT_STATUS
                if cur_accept_log_tpc_phase == self.TPC_COMMIT or cur_accept_log_tpc_phase == self.TPC_ABORT:
                    temp_new_view_accept_log[logged_ind].tpc_phase = cur_accept_log_tpc_phase
                    if (cur_accept_log_key_val, cur_accept_log_tpc_phase) not in self.requests_status:
                        self.requests_status[(cur_accept_log_key_val, cur_accept_log_tpc_phase)] = self.ACCEPT_STATUS

        temp_new_view_accept_log.reverse()
        for log_index in range(len(temp_new_view_accept_log)):
            while temp_new_view_accept_log[log_index].accept_seq != self.seq_number:
                new_no_op_accept_log = self.__generate_no_op_request(self.seq_number)
                new_view_accept_log.append(new_no_op_accept_log)
                self.seq_number += 1

            client_request = temp_new_view_accept_log[log_index].accept_val

            if temp_new_view_accept_log[log_index].tpc_phase == self.TPC_PREPARE and \
                    self.__is_coordinator_cluster_leader(client_request):
                logged_tpc_required_client_request.append(client_request)

            new_view_accept_log.append(temp_new_view_accept_log[log_index])
            self.get_new_view_message_lock(temp_new_view_accept_log[log_index])

            self.seq_number += 1

        return new_view_accept_log, logged_tpc_required_client_request

    def __manage_logged_tpc_messages(self, logged_tpc_required_client_request):
        for client_request in logged_tpc_required_client_request:
            self.__send_tpc_prepare_message_to_participant_cluster(client_request)

    # done
    def __change_to_leader_role(self):
        self.__reset_leader_timers()
        self.__update_state(new_role=LEADER_ROLE, timer_command=self.STOP_TIMER_COMMAND, reset_seq_number=True,
                            reset_votes=True, reset_waiting_requests=True)

        print(f"Server {self.index + 1} is our new LEADER!")
        self.complete_log.append(f"Server {self.index + 1} is our new LEADER!")
        self.leader_locks = {}
        self.received_tpc_ack = {}
        self.received_participant_leader_prepared = {}
        self.leader_accept_requests_votes = {}

        self.logged_accept_requests, logged_tpc_required_client_request = self.__prepare_new_view_accept_log()

        for accept_log in self.logged_accept_requests:
            client_request_key_value = self.__generate_client_request_key_value(accept_log.accept_val)
            tpc_phase = accept_log.tpc_phase
            self.leader_accept_requests_votes[(client_request_key_value, tpc_phase)] = set()
            self.leader_accept_requests_votes[(client_request_key_value, tpc_phase)].add(self.index)

        #print("LEADER VOTES", self.leader_accept_requests_votes)

        new_view_message = server_api_pb2.NewViewMessage(tag=NEW_VIEW_MESSAGE_TAG, b=self.ballot_number,
                                                         accept_log=self.logged_accept_requests)
        self.__broadcast_message_to_cluster_non_blocking(new_view_message, self.cluster_index)
        self.__manage_logged_tpc_messages(logged_tpc_required_client_request)

        #print(f"Leader = {self.index}, Locks = {self.leader_locks}")

        for client_request in self.logged_client_requests:
            if self.__get_request_status(client_request) == self.NO_STATUS:
                self.__leader_accept_process(client_request)
        self.logged_client_requests = []

    # done
    @requires_enable_server
    def process_new_prepare_message(self, new_prepare_ballot_number):
        with self.__write_lock:
            if self.role == FOLLOWER_ROLE:
                self.__update_state(new_prepare_ballot_number=new_prepare_ballot_number)
            if self.role == INITIATED_ROLE or self.role == CANDIDATE_ROLE or self.role == LEADER_ROLE:
                if self.__is_higher_ballot_number(new_prepare_ballot_number):
                    self.__change_to_follower_role(new_ballot_number=new_prepare_ballot_number,
                                                   timer_command=self.STOP_TIMER_COMMAND)

    # done
    @requires_enable_server
    def process_new_ack_message(self, ack_ballot_number, accept_log):
        with self.__write_lock:
            if self.role == CANDIDATE_ROLE and self.__is_match_ballot_number(ack_ballot_number):
                self.__update_state(vote_received=True, new_accept_log=accept_log)
                if self.votes_cnt >= self.f_value + 1 and self.role != LEADER_ROLE:
                    self.__change_to_leader_role()

    ###done
    def __manage_valid_accept_message(self, new_ballot_number, seq_num, client_request, tpc_phase, send_accepted=True):
        if self.role == FOLLOWER_ROLE:
            self.__update_state(timer_command=self.RESET_TIMER_COMMAND)
        else:
            self.__change_to_follower_role(new_ballot_number, self.RESET_TIMER_COMMAND, send_ack=False)

        if tpc_phase == self.TPC_PREPARE:
            if self.__get_request_status_with_tpc(client_request, self.TPC_ABORT) != self.NO_STATUS or \
                    self.__get_request_status_with_tpc(client_request, self.TPC_COMMIT) != self.NO_STATUS:
                return

        if self.__get_request_status_with_tpc(client_request, tpc_phase) != self.EXEC_STATUS:
            client_request_key = self.__generate_client_request_key_value(client_request)
            self.waiting_requests.add((client_request_key, tpc_phase))

        if tpc_phase == self.TPC_ABORT and self.__get_request_status_with_tpc(client_request,
                                                                              self.TPC_PREPARE) == self.NO_STATUS:
            if self.__get_request_status_with_tpc(client_request, tpc_phase) == self.NO_STATUS:
                new_accept_log = server_api_pb2.AcceptInfo(accept_num=new_ballot_number, accept_seq=seq_num,
                                                           accept_val=client_request, tpc_phase=tpc_phase)
                self.__update_logged_accept_requests(new_accept_log)

        elif tpc_phase == self.TPC_COMMIT and self.__get_request_status_with_tpc(client_request,
                                                                                 self.TPC_PREPARE) == self.NO_STATUS:
            if self.__get_request_status_with_tpc(client_request, tpc_phase) == self.NO_STATUS:
                new_accept_log = server_api_pb2.AcceptInfo(accept_num=new_ballot_number, accept_seq=seq_num,
                                                           accept_val=client_request, tpc_phase=tpc_phase)
                self.__update_logged_accept_requests(new_accept_log)

        elif tpc_phase == self.TPC_ABORT or tpc_phase == self.TPC_COMMIT:
            if self.__get_request_status_with_tpc(client_request, tpc_phase) == self.NO_STATUS:
                client_request_key = self.__generate_client_request_key_value(client_request)
                self.requests_status[(client_request_key, tpc_phase)] = self.ACCEPT_STATUS

        if tpc_phase == self.TPC_NONE or tpc_phase == self.TPC_PREPARE:
            if self.__get_request_status_with_tpc(client_request, tpc_phase) == self.NO_STATUS:
                new_accept_log = server_api_pb2.AcceptInfo(accept_num=new_ballot_number, accept_seq=seq_num,
                                                           accept_val=client_request, tpc_phase=tpc_phase)
                self.__update_logged_accept_requests(new_accept_log)

        if send_accepted:
            new_accepted_message = server_api_pb2.AcceptedMessage(tag=ACCEPTED_MESSAGE_TAG, b=new_ballot_number,
                                                                  s=seq_num, tpc_phase=tpc_phase,
                                                                  m=client_request, n=self.index)

            self.__unicast_message_non_blocking(new_accepted_message, new_ballot_number.pid)

    # done
    @requires_enable_server
    def process_new_accept_message(self, ballot_number, seq_num, client_request, tpc_phase):
        with self.__write_lock:
            if self.role == FOLLOWER_ROLE and self.__is_match_ballot_number(ballot_number):
                self.__manage_valid_accept_message(new_ballot_number=ballot_number,
                                                   seq_num=seq_num, client_request=client_request, tpc_phase=tpc_phase)
            elif self.role != FOLLOWER_ROLE:
                if self.__is_higher_ballot_number(ballot_number) or self.__is_match_ballot_number(ballot_number):
                    self.__manage_valid_accept_message(new_ballot_number=ballot_number,
                                                       seq_num=seq_num, client_request=client_request,
                                                       tpc_phase=tpc_phase)

    def __is_intra_shard_client_request(self, client_request):
        client_transaction = client_request.transaction
        if self.data_item_cluster_info[client_transaction.sender_id] == self.cluster_index and \
                self.data_item_cluster_info[client_transaction.receiver_id] == self.cluster_index:
            return True
        return False

    def __does_request_have_executed_phase(self, client_request):
        if self.__get_request_status_with_tpc(client_request, self.TPC_NONE) == self.EXEC_STATUS:
            return True
        if self.__get_request_status_with_tpc(client_request, self.TPC_PREPARE) == self.EXEC_STATUS:
            return True
        if self.__get_request_status_with_tpc(client_request, self.TPC_PREPARED) == self.EXEC_STATUS:
            return True
        if self.__get_request_status_with_tpc(client_request, self.TPC_ABORT) == self.EXEC_STATUS:
            return True
        if self.__get_request_status_with_tpc(client_request, self.TPC_COMMIT) == self.EXEC_STATUS:
            return True
        return False
    # done
    @requires_enable_server
    def process_client_request(self, tag, transaction, timestamp, client_id):
        client_request = types_pb2.ClientRequest(tag=tag, transaction=transaction, timestamp=timestamp,
                                                 client_id=client_id)
        with self.__write_lock:
            if self.role == FOLLOWER_ROLE:
                self.__unicast_message_non_blocking(client_request, self.__get_leader_index())
                if not self.__does_request_have_executed_phase(client_request):
                    self.__update_state(timer_command=self.START_TIMER_COMMAND)
            elif self.role == INITIATED_ROLE:
                if self.__get_request_status(client_request) == self.NO_STATUS:
                    self.__update_state(new_client_request=client_request, timer_command=self.START_TIMER_COMMAND)
            elif self.role == CANDIDATE_ROLE:
                if self.__get_request_status(client_request) == self.NO_STATUS:
                    self.__update_state(new_client_request=client_request)
            elif self.role == LEADER_ROLE:
                if self.__get_request_status(client_request) == self.NO_STATUS:
                    self.__leader_accept_process(client_request)

    #
    def __execute_transaction(self, transaction):
        sender_id = transaction.sender_id
        receiver_id = transaction.receiver_id
        amount = transaction.amount

        if sender_id == self.NO_OP_ID:
            return self.SUCCESS_CODE

        if self.__is_in_same_cluster(sender_id):
            prev_val = self.db[sender_id]
            self.db[sender_id] -= amount
            self.wal[sender_id] = [prev_val, self.db[sender_id]]
        if self.__is_in_same_cluster(receiver_id):
            prev_val = self.db[receiver_id]
            self.db[receiver_id] += amount
            self.wal[receiver_id] = [prev_val, self.db[receiver_id]]


        return self.SUCCESS_CODE

    def __abort_transaction(self, transaction):
        sender_id = transaction.sender_id
        receiver_id = transaction.receiver_id
        amount = transaction.amount

        if self.__is_in_same_cluster(sender_id):
            self.db[sender_id] += amount
        if self.__is_in_same_cluster(receiver_id):
            self.db[receiver_id] -= amount

    # done
    def __send_reply_message_to_client(self, ballot_number, client_request, result_code):
        if client_request.client_id != self.NO_OP_ID:
            reply_message = runner_api_pb2.ServerResponse(tag=REPLY_MESSAGE_TAG, b=ballot_number,
                                                          timestamp=client_request.timestamp,
                                                          transaction=client_request.transaction,
                                                          result_code=result_code)
            self.__unicast_to_client(reply_message, self.all_client_ports[client_request.client_id])

    # done
    def __client_execute_request_update(self, client_request, tpc_phase):
        client_request_key = self.__generate_client_request_key_value(client_request)
        if (client_request_key, tpc_phase) in self.waiting_requests:
            self.waiting_requests.remove((client_request_key, tpc_phase))

        if tpc_phase == self.TPC_PREPARE:
            if (client_request_key, self.TPC_PREPARE) in self.waiting_requests:
                self.waiting_requests.remove((client_request_key, self.TPC_PREPARE))
        if tpc_phase == self.TPC_PREPARED:
            if (client_request_key, self.TPC_PREPARE) in self.waiting_requests:
                self.waiting_requests.remove((client_request_key, self.TPC_PREPARE))
        if tpc_phase == self.TPC_ABORT or tpc_phase == self.TPC_COMMIT:
            if (client_request_key, self.TPC_PREPARE) in self.waiting_requests:
                self.waiting_requests.remove((client_request_key, self.TPC_PREPARE))
            if (client_request_key, self.TPC_PREPARED) in self.waiting_requests:
                self.waiting_requests.remove((client_request_key, self.TPC_PREPARED))

        if len(self.waiting_requests) > 0:
            self.__update_state(timer_command=self.RESET_TIMER_COMMAND)
        else:
            self.__update_state(timer_command=self.STOP_TIMER_COMMAND)

    def __is_request_executed(self, client_request_key, tpc_phase):
        if tpc_phase == self.TPC_NONE:
            if self.requests_status[(client_request_key, tpc_phase)] == self.EXEC_STATUS:
                return True
        else:
            if (client_request_key, self.TPC_PREPARE) in self.requests_status.keys():
                if self.requests_status[(client_request_key, self.TPC_PREPARE)] == self.EXEC_STATUS:
                    return True
            if (client_request_key, self.TPC_PREPARED) in self.requests_status.keys():
                if self.requests_status[(client_request_key, self.TPC_PREPARED)] == self.EXEC_STATUS:
                    return True
            if (client_request_key, self.TPC_COMMIT) in self.requests_status.keys():
                if self.requests_status[(client_request_key, self.TPC_COMMIT)] == self.EXEC_STATUS:
                    return True
            if (client_request_key, self.TPC_ABORT) in self.requests_status.keys():
                if self.requests_status[(client_request_key, self.TPC_ABORT)] == self.EXEC_STATUS:
                    return True
            if (client_request_key, self.TPC_NONE) in self.requests_status.keys():
                if self.requests_status[(client_request_key, self.TPC_NONE)] == self.EXEC_STATUS:
                    return True
        return False

    def __delete_wal(self, client_request):
        sender_id = client_request.transaction.sender_id
        receiver_id = client_request.transaction.receiver_id

        if self.__is_in_same_cluster(sender_id):
            self.wal[sender_id] = []
        if self.__is_in_same_cluster(receiver_id):
            self.wal[receiver_id] = []

    ##done
    def __execute_request(self, request_ind):
        if request_ind >= len(self.logged_accept_requests):
            return
        ballot_number = self.logged_accept_requests[request_ind].accept_num
        seq_num = self.logged_accept_requests[request_ind].accept_seq
        client_request = self.logged_accept_requests[request_ind].accept_val
        tpc_phase = self.logged_accept_requests[request_ind].tpc_phase
        client_request_key_value = self.__generate_client_request_key_value(client_request)

        #print(f"Server = {self.index}, here0")
        if self.__get_request_status_with_tpc(client_request, tpc_phase) != self.COMMIT_STATUS and \
                self.__get_request_status_with_tpc(client_request, tpc_phase) != self.EXEC_STATUS:
            return
        if request_ind == 0 and seq_num > 1:
            return
        if request_ind > 0:
            prev_request = self.logged_accept_requests[request_ind - 1]
            prev_request_key = self.__generate_client_request_key_value(prev_request.accept_val)

            if not self.__is_request_executed(prev_request_key, prev_request.tpc_phase):
                return
            elif seq_num != prev_request.accept_seq + 1:
                return
        #print(f"Server = {self.index}, here1")
        if self.requests_status[(client_request_key_value, tpc_phase)] == self.COMMIT_STATUS:
            #print(f"Server = {self.index}, here2")
            if tpc_phase == self.TPC_NONE:
                #print(f"Server {self.index + 1} executed Seq={request_ind}, tpc={tpc_phase}")
                result_code = self.__execute_transaction(client_request.transaction)
                self.__delete_wal(client_request)
                self.logged_request_results[client_request_key_value] = result_code
                self.requests_status[(client_request_key_value, tpc_phase)] = self.EXEC_STATUS
                if self.role == LEADER_ROLE:
                    self.__release_client_request_lock(client_request)
                    self.__send_reply_message_to_client(ballot_number, client_request, result_code)
                else:
                    self.__client_execute_request_update(client_request, tpc_phase)

            elif (tpc_phase == self.TPC_PREPARE or tpc_phase == self.TPC_PREPARED) and \
                    client_request_key_value not in self.logged_request_results:
                #print(f"Server {self.index + 1} executed Seq={request_ind}, tpc={tpc_phase}")
                result_code = self.__execute_transaction(client_request.transaction)
                self.logged_request_results[client_request_key_value] = result_code
                self.requests_status[(client_request_key_value, tpc_phase)] = self.EXEC_STATUS
                if self.role != LEADER_ROLE:
                    self.__client_execute_request_update(client_request, tpc_phase)

            elif tpc_phase == self.TPC_COMMIT:
                #print(f"Server {self.index + 1} executed Seq={request_ind}, tpc={tpc_phase}")
                if client_request_key_value not in self.logged_request_results:
                    result_code = self.__execute_transaction(client_request.transaction)
                    self.logged_request_results[client_request_key_value] = result_code
                self.__delete_wal(client_request)
                self.requests_status[(client_request_key_value, tpc_phase)] = self.EXEC_STATUS
                if self.role == LEADER_ROLE:
                    self.__release_client_request_lock(client_request)
                    self.__send_reply_message_to_client(ballot_number, client_request, self.SUCCESS_CODE)
                else:
                    self.__client_execute_request_update(client_request, tpc_phase)


            elif tpc_phase == self.TPC_ABORT:
                #print(f"Server {self.index + 1} executed Seq={request_ind}, tpc={tpc_phase}")
                if client_request_key_value in self.logged_request_results:
                    if self.logged_request_results[client_request_key_value] != self.ABORT_CODE:
                        self.__abort_transaction(client_request.transaction)
                        self.logged_request_results[client_request_key_value] = self.ABORT_CODE
                self.__delete_wal(client_request)
                self.requests_status[(client_request_key_value, tpc_phase)] = self.EXEC_STATUS
                if self.role == LEADER_ROLE:
                    self.__release_client_request_lock(client_request)
                    self.__send_reply_message_to_client(ballot_number, client_request, self.ABORT_CODE)
                else:
                    self.__client_execute_request_update(client_request, tpc_phase)

        if self.requests_status[(client_request_key_value, tpc_phase)] == self.EXEC_STATUS and \
                request_ind + 1 < len(self.logged_accept_requests):
            self.__execute_request(request_ind + 1)

    def __process_leader_commit(self, client_request, seq_num, client_request_key, tpc_phase):
        if self.requests_status[(client_request_key, tpc_phase)] == self.ACCEPT_STATUS:
            self.requests_status[(client_request_key, tpc_phase)] = self.COMMIT_STATUS
            result, request_seq_num = self.__is_in_logged_accepted_requests(client_request_key)
            if tpc_phase == self.TPC_COMMIT or tpc_phase == self.TPC_ABORT:
                self.logged_accept_requests[request_seq_num].tpc_phase = tpc_phase
            elif tpc_phase == self.TPC_PREPARE:
                if self.logged_accept_requests[request_seq_num].tpc_phase == self.TPC_COMMIT or \
                        self.logged_accept_requests[request_seq_num].tpc_phase == self.TPC_ABORT:
                    return
            self.__execute_request(request_seq_num)

        elif self.requests_status[(client_request_key, tpc_phase)] == self.EXEC_STATUS:
            result, request_seq_num = self.__is_in_logged_accepted_requests(client_request_key)
            self.__execute_request(request_seq_num + 1)

        new_commit_message = server_api_pb2.CommitMessage(tag=COMMIT_MESSAGE_TAG, b=self.ballot_number,
                                                          s=seq_num, tpc_phase=tpc_phase, m=client_request)
        self.__broadcast_message_to_cluster_non_blocking(new_commit_message, self.cluster_index)

    def __is_coordinator_cluster_leader(self, client_request):
        client_transaction = client_request.transaction
        if self.data_item_cluster_info[client_transaction.sender_id] == self.cluster_index and \
                self.data_item_cluster_info[client_transaction.receiver_id] != self.cluster_index:
            return True
        return False

    def __is_participant_cluster_leader(self, client_request):
        client_transaction = client_request.transaction
        if self.data_item_cluster_info[client_transaction.sender_id] != self.cluster_index and \
                self.data_item_cluster_info[client_transaction.receiver_id] == self.cluster_index:
            return True
        return False

    def __manage_tpc_prepared_message_broadcast(self, new_tpc_prepared_message, target_cluster_ind):
        with self.__write_lock:
            client_request = new_tpc_prepared_message.m
            client_request_key_value = self.__generate_client_request_key_value(client_request)
            if self.role == LEADER_ROLE:
                if self.__get_request_status_with_tpc(client_request, self.TPC_ABORT) == self.NO_STATUS and \
                        self.__get_request_status_with_tpc(client_request, self.TPC_COMMIT) == self.NO_STATUS:
                    self.__broadcast_message_to_cluster_non_blocking(new_tpc_prepared_message, target_cluster_ind)
                    self.tpc_prepared_broadcast_timer[client_request_key_value] = Timer(self.tpc_prepared_broadcast_timeout,
                                                                                       self.__manage_tpc_prepared_message_broadcast,
                                                                                       args=(
                                                                                           new_tpc_prepared_message,
                                                                                           target_cluster_ind))
                    self.tpc_prepared_broadcast_timer[client_request_key_value].start()

    def __send_tpc_prepared_message_to_coordinator_cluster(self, client_request):
        new_tpc_prepared_message = server_api_pb2.TpcMessage(tag=TPC_PREPARED_TAG, b=self.ballot_number,
                                                             m=client_request)
        target_cluster_ind = self.data_item_cluster_info[client_request.transaction.sender_id]
        self.__unicast_message_non_blocking(new_tpc_prepared_message, self.cluster_leaders_ind[target_cluster_ind])
        client_request_key_value = self.__generate_client_request_key_value(client_request)
        self.tpc_prepared_broadcast_timer[client_request_key_value] = Timer(self.tpc_prepared_broadcast_timeout,
                                                                           self.__manage_tpc_prepared_message_broadcast,
                                                                           args=(
                                                                               new_tpc_prepared_message,
                                                                               target_cluster_ind))
        self.tpc_prepared_broadcast_timer[client_request_key_value].start()


    def __send_tpc_abort_message_to_coordinator_cluster(self, client_request):
        new_tpc_abort_message = server_api_pb2.TpcMessage(tag=TPC_ABORT_TAG, b=self.ballot_number,
                                                          m=client_request)
        target_cluster_ind = self.data_item_cluster_info[client_request.transaction.sender_id]
        self.__unicast_message_non_blocking(new_tpc_abort_message, self.cluster_leaders_ind[target_cluster_ind])

    def __manage_tpc_abort_message_broadcast(self, new_tpc_abort_message, target_cluster_ind):
        with self.__write_lock:
            client_request = new_tpc_abort_message.m
            client_request_key_value = self.__generate_client_request_key_value(client_request)
            if self.role == LEADER_ROLE and client_request_key_value not in self.received_tpc_ack:
                self.__broadcast_message_to_cluster_non_blocking(new_tpc_abort_message, target_cluster_ind)
                self.tpc_ack_broadcast_timer[client_request_key_value] = Timer(self.tpc_ack_broadcast_timeout,
                                                                               self.__manage_tpc_commit_message_broadcast,
                                                                               args=(
                                                                                   new_tpc_abort_message,
                                                                                   target_cluster_ind))
                self.tpc_ack_broadcast_timer[client_request_key_value].start()

    def __send_tpc_abort_message_to_participant_cluster(self, client_request):
        new_tpc_abort_message = server_api_pb2.TpcMessage(tag=TPC_ABORT_TAG, b=self.ballot_number,
                                                          m=client_request)
        target_cluster_ind = self.data_item_cluster_info[client_request.transaction.receiver_id]
        self.__unicast_message_non_blocking(new_tpc_abort_message, self.cluster_leaders_ind[target_cluster_ind])
        client_request_key_value = self.__generate_client_request_key_value(client_request)
        self.tpc_ack_broadcast_timer[client_request_key_value] = Timer(self.tpc_ack_broadcast_timeout,
                                                                       self.__manage_tpc_abort_message_broadcast,
                                                                       args=(
                                                                           new_tpc_abort_message,
                                                                           target_cluster_ind))
        self.tpc_ack_broadcast_timer[client_request_key_value].start()

    def __send_tpc_ack_message_to_coordinator_cluster(self, client_request):
        new_tpc_ack_message = server_api_pb2.TpcMessage(tag=TPC_ACK_TAG, b=self.ballot_number,
                                                          m=client_request)
        target_cluster_ind = self.data_item_cluster_info[client_request.transaction.sender_id]
        self.__unicast_message_non_blocking(new_tpc_ack_message, self.cluster_leaders_ind[target_cluster_ind])

    # done
    @requires_enable_server
    def process_new_accepted_message(self, ballot_number, seq_num, client_request, acceptor_node_index, tpc_phase):
        with self.__write_lock:
            if (self.role != LEADER_ROLE) or (not self.__is_match_ballot_number(ballot_number)):
                return
            client_request_key = self.__generate_client_request_key_value(client_request)
            if (client_request_key, tpc_phase) not in self.leader_accept_requests_votes.keys():
                self.leader_accept_requests_votes[(client_request_key, tpc_phase)] = set()
            self.leader_accept_requests_votes[(client_request_key, tpc_phase)].add(acceptor_node_index)
            #print("Votes so far", self.leader_accept_requests_votes[(client_request_key, tpc_phase)])
            if len(self.leader_accept_requests_votes[(client_request_key, tpc_phase)]) == self.f_value + 1:
                #print(f"Server={self.index + 1}:<{ballot_number.num} , {ballot_number.pid}>, {seq_num}, {client_request.timestamp}, TPC={tpc_phase} has been committed!")
                #self.complete_log.append(
                    #f"Server={self.index + 1}:<{ballot_number.num} , {ballot_number.pid}>, {seq_num}, {client_request.timestamp}, TPC={tpc_phase} has been committed!")

                self.__process_leader_commit(client_request, seq_num, client_request_key, tpc_phase)
                if self.__is_participant_cluster_leader(client_request):
                    if tpc_phase == self.TPC_PREPARE:
                        self.__send_tpc_prepared_message_to_coordinator_cluster(client_request)
                    elif tpc_phase == self.TPC_ABORT:
                        self.__send_tpc_abort_message_to_coordinator_cluster(client_request)
                    elif tpc_phase == self.TPC_COMMIT:
                        self.__send_tpc_ack_message_to_coordinator_cluster(client_request)
                elif self.__is_coordinator_cluster_leader(client_request):
                    if tpc_phase == self.TPC_PREPARE:
                        if client_request_key in self.received_participant_leader_prepared:
                            self.__manage_tpc_coordinator_commit_phase(client_request, client_request_key)
                    if tpc_phase == self.TPC_ABORT:
                        if client_request_key not in self.received_tpc_ack:
                            self.__send_tpc_abort_message_to_participant_cluster(client_request)
                    if tpc_phase == self.TPC_COMMIT:
                        self.__send_tpc_commit_message_to_participant_cluster(client_request)

    # done
    @requires_enable_server
    def process_new_commit_message(self, ballot_number, seq_num, client_request, tpc_phase):
        with self.__write_lock:
            if self.role != FOLLOWER_ROLE or not self.__is_match_ballot_number(ballot_number):
                return
            client_request_key = self.__generate_client_request_key_value(client_request)
            if self.__get_request_status_with_tpc(client_request, tpc_phase) == self.NO_STATUS:
                self.__manage_valid_accept_message(new_ballot_number=ballot_number,
                                                   seq_num=seq_num, client_request=client_request, send_accepted=False)
            if self.requests_status[(client_request_key, tpc_phase)] == self.ACCEPT_STATUS:
                self.requests_status[(client_request_key, tpc_phase)] = self.COMMIT_STATUS
                self.complete_log.append(f"Server={self.index + 1} Commited the Seq={seq_num}, TPC={tpc_phase})")
                if (ballot_number.num, ballot_number.pid) in self.received_ballot_number_new_view.keys():
                    self.complete_log.append(f"Server={self.index + 1} Executed the Seq={seq_num})")
                    result, request_ind = self.__is_in_logged_accepted_requests(client_request_key)
                    if tpc_phase == self.TPC_COMMIT or tpc_phase == self.TPC_ABORT:
                        self.logged_accept_requests[request_ind].tpc_phase = tpc_phase
                    elif tpc_phase == self.TPC_PREPARE:
                        if self.logged_accept_requests[request_ind].tpc_phase == self.TPC_COMMIT or \
                                self.logged_accept_requests[request_ind].tpc_phase == self.TPC_ABORT:
                            return
                    self.__execute_request(request_ind)

    @requires_enable_server
    def process_new_view_message(self, ballot_number, new_accept_log):
        if self.__is_match_ballot_number(ballot_number) or self.__is_higher_ballot_number(ballot_number):
            self.received_ballot_number_new_view[(ballot_number.num, ballot_number.pid)] = True
            self.__change_to_follower_role(ballot_number, self.STOP_TIMER_COMMAND, send_ack=False,
                                           new_view_accept_log=new_accept_log)

    @requires_enable_server
    def process_new_tpc_prepare_message(self, tpc_prepare_message):
        with self.__write_lock:
            client_request = tpc_prepare_message.m
            self.__update_clusters_leader(tpc_prepare_message.b)
            if self.role == FOLLOWER_ROLE:
                self.__unicast_message_non_blocking(tpc_prepare_message, self.__get_leader_index())
                if not self.__does_request_have_executed_phase(client_request):
                    self.__update_state(timer_command=self.START_TIMER_COMMAND)
            elif self.role == INITIATED_ROLE:
                if self.__get_request_status(client_request) == self.NO_STATUS:
                    self.__update_state(new_client_request=client_request, timer_command=self.START_TIMER_COMMAND)
            elif self.role == CANDIDATE_ROLE:
                if self.__get_request_status(client_request) == self.NO_STATUS:
                    self.__update_state(new_client_request=client_request)
            elif self.role == LEADER_ROLE:
                if self.__get_request_status(client_request) == self.NO_STATUS:
                    self.__leader_accept_process(client_request)
                elif self.__get_request_status_with_tpc(client_request, self.TPC_PREPARE) == self.COMMIT_STATUS:
                    self.__send_tpc_prepared_message_to_coordinator_cluster(client_request)

    def __manage_tpc_commit_message_broadcast(self, new_tpc_commit_message, target_cluster_ind):
        with self.__write_lock:
            client_request = new_tpc_commit_message.m
            client_request_key_value = self.__generate_client_request_key_value(client_request)
            if self.role == LEADER_ROLE and client_request_key_value not in self.received_tpc_ack:
                self.__broadcast_message_to_cluster_non_blocking(new_tpc_commit_message, target_cluster_ind)
                self.tpc_ack_broadcast_timer[client_request_key_value] = Timer(self.tpc_ack_broadcast_timeout,
                                                                               self.__manage_tpc_commit_message_broadcast,
                                                                               args=(
                                                                                   new_tpc_commit_message,
                                                                                   target_cluster_ind))
                self.tpc_ack_broadcast_timer[client_request_key_value].start()

    def __send_tpc_commit_message_to_participant_cluster(self, client_request):
        new_tpc_commit_message = server_api_pb2.TpcMessage(tag=TPC_COMMIT_TAG, b=self.ballot_number,
                                                           m=client_request)
        target_cluster_ind = self.data_item_cluster_info[client_request.transaction.receiver_id]
        self.__unicast_message_non_blocking(new_tpc_commit_message, self.cluster_leaders_ind[target_cluster_ind])
        client_request_key_value = self.__generate_client_request_key_value(client_request)
        self.tpc_ack_broadcast_timer[client_request_key_value] = Timer(self.tpc_ack_broadcast_timeout,
                                                                            self.__manage_tpc_commit_message_broadcast,
                                                                            args=(
                                                                                new_tpc_commit_message,
                                                                                target_cluster_ind))
        self.tpc_ack_broadcast_timer[client_request_key_value].start()

    def __manage_tpc_coordinator_commit_phase(self, client_request, client_request_key):
        _, request_ind = self.__is_in_logged_accepted_requests(client_request_key)
        seq_num = self.logged_accept_requests[request_ind].accept_seq
        self.logged_accept_requests[request_ind].tpc_phase = self.TPC_PREPARED
        new_accept_message = server_api_pb2.AcceptMessage(tag=ACCEPT_MESSAGE_TAG, b=self.ballot_number,
                                                          s=seq_num, tpc_phase=self.TPC_COMMIT,
                                                          m=client_request)
        self.requests_status[(client_request_key, self.TPC_COMMIT)] = self.ACCEPT_STATUS
        self.leader_accept_requests_votes[(client_request_key, self.TPC_COMMIT)] = set()
        self.leader_accept_requests_votes[(client_request_key, self.TPC_COMMIT)].add(
            self.index)
        self.__broadcast_message_to_cluster_non_blocking(new_accept_message, self.cluster_index)

    @requires_enable_server
    def process_new_tpc_prepared_message(self, tpc_prepared_message):
        with self.__write_lock:
            self.__update_clusters_leader(tpc_prepared_message.b)
            if self.role != LEADER_ROLE:
                return
            client_request = tpc_prepared_message.m
            client_request_key = self.__generate_client_request_key_value(client_request)
            self.received_participant_leader_prepared[client_request_key] = True
            if self.__get_request_status_with_tpc(client_request, self.TPC_PREPARE) == self.COMMIT_STATUS or \
                    self.__get_request_status_with_tpc(client_request, self.TPC_PREPARE) == self.EXEC_STATUS:
                self.__manage_tpc_coordinator_commit_phase(client_request, client_request_key)

    @requires_enable_server
    def process_new_tpc_commit_message(self, tpc_commit_message):
        with self.__write_lock:
            self.__update_clusters_leader(tpc_commit_message.b)
            if self.role != LEADER_ROLE:
                return
            client_request = tpc_commit_message.m
            client_request_key = self.__generate_client_request_key_value(client_request)

            if self.__is_participant_cluster_leader(client_request):
                if self.__get_request_status_with_tpc(client_request, self.TPC_COMMIT) == self.NO_STATUS:
                    _, request_ind = self.__is_in_logged_accepted_requests(client_request_key)
                    seq_num = self.logged_accept_requests[request_ind].accept_seq
                    new_accept_message = server_api_pb2.AcceptMessage(tag=ACCEPT_MESSAGE_TAG, b=self.ballot_number,
                                                                      s=seq_num, tpc_phase=self.TPC_COMMIT,
                                                                      m=client_request)
                    self.requests_status[(client_request_key, self.TPC_COMMIT)] = self.ACCEPT_STATUS
                    self.leader_accept_requests_votes[(client_request_key, self.TPC_COMMIT)] = set()
                    self.leader_accept_requests_votes[(client_request_key, self.TPC_COMMIT)].add(
                        self.index)
                    self.__broadcast_message_to_cluster_non_blocking(new_accept_message, self.cluster_index)
                elif self.__get_request_status_with_tpc(client_request, self.TPC_COMMIT) == self.COMMIT_STATUS or \
                        self.__get_request_status_with_tpc(client_request, self.TPC_COMMIT) == self.EXEC_STATUS:
                    self.__send_tpc_ack_message_to_coordinator_cluster(client_request)

    @requires_enable_server
    def process_new_tpc_abort_message(self, tpc_abort_message):
        with self.__write_lock:
            self.__update_clusters_leader(tpc_abort_message.b)
            if self.role != LEADER_ROLE:
                return
            client_request = tpc_abort_message.m
            client_request_key = self.__generate_client_request_key_value(client_request)

            if self.__is_coordinator_cluster_leader(client_request):
                self.received_tpc_ack[client_request_key] = True

            if self.__get_request_status_with_tpc(client_request, self.TPC_ABORT) == self.NO_STATUS:
                _, request_ind = self.__is_in_logged_accepted_requests(client_request_key)
                seq_num = self.logged_accept_requests[request_ind].accept_seq
                new_accept_message = server_api_pb2.AcceptMessage(tag=ACCEPT_MESSAGE_TAG, b=self.ballot_number,
                                                                  s=seq_num, tpc_phase=self.TPC_ABORT,
                                                                  m=client_request)
                self.requests_status[(client_request_key, self.TPC_ABORT)] = self.ACCEPT_STATUS
                self.leader_accept_requests_votes[(client_request_key, self.TPC_ABORT)] = set()
                self.leader_accept_requests_votes[(client_request_key, self.TPC_ABORT)].add(
                    self.index)
                self.__broadcast_message_to_cluster_non_blocking(new_accept_message, self.cluster_index)

    @requires_enable_server
    def process_new_tpc_ack_message(self, tpc_ack_message):
        with self.__write_lock:
            self.__update_clusters_leader(tpc_ack_message.b)
            if self.role == LEADER_ROLE:
                client_request = tpc_ack_message.m
                client_request_key = self.__generate_client_request_key_value(client_request)
                self.received_tpc_ack[client_request_key] = True

    def reset(self):
        self.__reset_leader_timers()
        self.initialize_state_data(self.data_item_cluster_info)
        self.__config_timer(self.STOP_TIMER_COMMAND)
        self.role = DISABLED_ROLE

    @requires_enable_server
    def deactivate(self, leader_flag=False):
        with self.__write_lock:
            self.__reset_leader_timers()
            if leader_flag and self.role == LEADER_ROLE:
                self.complete_log.append("Deactivated as Leader!")
                self.__update_state(new_role=DISABLED_ROLE, timer_command=self.STOP_TIMER_COMMAND)
            if not leader_flag:
                self.__update_state(new_role=DISABLED_ROLE, timer_command=self.STOP_TIMER_COMMAND)

    def __change_to_initiated_role(self):
        self.__reset_leader_timers()
        self.__update_state(new_role=INITIATED_ROLE, reset_logged_prepare=True, reset_votes=True,
                            timer_command=self.STOP_TIMER_COMMAND, reset_waiting_requests=True)
        self.received_ballot_number_new_view = {}

    def activate(self):
        with self.__write_lock:
            if self.role == DISABLED_ROLE:
                self.__reset_leader_timers()
                self.complete_log.append("Activate!")
                self.__change_to_initiated_role()

    def reshard_server(self, data_item_list):
        with self.__write_lock:
            self.data_item_cluster_info = {}
            for data_item_index in range(len(data_item_list)):
                self.data_item_cluster_info[data_item_index + 1] = data_item_list[data_item_index]
            self.initialize_server_db()

    def get_database(self):
        with self.__write_lock:
            result = []
            for data_item_ind in self.db.keys():
                data_item_value = self.db[data_item_ind]
                if data_item_value != self.DB_DEFAULT_VALUE:
                    result.append(f"({data_item_ind} : {data_item_value})")
            return server_api_pb2.StringResult(result=" | ".join(result))

    def get_balance(self, data_item_ind):
        with self.__write_lock:
            if data_item_ind in self.db.keys():
                result = f"({self.index + 1}:{self.db[data_item_ind]})"
            else:
                result = ""
            return server_api_pb2.StringResult(result=result)

    def get_new_view_log(self):
        with self.__write_lock:
            result = "\n".join(self.new_view_log)
            return server_api_pb2.StringResult(result=result)

    def get_seq_info(self, seq_num):
        with self.__write_lock:
            for accept_req in self.logged_accept_requests:
                if accept_req.accept_seq == seq_num:
                    return server_api_pb2.StringResult(result=self.__get_request_status(accept_req.accept_val))
            return server_api_pb2.StringResult(result=self.NO_STATUS)
