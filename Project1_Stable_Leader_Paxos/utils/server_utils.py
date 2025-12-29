import random
from threading import Timer, Lock
import time
import grpc

from generated.server.v1 import server_api_pb2, server_api_pb2_grpc
from generated.client.v1 import client_api_pb2, client_api_pb2_grpc
from generated.common.v1 import types_pb2

INITIATED_ROLE = "Initiated"
CANDIDATE_ROLE = "Candidate"
LEADER_ROLE = "Leader"
FOLLOWER_ROLE = "Follower"
DISABLED_ROLE = "Disabled"

CLIENT_MESSAGE_TAG = "REQUEST"
PREPARE_MESSAGE_TAG = "PREPARE"
ACK_MESSAGE_TAG = "ACK"
ACCEPT_MESSAGE_TAG = "ACCEPT"
ACCEPTED_MESSAGE_TAG = "ACCEPTED"
COMMIT_MESSAGE_TAG = "COMMIT"
REPLY_MESSAGE_TAG = "REPLY"
NEW_VIEW_MESSAGE_TAG = "NEW-VIEW"


class ServerState:
    SEND_MESSAGE_DELAY = 0.1
    RESET_TIMER_COMMAND = "RESET_TIMER_COMMAND"
    STOP_TIMER_COMMAND = "STOP_TIMER_COMMAND"
    START_TIMER_COMMAND = "START_TIMER_COMMAND"

    ACCEPTED_REQUESTS_LIST_BALLOT_IND = 0
    ACCEPTED_REQUESTS_LIST_SEQ_IND = 1
    ACCEPTED_REQUESTS_LIST_CLIENT_REQUEST_IND = 2

    NO_STATUS = "N"
    ACCEPT_STATUS = "A"
    COMMIT_STATUS = "C"
    EXEC_STATUS = "E"

    SUCCESS_CODE = 1
    FAILED_CODE = 0
    NO_OP_ID = -1

    def __init__(self, index, port, other_servers_port_info, clients_port, f_value):
        self.index = index
        self.port = port
        self.other_servers_port_info = other_servers_port_info
        self.other_servers_cnt = len(other_servers_port_info)
        self.clients_port = clients_port
        self.clients_cnt = len(clients_port)
        self.f_value = f_value

        self.role = INITIATED_ROLE
        self.complete_log = []
        self.votes_cnt = 0
        self.seq_number = 1
        self.db = {client_ind: 10 for client_ind in range(self.clients_cnt)}
        self.ballot_number = types_pb2.BallotNumber(num=0, pid=index)
        self.logged_prepare_messages_ballot_number = []
        self.logged_client_requests = []
        self.logged_accept_requests = []  # AcceptLog
        self.waiting_requests = set()
        self.requests_status = {}
        self.leader_accept_requests_votes = {}
        self.leader_accept_logs = []
        self.received_ballot_number_new_view = {}
        self.logged_request_results = {}

        self.timer_timeout = random.uniform(10, 15)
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

    def __convert_pid_to_server_port(self, pid):
        return self.other_servers_port_info[pid]

    def __get_leader_port(self):
        return self.__convert_pid_to_server_port(self.ballot_number.pid)

    def __is_match_ballot_number(self, req_ballot_number):
        return (self.ballot_number.num == req_ballot_number.num) and (self.ballot_number.pid == req_ballot_number.pid)

    def __is_higher_ballot_number(self, req_ballot_number):
        if req_ballot_number.num > self.ballot_number.num:
            return True
        elif req_ballot_number.num == self.ballot_number.num and req_ballot_number.pid > self.ballot_number.pid:
            return True
        return False

    def __is_in_logged_accepted_requests(self, request_key):
        for cur_accepted_request_ind in range(len(self.logged_accept_requests)):
            cur_accepted_request_info = self.logged_accept_requests[cur_accepted_request_ind]
            cur_accepted_request_key = self.__generate_key_value(cur_accepted_request_info.accept_num,
                                                                 cur_accepted_request_info.accept_seq,
                                                                 cur_accepted_request_info.accept_val)
            if request_key == cur_accepted_request_key:
                return True, cur_accepted_request_ind
        return False, -1

    def __generate_key_value(self, ballot_number, seq_number, client_request):
        key_tuple = (
            ballot_number.num, ballot_number.pid, seq_number, client_request.timestamp, client_request.client_id)
        return key_tuple

    def __generate_client_request_key_value(self, client_request):
        key_value = (client_request.client_id, client_request.timestamp)
        return key_value

    def __get_request_status(self, client_request):
        client_request_key = self.__generate_client_request_key_value(client_request)
        if client_request_key not in self.requests_status.keys():
            return self.NO_STATUS
        else:
            return self.requests_status[client_request_key]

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

    def __find_max_logged_ballot_number(self, cur_time):
        max_ballot_number = types_pb2.BallotNumber(num=0, pid=0)
        for logged_ballot_number_info in self.logged_prepare_messages_ballot_number:
            logged_ballot_number = logged_ballot_number_info[0]
            logged_ballot_number_time = logged_ballot_number_info[1]

            if float(cur_time) - float(logged_ballot_number_time) > self.tp:
                continue

            if logged_ballot_number.num > max_ballot_number.num:
                max_ballot_number = logged_ballot_number
            elif logged_ballot_number.num == max_ballot_number.num and logged_ballot_number.pid > max_ballot_number.pid:
                max_ballot_number = logged_ballot_number
        return max_ballot_number

    #
    def __timeout_callback(self):
        print(f"Timeout! Server={self.index + 1}")
        self.complete_log.append(f"Timeout! Server={self.index + 1}")
        with self.__write_lock:
            if self.role == FOLLOWER_ROLE:
                max_ballot_number = self.__find_max_logged_ballot_number(time.time())
                if self.__is_higher_ballot_number(max_ballot_number):
                    self.__change_to_follower_role(new_ballot_number=max_ballot_number,
                                                   timer_command=self.STOP_TIMER_COMMAND)
                else:
                    self.__change_to_candidate_role()

            elif self.role == INITIATED_ROLE:
                self.__change_to_candidate_role()

    #
    def __update_logged_accept_requests(self, new_accept_log):
        request_key = self.__generate_key_value(new_accept_log.accept_num, new_accept_log.accept_seq,
                                                new_accept_log.accept_val)
        self.logged_accept_requests.append(new_accept_log)
        self.requests_status[self.__generate_client_request_key_value(new_accept_log.accept_val)] = self.ACCEPT_STATUS
        if self.role == LEADER_ROLE:
            self.leader_accept_requests_votes[request_key] = set()
            self.leader_accept_requests_votes[request_key].add(self.index)
        self.logged_accept_requests.sort(
            key=lambda x: [x.accept_num.num, x.accept_num.pid,
                           x.accept_seq])

    #
    def __unicast_message_non_blocking(self, message, target_port):
        futures = []
        with grpc.insecure_channel(f"localhost:{target_port}") as channel:
            server_stub = server_api_pb2_grpc.RequestProcessServiceStub(channel)
            if message.tag == ACK_MESSAGE_TAG:
                future = server_stub.SendAcknowledgeResponse.future(message)
            if message.tag == ACCEPTED_MESSAGE_TAG:
                future = server_stub.SendAcceptedMessage.future(message)
            if message.tag == CLIENT_MESSAGE_TAG:
                future = server_stub.SendRequest.future(message)
            futures.append(future)
            time.sleep(self.SEND_MESSAGE_DELAY)

    #
    def __broadcast_message_non_blocking(self, message):
        futures = []
        for other_server_port in self.other_servers_port_info.values():
            with grpc.insecure_channel(f"localhost:{other_server_port}") as channel:
                server_stub = server_api_pb2_grpc.RequestProcessServiceStub(channel)
                if message.tag == PREPARE_MESSAGE_TAG:
                    future = server_stub.SendPrepareRequest.future(message)
                elif message.tag == ACCEPT_MESSAGE_TAG:
                    future = server_stub.SendAcceptMessage.future(message)
                elif message.tag == COMMIT_MESSAGE_TAG:
                    future = server_stub.SendCommitMessage.future(message)
                elif message.tag == NEW_VIEW_MESSAGE_TAG:
                    future = server_stub.SendNewViewMessage.future(message)
                futures.append(future)
                time.sleep(self.SEND_MESSAGE_DELAY)

    #
    def __unicast_to_client(self, message, client_port):
        futures = []
        with grpc.insecure_channel(f"localhost:{client_port}") as channel:
            client_stub = client_api_pb2_grpc.ClientServiceStub(channel)
            future = client_stub.SendRequestResult.future(message)
            futures.append(future)
            time.sleep(self.SEND_MESSAGE_DELAY)

    #
    def forward_logged_client_requests_to_leader(self):
        for client_request in self.logged_client_requests:
            if self.__generate_client_request_key_value(client_request) not in self.requests_status.keys():
                self.__unicast_message_non_blocking(client_request, self.__get_leader_port())
                self.waiting_requests.add((client_request.client_id, client_request.timestamp))
        self.logged_client_requests = []

    #
    def __manage_new_view_accept_message(self, accept_log):
        self.__update_state(timer_command=self.RESET_TIMER_COMMAND)
        self.waiting_requests.add(self.__generate_client_request_key_value(accept_log.accept_val))

        client_message_key_value = self.__generate_client_request_key_value(accept_log.accept_val)
        if client_message_key_value not in self.requests_status:
            self.requests_status[client_message_key_value] = self.ACCEPT_STATUS

        new_accepted_message = server_api_pb2.AcceptedMessage(tag=ACCEPTED_MESSAGE_TAG, b=accept_log.accept_num,
                                                         s=accept_log.accept_seq, m=accept_log.accept_val,
                                                         n=self.index)

        self.__unicast_message_non_blocking(new_accepted_message,
                                            target_port=self.__convert_pid_to_server_port(self.ballot_number.pid))

    #
    def __accept_all_new_view_accept_log(self, new_view_accept_log):
        self.logged_accept_requests = new_view_accept_log
        for cur_new_accept_log in self.logged_accept_requests:
            self.__manage_new_view_accept_message(cur_new_accept_log)

    #
    def __change_to_follower_role(self, new_ballot_number, timer_command, send_ack=True, new_view_accept_log=None):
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
            self.__unicast_message_non_blocking(new_ack_message,
                                                target_port=self.__convert_pid_to_server_port(new_ballot_number.pid))
        self.forward_logged_client_requests_to_leader()

    #
    def __change_to_candidate_role(self):
        new_ballot_number = types_pb2.BallotNumber(num=self.ballot_number.num + 1, pid=self.index)
        self.__update_state(new_ballot_number=new_ballot_number, new_role=CANDIDATE_ROLE, reset_logged_prepare=True,
                            reset_votes=True, timer_command=self.STOP_TIMER_COMMAND, reset_leader_accept_log=True)
        new_prepare_message = server_api_pb2.PrepareMessage(tag=PREPARE_MESSAGE_TAG, b=self.ballot_number)
        self.__broadcast_message_non_blocking(new_prepare_message)

    #
    def __leader_accept_process(self, client_request):
        new_seq_number = self.seq_number
        new_accept_log = server_api_pb2.AcceptInfo(accept_num=self.ballot_number, accept_seq=new_seq_number,
                                              accept_val=client_request)
        self.__update_logged_accept_requests(new_accept_log)
        self.__update_state(increase_seq_number=True)
        new_accept_message = server_api_pb2.AcceptMessage(tag=ACCEPT_MESSAGE_TAG, b=self.ballot_number,
                                                     s=new_seq_number, m=client_request)
        self.__broadcast_message_non_blocking(new_accept_message)

    #
    def __generate_no_op_request(self, seq_num):
        no_op_transaction = types_pb2.Transaction(sender_id=-1, receiver_id=-1, amount=0)
        no_op_request = types_pb2.ClientRequest(tag=CLIENT_MESSAGE_TAG, transaction=no_op_transaction,
                                                timestamp=time.time(), client_id=-1)
        return server_api_pb2.AcceptInfo(accept_num=self.ballot_number, accept_seq=seq_num, accept_val=no_op_request)

    #
    def __prepare_new_view_accept_log(self):
        new_view_accept_log = []
        temp_new_view_accept_log = []
        self.leader_accept_logs.sort(key=lambda x: [x.accept_num.num, x.accept_num.pid, x.accept_seq])
        log_flag = {}

        for accept_log_ind in range(len(self.leader_accept_logs) - 1, -1, -1):
            cur_accept_log = self.leader_accept_logs[accept_log_ind]
            cur_accept_log_key_val = self.__generate_client_request_key_value(cur_accept_log.accept_val)
            if cur_accept_log_key_val not in log_flag.keys():
                log_flag[cur_accept_log_key_val] = True
                if cur_accept_log_key_val not in self.requests_status:
                    self.requests_status[cur_accept_log_key_val] = self.ACCEPT_STATUS
                new_accept_log = server_api_pb2.AcceptInfo(accept_num=self.ballot_number,
                                                      accept_seq=cur_accept_log.accept_seq,
                                                      accept_val=cur_accept_log.accept_val)
                temp_new_view_accept_log.append(new_accept_log)

        temp_new_view_accept_log.reverse()
        for log_index in range(len(temp_new_view_accept_log)):
            while temp_new_view_accept_log[log_index].accept_seq != self.seq_number:
                new_view_accept_log.append(self.__generate_no_op_request(self.seq_number))
                self.seq_number += 1
            new_view_accept_log.append(temp_new_view_accept_log[log_index])
            self.seq_number += 1
        return new_view_accept_log

    #
    def __change_to_leader_role(self):
        self.__update_state(new_role=LEADER_ROLE, timer_command=self.STOP_TIMER_COMMAND, reset_seq_number=True,
                            reset_votes=True, reset_waiting_requests=True)
        print(f"Server {self.index + 1} is our new LEADER!")
        self.complete_log.append(f"Server {self.index + 1} is our new LEADER!")

        self.logged_accept_requests = self.__prepare_new_view_accept_log()
        new_view_message = server_api_pb2.NewViewMessage(tag=NEW_VIEW_MESSAGE_TAG, b=self.ballot_number,
                                                    accept_log=self.logged_accept_requests)
        self.__broadcast_message_non_blocking(new_view_message)

        for client_request in self.logged_client_requests:
            if self.__generate_client_request_key_value(client_request) not in self.requests_status:
                self.__leader_accept_process(client_request)
        self.logged_client_requests = []

    #
    @requires_enable_server
    def process_new_prepare_message(self, new_prepare_ballot_number):
        with self.__write_lock:
            if self.role == FOLLOWER_ROLE:
                self.__update_state(new_prepare_ballot_number=new_prepare_ballot_number)
            if self.role == INITIATED_ROLE or self.role == CANDIDATE_ROLE or self.role == LEADER_ROLE:
                if self.__is_higher_ballot_number(new_prepare_ballot_number):
                    self.__change_to_follower_role(new_ballot_number=new_prepare_ballot_number,
                                                   timer_command=self.STOP_TIMER_COMMAND)

    #
    @requires_enable_server
    def process_new_ack_message(self, ack_ballot_number, accept_log):
        with self.__write_lock:
            if self.__is_match_ballot_number(ack_ballot_number):
                self.__update_state(vote_received=True, new_accept_log=accept_log)
                if self.votes_cnt >= self.f_value + 1 and self.role != LEADER_ROLE:
                    self.__change_to_leader_role()

    ###
    def __manage_valid_accept_message(self, new_ballot_number, seq_num, client_request, send_accepted=True):
        if self.role == FOLLOWER_ROLE:
            self.__update_state(timer_command=self.RESET_TIMER_COMMAND)
        else:
            self.__change_to_follower_role(new_ballot_number, self.RESET_TIMER_COMMAND, send_ack=False)

        if self.__get_request_status(client_request) != self.EXEC_STATUS:
            self.waiting_requests.add(self.__generate_client_request_key_value(client_request))

        if self.__get_request_status(client_request) == self.NO_STATUS:
            new_accept_log = server_api_pb2.AcceptInfo(accept_num=new_ballot_number, accept_seq=seq_num,
                                                  accept_val=client_request)
            self.__update_logged_accept_requests(new_accept_log)

        if send_accepted:
            new_accepted_message = server_api_pb2.AcceptedMessage(tag=ACCEPTED_MESSAGE_TAG, b=new_ballot_number, s=seq_num,
                                                             m=client_request, n=self.index)

            self.__unicast_message_non_blocking(new_accepted_message,
                                                target_port=self.__convert_pid_to_server_port(new_ballot_number.pid))
        self.forward_logged_client_requests_to_leader()

    #
    @requires_enable_server
    def process_new_accept_message(self, ballot_number, seq_num, client_request):
        with self.__write_lock:
            if self.role == FOLLOWER_ROLE and self.__is_match_ballot_number(ballot_number):
                self.__manage_valid_accept_message(new_ballot_number=ballot_number,
                                                   seq_num=seq_num, client_request=client_request)
            elif self.role != FOLLOWER_ROLE:
                if self.__is_higher_ballot_number(ballot_number) or self.__is_match_ballot_number(ballot_number):
                    self.__manage_valid_accept_message(new_ballot_number=ballot_number,
                                                       seq_num=seq_num, client_request=client_request)

    #
    @requires_enable_server
    def process_client_request(self, tag, transaction, timestamp, client_id):
        client_request = types_pb2.ClientRequest(tag=tag, transaction=transaction, timestamp=timestamp,
                                                 client_id=client_id)
        with self.__write_lock:
            if self.role == FOLLOWER_ROLE:
                self.__unicast_message_non_blocking(message=client_request, target_port=self.__get_leader_port())
                self.__update_state(timer_command=self.START_TIMER_COMMAND)
            elif self.role == INITIATED_ROLE:
                self.__update_state(new_client_request=client_request, timer_command=self.START_TIMER_COMMAND)
            elif self.role == CANDIDATE_ROLE:
                self.__update_state(new_client_request=client_request)
            elif self.role == LEADER_ROLE:
                if self.__generate_client_request_key_value(client_request) not in self.requests_status.keys():
                    self.__leader_accept_process(client_request)

    #
    def __execute_transaction(self, transaction):
        sender_id = transaction.sender_id
        receiver_id = transaction.receiver_id
        amount = transaction.amount
        if sender_id == self.NO_OP_ID:
            return self.SUCCESS_CODE

        if self.db[sender_id] >= amount:
            self.db[sender_id] -= amount
            self.db[receiver_id] += amount
            return self.SUCCESS_CODE
        else:
            return self.FAILED_CODE

    #
    def __send_reply_message_to_client(self, ballot_number, client_request, result_code):
        if client_request.client_id != self.NO_OP_ID:
            reply_message = client_api_pb2.ServerResponse(tag=REPLY_MESSAGE_TAG, b=ballot_number,
                                                          timestamp=client_request.timestamp,
                                                          transaction=client_request.transaction,
                                                          result_code=result_code)
            self.__unicast_to_client(reply_message, self.clients_port[client_request.client_id])

    #
    def __client_execute_request_update(self, client_request):
        client_request_key = self.__generate_client_request_key_value(client_request)
        if client_request_key in self.waiting_requests:
            self.waiting_requests.remove(client_request_key)
        if len(self.waiting_requests) > 0:
            self.__update_state(timer_command=self.RESET_TIMER_COMMAND)
        else:
            self.__update_state(timer_command=self.STOP_TIMER_COMMAND)

    ##
    def __execute_request(self, request_ind):
        if request_ind >= len(self.logged_accept_requests):
            return
        ballot_number = self.logged_accept_requests[request_ind].accept_num
        seq_num = self.logged_accept_requests[request_ind].accept_seq
        client_request = self.logged_accept_requests[request_ind].accept_val

        if request_ind == 0 and seq_num > 1:
            return
        if request_ind > 0:
            prev_request = self.logged_accept_requests[request_ind - 1]
            prev_request_key = self.__generate_client_request_key_value(prev_request.accept_val)
            if self.requests_status[prev_request_key] != self.EXEC_STATUS:
                return
            elif seq_num != prev_request.accept_seq + 1:
                return

        if self.requests_status[self.__generate_client_request_key_value(client_request)] == self.COMMIT_STATUS:
            result_code = self.__execute_transaction(client_request.transaction)
            self.logged_request_results[self.__generate_client_request_key_value(client_request)] = result_code
            self.requests_status[self.__generate_client_request_key_value(client_request)] = self.EXEC_STATUS
            if self.role == LEADER_ROLE:
                self.__send_reply_message_to_client(ballot_number, client_request, result_code)
            else:
                self.__client_execute_request_update(client_request)
        if self.requests_status[self.__generate_client_request_key_value(client_request)] == self.EXEC_STATUS and \
                request_ind + 1 < len(self.logged_accept_requests):
            self.__execute_request(request_ind + 1)

    #
    @requires_enable_server
    def process_new_accepted_message(self, ballot_number, seq_num, client_request, acceptor_node_index):
        with self.__write_lock:
            if (self.role != LEADER_ROLE) or (not self.__is_match_ballot_number(ballot_number)):
                return
            request_key = self.__generate_key_value(ballot_number, seq_num, client_request)
            if request_key not in self.leader_accept_requests_votes.keys():
                self.leader_accept_requests_votes[request_key] = set()
            self.leader_accept_requests_votes[request_key].add(acceptor_node_index)
            if len(self.leader_accept_requests_votes[request_key]) == self.f_value + 1:
                self.complete_log.append(f"Server={self.index + 1}:<{ballot_number.num} , {ballot_number.pid}>, {seq_num}, {client_request.timestamp} has been committed!")
                if self.requests_status[self.__generate_client_request_key_value(client_request)] == self.ACCEPT_STATUS:
                    self.requests_status[self.__generate_client_request_key_value(client_request)] = self.COMMIT_STATUS
                    result, request_ind = self.__is_in_logged_accepted_requests(request_key)
                    self.__execute_request(request_ind)
                elif self.requests_status[self.__generate_client_request_key_value(client_request)] == self.EXEC_STATUS:
                    result_code = self.logged_request_results[self.__generate_client_request_key_value(client_request)]
                    self.__send_reply_message_to_client(ballot_number, client_request, result_code)
                    result, request_ind = self.__is_in_logged_accepted_requests(request_key)
                    self.__execute_request(request_ind+1)
                new_commit_message = server_api_pb2.CommitMessage(tag=COMMIT_MESSAGE_TAG, b=self.ballot_number,
                                                             s=seq_num, m=client_request)
                self.__broadcast_message_non_blocking(new_commit_message)

    @requires_enable_server
    def process_new_commit_message(self, ballot_number, seq_num, client_request):
        with self.__write_lock:
            if self.role != FOLLOWER_ROLE or not self.__is_match_ballot_number(ballot_number):
                return
            request_key = self.__generate_key_value(ballot_number, seq_num, client_request)
            if self.__get_request_status(client_request) == self.NO_STATUS:
                self.__manage_valid_accept_message(new_ballot_number=ballot_number,
                                                   seq_num=seq_num, client_request=client_request, send_accepted=False)
            if self.requests_status[(client_request.client_id, client_request.timestamp)] == self.ACCEPT_STATUS:
                self.requests_status[(client_request.client_id, client_request.timestamp)] = self.COMMIT_STATUS
                self.complete_log.append(f"Server={self.index + 1} Commited the Seq={seq_num})")
                if (ballot_number.num, ballot_number.pid) in self.received_ballot_number_new_view.keys():
                    self.complete_log.append(f"Server={self.index + 1} Executed the Seq={seq_num})")
                    result, request_ind = self.__is_in_logged_accepted_requests(request_key)
                    self.__execute_request(request_ind)

    @requires_enable_server
    def process_new_view_message(self, ballot_number, new_accept_log):
        if self.__is_match_ballot_number(ballot_number) or self.__is_higher_ballot_number(ballot_number):
            self.received_ballot_number_new_view[(ballot_number.num, ballot_number.pid)] = True
            self.__change_to_follower_role(ballot_number, self.STOP_TIMER_COMMAND, send_ack=False, new_view_accept_log=new_accept_log)

    @requires_enable_server
    def deactivate(self, leader_flag=False):
        with self.__write_lock:
            if leader_flag and self.role == LEADER_ROLE:
                self.complete_log.append("Deactivated as Leader!")
                self.__update_state(new_role=DISABLED_ROLE, timer_command=self.STOP_TIMER_COMMAND)
            if not leader_flag:
                self.__update_state(new_role=DISABLED_ROLE, timer_command=self.STOP_TIMER_COMMAND)

    def __change_to_initiated_role(self):
        self.__update_state(new_role=INITIATED_ROLE, reset_logged_prepare=True, reset_votes=True,
                            timer_command=self.START_TIMER_COMMAND, reset_waiting_requests=True)
        self.received_ballot_number_new_view = {}

    def activate(self):
        with self.__write_lock:
            if self.role == DISABLED_ROLE:
                self.complete_log.append("Activate!")
                self.__change_to_initiated_role()

    def get_database(self):
        with self.__write_lock:
            result = []
            for client_ind in range(self.clients_cnt):
                client_name = chr(ord('A') + client_ind)
                client_balance = self.db[client_ind]
                result.append(f"({client_name} : {client_balance})")
            return server_api_pb2.StringResult(result=" | ".join(result))

    def get_seq_info(self, seq_num):
        with self.__write_lock:
            for accept_req in self.logged_accept_requests:
                if accept_req.accept_seq == seq_num:
                    return server_api_pb2.StringResult(result=self.__get_request_status(accept_req.accept_val))
            return server_api_pb2.StringResult(result=self.NO_STATUS)



