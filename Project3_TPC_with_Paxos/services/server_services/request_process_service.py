import grpc
from google.protobuf import empty_pb2
from utils.server_utils import ServerState
from queue import Queue
from threading import Lock, Thread

from generated.server.v1 import server_api_pb2, server_api_pb2_grpc

CLIENT_MESSAGE_TAG = "REQUEST"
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


class RequestProcessService(server_api_pb2_grpc.RequestProcessServiceServicer):
    def __init__(self, server_state: ServerState):
        self.state = server_state
        self.state = server_state
        self.request_queue = Queue()
        self.request_processor_thread = Thread(target=self.process_requests)
        self.request_processor_thread.start()
        self.new_view_log = []

    def SendRequest(self, request, context):
        if self.state.is_enable():
            self.request_queue.put(request)
        return empty_pb2.Empty()

    def SendPrepareRequest(self, request, context):
        if self.state.is_enable():
            self.request_queue.put(request)
        return empty_pb2.Empty()

    def SendAcknowledgeResponse(self, request, context):
        if self.state.is_enable():
            self.request_queue.put(request)
        return empty_pb2.Empty()

    def SendAcceptMessage(self, request, context):
        if self.state.is_enable():
            self.request_queue.put(request)
        return empty_pb2.Empty()

    def SendAcceptedMessage(self, request, context):
        if self.state.is_enable():
            self.request_queue.put(request)
        return empty_pb2.Empty()

    def SendCommitMessage(self, request, context):
        if self.state.is_enable():
            self.request_queue.put(request)
        return empty_pb2.Empty()

    def SendNewViewMessage(self, request, context):
        if self.state.is_enable():
            self.request_queue.put(request)
        return empty_pb2.Empty()

    def SendTpcMessage(self, request, context):
        if self.state.is_enable():
            self.request_queue.put(request)
        return empty_pb2.Empty()

    def ResetServer(self, request, context):
        self.request_queue.put("RESET")
        return empty_pb2.Empty()

    def ActivateServer(self, request, context):
        self.request_queue.put("ACTIVATE")
        return empty_pb2.Empty()

    def DeactivateServer(self, request, context):
        if self.state.is_enable():
            self.request_queue.put("DEACTIVATE")
        return empty_pb2.Empty()

    def DeactivateLeaderServer(self, request, context):
        if self.state.is_enable():
            self.request_queue.put("DEACTIVATE-LEADER")
        return empty_pb2.Empty()

    def GetDatabase(self, request, context):
        return self.state.get_database()

    def GetNewViewLog(self, request, context):
        return self.state.get_new_view_log()

    def GetBalance(self, request, context):
        return self.state.get_balance(request.data_item_ind)

    def ReshardServer(self, request, context):
        self.state.reshard_server(request.data_item_ind_list)
        return empty_pb2.Empty()

    def get_client_message_log(self, transaction):
        result = f"(Transaction Request) Server={self.state.index + 1}: "
        result += f"<SenderID: {transaction.sender_id}, "
        result += f"<ReceiverID: {transaction.receiver_id}, "
        result += f"Amount: {transaction.amount}>>"
        return result

    def get_prepare_message_log(self, new_request):
        result = f"(Prepare Request) Server={self.state.index + 1}: "
        result += f"<{new_request.tag}, <{new_request.b.num}, {new_request.b.pid + 1}>> | My Ballot Number: <{self.state.ballot_number.num}, {self.state.ballot_number.pid + 1}>"
        return result

    def get_ack_message_log(self, new_request):
        result = f"(Acknowledge Message) Server={self.state.index + 1}: b = <{new_request.b.num}, {new_request.b.pid + 1}>"
        return result

    def get_accept_message_log(self, new_request):
        result = f"(Accept Message) Server={self.state.index + 1}: "
        result += f"Ballot=<{new_request.b.num}, {new_request.b.pid + 1}>, Seq={new_request.s}, TS={new_request.m.timestamp}>, tpc={new_request.tpc_phase} | "
        result += f"My Ballot Number: <{self.state.ballot_number.num}, {self.state.ballot_number.pid + 1}>"
        return result

    def get_accepted_message_log(self, new_request):
        result = f"(Accepted Message) Server={self.state.index + 1}: "
        result += f"Ballot=<{new_request.b.num}, {new_request.b.pid + 1}>, Seq={new_request.s}, TS={new_request.m.timestamp}, tpc={new_request.tpc_phase},  "
        result += f"Sender={new_request.n + 1}> | "
        result += f"My Ballot Number: <{self.state.ballot_number.num}, {self.state.ballot_number.pid + 1}>"
        return result

    def get_commit_message_log(self, new_request):
        result = f"(Commit Message) Server={self.state.index + 1}: "
        result += f"Ballot=<{new_request.b.num}, {new_request.b.pid + 1}>, Seq={new_request.s}, TS={new_request.m.timestamp}> | "
        result += f"My Ballot Number: <{self.state.ballot_number.num}, {self.state.ballot_number.pid + 1}>"
        return result

    def get_new_view_message_log(self, new_request):
        result = f"(New-View Message) Server={self.state.index + 1}: b=<{new_request.b.num}, {new_request.b.pid + 1}>"
        result += "AcceptLog:\n"
        for accept_info in new_request.accept_log:
            result += f"b = <{accept_info.accept_num.num}, {accept_info.accept_num.pid + 1}>, s = {accept_info.accept_seq}, "
            result += f"({accept_info.accept_val.transaction.sender_id}, "
            result += f"{accept_info.accept_val.transaction.receiver_id}, "
            result += f"{accept_info.accept_val.transaction.amount})\n"

        return result


    def process_one_request(self, new_request):
        if new_request == "ACTIVATE":
            self.state.activate()
        elif new_request == "DEACTIVATE":
            self.state.deactivate()
        elif new_request == "DEACTIVATE-LEADER":
            self.state.deactivate(leader_flag=True)
        elif new_request == "RESET":
            self.state.reset()

        elif new_request.tag == CLIENT_MESSAGE_TAG:
            self.state.process_client_request(new_request.tag, new_request.transaction, new_request.timestamp,
                                              new_request.client_id)
        elif new_request.tag == PREPARE_MESSAGE_TAG:
            #print(self.get_prepare_message_log(new_request))
            self.state.process_new_prepare_message(new_request.b)
        elif new_request.tag == ACK_MESSAGE_TAG:
            #print(self.get_ack_message_log(new_request))
            self.state.process_new_ack_message(new_request.b, new_request.accept_sequence)
        elif new_request.tag == ACCEPT_MESSAGE_TAG:
            #print(self.get_accept_message_log(new_request))
            self.state.process_new_accept_message(new_request.b, new_request.s, new_request.m, new_request.tpc_phase)
        elif new_request.tag == ACCEPTED_MESSAGE_TAG:
            #print(self.get_accepted_message_log(new_request))
            self.state.process_new_accepted_message(new_request.b, new_request.s, new_request.m, new_request.n, new_request.tpc_phase)
        elif new_request.tag == COMMIT_MESSAGE_TAG:
            #print(self.get_commit_message_log(new_request))
            self.state.process_new_commit_message(new_request.b, new_request.s, new_request.m, new_request.tpc_phase)
        elif new_request.tag == NEW_VIEW_MESSAGE_TAG:
            self.state.new_view_log.append(self.get_new_view_message_log(new_request))
            #print(self.get_new_view_message_log(new_request))
            self.state.process_new_view_message(new_request.b, new_request.accept_log)
        elif new_request.tag == TPC_PREPARE_TAG:
            #print(f"New 2PC Prepare message{self.state.index}")
            self.state.process_new_tpc_prepare_message(new_request)
        elif new_request.tag == TPC_PREPARED_TAG:
            #print(f"New 2PC Prepared message{self.state.index}")
            self.state.process_new_tpc_prepared_message(new_request)
        elif new_request.tag == TPC_ABORT_TAG:
            #print(f"New 2PC ABORT message{self.state.index}")
            self.state.process_new_tpc_abort_message(new_request)
        elif new_request.tag == TPC_COMMIT_TAG:
            #print(f"New 2PC COMMIT message{self.state.index}")
            self.state.process_new_tpc_commit_message(new_request)
        elif new_request.tag == TPC_ACK_TAG:
            #print(f"New 2PC ACK message{self.state.index}")
            self.state.process_new_tpc_ack_message(new_request)

    def process_requests(self):
        while True:
            new_request = self.request_queue.get()
            self.process_one_request(new_request)
            if new_request == "RESET":
                self.request_queue.queue.clear()
