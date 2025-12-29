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


def function_call_decorator(func):
    def wrapper(*args, **kwargs):
        print(f"Function {func.__name__} is called.")
        result = func(*args, **kwargs)
        print(f"Function {func.__name__} execution is finished.")
        return result

    return wrapper


class RequestProcessService(server_api_pb2_grpc.RequestProcessServiceServicer):
    def __init__(self, server_state: ServerState):
        self.state = server_state
        self.state = server_state
        self.request_queue = Queue()
        self.queue_lock = Lock()
        self.request_processor_thread = Thread(target=self.process_requests)
        self.request_processor_thread.start()

    def SendRequest(self, request, context):
        if self.state.is_enable():
            with self.queue_lock:
                self.request_queue.put(request)
        return empty_pb2.Empty()

    def SendPrepareRequest(self, request, context):
        if self.state.is_enable():
            with self.queue_lock:
                self.request_queue.put(request)
        return empty_pb2.Empty()

    def SendAcknowledgeResponse(self, request, context):
        if self.state.is_enable():
            with self.queue_lock:
                self.request_queue.put(request)
        return empty_pb2.Empty()

    def SendAcceptMessage(self, request, context):
        if self.state.is_enable():
            with self.queue_lock:
                self.request_queue.put(request)
        return empty_pb2.Empty()

    def SendAcceptedMessage(self, request, context):
        if self.state.is_enable():
            with self.queue_lock:
                self.request_queue.put(request)
        return empty_pb2.Empty()

    def SendCommitMessage(self, request, context):
        if self.state.is_enable():
            with self.queue_lock:
                self.request_queue.put(request)
        return empty_pb2.Empty()

    def SendNewViewMessage(self, request, context):
        if self.state.is_enable():
            with self.queue_lock:
                self.request_queue.put(request)
        return empty_pb2.Empty()

    def ActivateServer(self, request, context):
        with self.queue_lock:
            self.request_queue.put("ACTIVATE")
        return empty_pb2.Empty()

    def DeactivateServer(self, request, context):
        if self.state.is_enable():
            with self.queue_lock:
                self.request_queue.put("DEACTIVATE")
        return empty_pb2.Empty()

    def DeactivateLeaderServer(self, request, context):
        if self.state.is_enable():
            with self.queue_lock:
                self.request_queue.put("DEACTIVATE-LEADER")
        return empty_pb2.Empty()

    def GetDatabase(self, request, context):
        return self.state.get_database()

    def GetLog(self, request, context):
        result = "\n".join(self.state.complete_log)
        return server_api_pb2.StringResult(result=result)

    def GetSeqInfo(self, request, context):
        return self.state.get_seq_info(request.seq_num)

    def get_client_message_log(self, transaction):
        result = f"(Transaction Request) Server={self.state.index + 1}: "
        result += f"<ClientID: {chr(transaction.sender_id + ord('A'))}, "
        result += f"<Receiver: {chr(transaction.receiver_id + ord('A'))}, "
        result += f"Amount: {transaction.amount}>>"
        return result

    def get_prepare_message_log(self, new_request):
        result = f"(Prepare Request) Server={self.state.index + 1}: "
        result += f"<{new_request.tag}, <{new_request.b.num}, {new_request.b.pid}>> | My Ballot Number: <{self.state.ballot_number.num}, {self.state.ballot_number.pid + 1}>"
        return result

    def get_ack_message_log(self, new_request):
        result = f"(Acknowledge Message) Server={self.state.index + 1}: b = <{new_request.b.num}, {new_request.b.pid + 1}>"
        return result

    def get_accept_message_log(self, new_request):
        result = f"(Accept Message) Server={self.state.index + 1}: "
        result += f"Ballot=<{new_request.b.num}, {new_request.b.pid + 1}>, Seq={new_request.s}, TS={new_request.m.timestamp}> | "
        result += f"My Ballot Number: <{self.state.ballot_number.num}, {self.state.ballot_number.pid + 1}>"
        return result

    def get_accepted_message_log(self, new_request):
        result = f"(Accepted Message) Server={self.state.index + 1}: "
        result += f"Ballot=<{new_request.b.num}, {new_request.b.pid + 1}>, Seq={new_request.s}, TS={new_request.m.timestamp}, "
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
            result += f"({chr(accept_info.accept_val.transaction.sender_id + ord('A'))}, "
            result += f"{chr(accept_info.accept_val.transaction.receiver_id + ord('A'))}, "
            result += f"{accept_info.accept_val.transaction.amount})\n"
        return result


    def process_one_request(self, new_request):
        if new_request == "ACTIVATE":
            self.state.complete_log.append("Activate Command")
            self.state.activate()
        elif new_request == "DEACTIVATE":
            self.state.complete_log.append("Deactivate Command")
            self.state.deactivate()
        elif new_request == "DEACTIVATE-LEADER":
            self.state.deactivate(leader_flag=True)
        elif new_request.tag == CLIENT_MESSAGE_TAG:
            self.state.complete_log.append(self.get_client_message_log(new_request.transaction))
            self.state.process_client_request(new_request.tag, new_request.transaction, new_request.timestamp,
                                              new_request.client_id)
        elif new_request.tag == PREPARE_MESSAGE_TAG:
            self.state.complete_log.append(self.get_prepare_message_log(new_request))
            self.state.process_new_prepare_message(new_request.b)
        elif new_request.tag == ACK_MESSAGE_TAG:
            self.state.complete_log.append(self.get_ack_message_log(new_request))
            self.state.process_new_ack_message(new_request.b, new_request.accept_sequence)
        elif new_request.tag == ACCEPT_MESSAGE_TAG:
            self.state.complete_log.append(self.get_accept_message_log(new_request))
            self.state.process_new_accept_message(new_request.b, new_request.s, new_request.m)
        elif new_request.tag == ACCEPTED_MESSAGE_TAG:
            self.state.complete_log.append(self.get_accepted_message_log(new_request))
            self.state.process_new_accepted_message(new_request.b, new_request.s, new_request.m, new_request.n)
        elif new_request.tag == COMMIT_MESSAGE_TAG:
            self.state.complete_log.append(self.get_commit_message_log(new_request))
            self.state.process_new_commit_message(new_request.b, new_request.s, new_request.m)
        elif new_request.tag == NEW_VIEW_MESSAGE_TAG:
            self.state.complete_log.append(self.get_new_view_message_log(new_request))
            print(self.get_new_view_message_log(new_request))
            self.state.process_new_view_message(new_request.b, new_request.accept_log)

    def process_requests(self):
        while True:
            if not self.request_queue.empty():
                with self.queue_lock:
                    new_request = self.request_queue.get()
                self.process_one_request(new_request)
