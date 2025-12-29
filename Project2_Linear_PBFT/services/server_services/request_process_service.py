import time

import grpc
from google.protobuf import empty_pb2
from utils.server_utils import ServerState
from queue import Queue
from threading import Lock, Thread

from generated.common.v1 import types_pb2
from generated.server.v1 import server_api_pb2, server_api_pb2_grpc

CLIENT_MESSAGE_TAG = "REQUEST"
READ_ONLY_MESSAGE_TAG = "READ_ONLY"
PRE_PREPARE_MESSAGE_TAG = "PRE-PREPARE"
PREPARE_MESSAGE_TAG = "PREPARE"
COLLECTOR_PREPARE_MESSAGE_TAG = "COLLECTOR_PREPARE"
COMMIT_MESSAGE_TAG = "COMMIT"
COLLECTOR_COMMIT_MESSAGE_TAG = "COLLECTOR_COMMIT"
REPLY_MESSAGE_TAG = "REPLY"
VIEW_CHANGE_MESSAGE_TAG = "VIEW-CHANGE"
NEW_VIEW_MESSAGE_TAG = "NEW-VIEW"

CLIENT_REQUEST_QUERY = "CLIENT_REQUEST_QUERY"
CLIENT_REQUEST_QUERY_RESPONSE = "CLIENT_REQUEST_QUERY_RESPONSE"

ACTIVATE_COMMAND = "ACTIVATE"
DEACTIVATE_COMMAND = "DEACTIVATE-PRIMARY"
RESET_COMMAND = "RESET"


class RequestProcessService(server_api_pb2_grpc.RequestProcessServiceServicer):
    def __init__(self, server_state: ServerState):
        self.state = server_state
        self.request_queue = Queue()
        self.queue_lock = Lock()
        self.request_processor_thread = Thread(target=self.process_requests)
        self.request_processor_thread.start()

    def SendRequest(self, request, context):
        with self.queue_lock:
            self.request_queue.put(request)
        return empty_pb2.Empty()

    def Reset(self, request, context):
        with self.state.server_state_lock:
            self.state.reset()
        return empty_pb2.Empty()

    def Enable(self, request, context):
        with self.state.server_state_lock:
            attack_list = [request.sign_attack, request.crash_attack, request.time_attack, request.dark_attack,
                           request.equivocation_attack]
            self.state.enable(request.is_byz, attack_list)
        return empty_pb2.Empty()

    def GetDatabase(self, request, context):
        with self.state.server_state_lock:
            return self.state.get_database()

    def GetSeqInfo(self, request, context):
        with self.state.server_state_lock:
            return self.state.get_seq_info(request.seq_num)

    def GetLog(self, request, context):
        with self.state.server_state_lock:
            return self.state.get_logs()

    def GetView(self, request, context):
        with self.state.server_state_lock:
            return self.state.get_view_logs()

    def extract_request_content(self, request):
        extracted_content = None
        tag = None
        if request.content.Is(types_pb2.SignedClientRequest.DESCRIPTOR):
            extracted_content = types_pb2.SignedClientRequest()
            tag = CLIENT_MESSAGE_TAG
        if request.content.Is(types_pb2.SignedReadOnlyRequest.DESCRIPTOR):
            extracted_content = types_pb2.SignedReadOnlyRequest()
            tag = READ_ONLY_MESSAGE_TAG
        if request.content.Is(server_api_pb2.SignedPrePrepareRequest.DESCRIPTOR):
            extracted_content = server_api_pb2.SignedPrePrepareRequest()
            tag = PRE_PREPARE_MESSAGE_TAG
        if request.content.Is(server_api_pb2.SignedPrepareRequest.DESCRIPTOR):
            extracted_content = server_api_pb2.SignedPrepareRequest()
            tag = PREPARE_MESSAGE_TAG
        if request.content.Is(server_api_pb2.SignedCollectorPrepareRequest.DESCRIPTOR):
            extracted_content = server_api_pb2.SignedCollectorPrepareRequest()
            tag = COLLECTOR_PREPARE_MESSAGE_TAG
        if request.content.Is(server_api_pb2.SignedCommitRequest.DESCRIPTOR):
            extracted_content = server_api_pb2.SignedCommitRequest()
            tag = COMMIT_MESSAGE_TAG
        if request.content.Is(server_api_pb2.SignedCollectorCommitRequest.DESCRIPTOR):
            extracted_content = server_api_pb2.SignedCollectorCommitRequest()
            tag = COLLECTOR_COMMIT_MESSAGE_TAG
        if request.content.Is(server_api_pb2.SignedViewChangeRequest.DESCRIPTOR):
            extracted_content = server_api_pb2.SignedViewChangeRequest()
            tag = VIEW_CHANGE_MESSAGE_TAG
        if request.content.Is(server_api_pb2.SignedNewViewRequest.DESCRIPTOR):
            extracted_content = server_api_pb2.SignedNewViewRequest()
            tag = NEW_VIEW_MESSAGE_TAG
        if request.content.Is(server_api_pb2.SignedClientRequestQuery.DESCRIPTOR):
            extracted_content = server_api_pb2.SignedClientRequestQuery()
            tag = CLIENT_REQUEST_QUERY
        if request.content.Is(server_api_pb2.SignedClientRequestQueryResponse.DESCRIPTOR):
            extracted_content = server_api_pb2.SignedClientRequestQueryResponse()
            tag = CLIENT_REQUEST_QUERY_RESPONSE
        request.content.Unpack(extracted_content)
        return extracted_content, tag

    def process_one_request(self, new_request):
        content, tag = self.extract_request_content(new_request)
        if tag == CLIENT_MESSAGE_TAG:
            self.state.process_client_request(new_request, content)
        if tag == READ_ONLY_MESSAGE_TAG:
            self.state.process_read_only_request(content)
        if tag == PRE_PREPARE_MESSAGE_TAG:
            self.state.process_pre_prepare_request(content)
        if tag == PREPARE_MESSAGE_TAG:
            self.state.process_prepare_request(content)
        if tag == COLLECTOR_PREPARE_MESSAGE_TAG:
            self.state.process_collector_prepare_request(content)
        if tag == COMMIT_MESSAGE_TAG:
            self.state.process_commit_request(content)
        if tag == COLLECTOR_COMMIT_MESSAGE_TAG:
            self.state.process_collector_commit_request(content)
        if tag == VIEW_CHANGE_MESSAGE_TAG:
            self.state.process_view_change_request(content)
        if tag == NEW_VIEW_MESSAGE_TAG:
            self.state.process_new_view_request(content)
        if tag == CLIENT_REQUEST_QUERY:
            self.state.process_client_request_query(content)
        if tag == CLIENT_REQUEST_QUERY_RESPONSE:
            self.state.process_client_request_query_response(content)

    def process_requests(self):
        while True:
            new_request = None
            with self.queue_lock:
                try:
                    if not self.request_queue.empty():
                        new_request = self.request_queue.get()
                except:
                    print("Error in reading from queue")
            if new_request is not None:
                with self.state.server_state_lock:
                    if self.state.is_enable():
                        self.process_one_request(new_request)
