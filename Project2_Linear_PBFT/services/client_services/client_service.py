from queue import Queue
from threading import Lock, Thread
from google.protobuf import empty_pb2
from utils.client_utils import ClientState

from generated.client.v1 import client_api_pb2, client_api_pb2_grpc
from generated.server.v1 import server_api_pb2, server_api_pb2_grpc

class ClientService(client_api_pb2_grpc.ClientServiceServicer):
    def __init__(self, client_state:ClientState):
        self.state = client_state
        self.reply_request_queue = Queue()
        self.reply_queue_lock = Lock()
        self.request_processor_thread = Thread(target=self.process_reply_requests)
        self.request_processor_thread.start()

    def SendReplyResult(self, request, context):
        with self.reply_queue_lock:
            self.reply_request_queue.put(request)
        return empty_pb2.Empty()

    def SendOperationList(self, request, context):
        self.state.add_operations(request.operation_list)
        self.state.run_operations()
        return empty_pb2.Empty()

    def process_one_reply_request(self, signed_reply_request):
        self.state.process_reply_request(signed_reply_request)

    def process_reply_requests(self):
        while True:
            new_signed_reply_request = None
            with self.reply_queue_lock:
                try:
                    if not self.reply_request_queue.empty():
                        new_signed_reply_request = self.reply_request_queue.get()
                except:
                    print("Error in reading from queue")
            if new_signed_reply_request is not None:
                with self.state.client_state_lock:
                    self.process_one_reply_request(new_signed_reply_request)
