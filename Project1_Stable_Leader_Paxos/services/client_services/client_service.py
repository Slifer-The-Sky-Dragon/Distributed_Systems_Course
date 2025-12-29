import grpc
from google.protobuf import empty_pb2
from utils.client_utils import ClientState

from generated.client.v1 import client_api_pb2, client_api_pb2_grpc

def function_call_decorator(func):
    def wrapper(*args, **kwargs):
        print(f"Function {func.__name__} is called.")
        result = func(*args, **kwargs)
        print(f"Function {func.__name__} execution is finished.")
        return result
    return wrapper

class ClientService(client_api_pb2_grpc.ClientServiceServicer):
    def __init__(self, client_state:ClientState):
        self.state = client_state

    def SendRequestResult(self, request, context):
        self.state.process_received_result_from_server(request.b, request.timestamp, request.result_code)
        return empty_pb2.Empty()

    def SendTransactionList(self, request, context):
        self.state.run_transactions(request.transaction_list)
        return empty_pb2.Empty()
