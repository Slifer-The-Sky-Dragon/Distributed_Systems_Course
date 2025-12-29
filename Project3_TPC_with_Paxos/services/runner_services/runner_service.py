from queue import Queue

import grpc
from google.protobuf import empty_pb2
import threading
from threading import Lock

from generated.runner.v1 import runner_api_pb2, runner_api_pb2_grpc

EXECUTION_FINISHED_STATUS = 1

class RunnerService(runner_api_pb2_grpc.RunnerServiceServicer):
    def __init__(self, runner_state):
        self.state = runner_state
        self.transaction_list_status = Queue()

    def process_request_result(self, request):
        self.state.process_received_result_from_server(request.b, request.timestamp, request.result_code)

    def SendRequestResult(self, request, context):
        process_request_thread = threading.Thread(target=self.process_request_result, args=(request,),
                                                     daemon=True)
        process_request_thread.start()
        return empty_pb2.Empty()

    def run_transactions(self, transaction_list):
        self.state.run_transactions(transaction_list)
        self.transaction_list_status.put(EXECUTION_FINISHED_STATUS)

    def SendTransactionList(self, request, context):
        transaction_runner_thread = threading.Thread(target=self.run_transactions, args=(request.transaction_list,),
                                              daemon=True)
        transaction_runner_thread.start()
        return empty_pb2.Empty()

    def WatchTransactionListProcess(self, request, context):
        while True:
            status = self.transaction_list_status.get()
            yield runner_api_pb2.RunnerResponse(status=status)
            if status == EXECUTION_FINISHED_STATUS:
                return

    def GetPerformanceMetric(self, request, context):
        return self.state.get_performance_metric()
