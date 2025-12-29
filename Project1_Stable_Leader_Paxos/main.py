import sys
import csv
import multiprocessing
import time

#submit
from utils.server_utils import ServerState
from utils.client_utils import ClientState
from concurrent import futures
import grpc

from google.protobuf import empty_pb2
from generated.server.v1 import server_api_pb2, server_api_pb2_grpc
from generated.client.v1 import client_api_pb2, client_api_pb2_grpc
from generated.common.v1 import types_pb2

from services.server_services.request_process_service import RequestProcessService
from services.client_services.client_service import ClientService

TEST_CASE_PATH_ARG_INDEX = 1
SERVER_CNT_COMMAND_ARG_INDEX = 2
CLIENT_CNT_COMMAND_ARG_INDEX = 3
SERVER_CNT = 5
CLIENT_CNT = 10
SERVER_MAX_WORKER = 20
SERVER_BASE_PORTS = 50000
SYSTEM_F_VALUE = 2

PRINT_DB_COMMAND = 1
PRINT_LOG_COMMAND = 2
PRINT_SEQ_COMMAND = 3

def run_server(server_ind, server_port, other_servers_port, clients_port):
    server_state = ServerState(server_ind, server_port, other_servers_port, clients_port, SYSTEM_F_VALUE)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=SERVER_MAX_WORKER))

    server_api_pb2_grpc.add_RequestProcessServiceServicer_to_server(RequestProcessService(server_state), server)

    server.add_insecure_port(f"[::]:{server_port}")

    server.start()
    server.wait_for_termination()

def initialize_servers(server_cnt, client_ports):
    server_procs = []
    for new_server_ind in range(server_cnt):
        new_server_port = SERVER_BASE_PORTS + new_server_ind

        other_servers_port_info = {}
        for checking_server_ind in range(server_cnt):
            if checking_server_ind != new_server_ind:
                other_servers_port_info[checking_server_ind] = SERVER_BASE_PORTS + checking_server_ind

        server_procs.append(
            multiprocessing.Process(target=run_server,
                                    args=(new_server_ind, new_server_port, other_servers_port_info, client_ports)))
        server_procs[new_server_ind].start()
    return server_procs

def run_client(client_ind, client_port, server_ports):
    client_state = ClientState(client_ind, server_ports)
    client = grpc.server(futures.ThreadPoolExecutor(max_workers=SERVER_MAX_WORKER))
    client_api_pb2_grpc.add_ClientServiceServicer_to_server(ClientService(client_state), client)

    client.add_insecure_port(f"[::]:{client_port}")

    client.start()
    client.wait_for_termination()

def initialize_clients(client_base_port, client_cnt, server_ports):
    client_procs = []
    for new_client_ind in range(client_cnt):
        new_client_port = client_base_port + new_client_ind

        client_procs.append(
            multiprocessing.Process(target=run_client,
                                    args=(new_client_ind, new_client_port, server_ports, )))
        client_procs[new_client_ind].start()
    return client_procs

def initialize_system(server_cnt, client_cnt):
    server_ports = [SERVER_BASE_PORTS + server_ind for server_ind in range(server_cnt)]
    client_base_port = SERVER_BASE_PORTS + server_cnt + 1
    client_ports = [client_base_port + client_ind for client_ind in range(client_cnt)]

    server_procs = initialize_servers(server_cnt, client_ports)
    print("All servers have been started...")

    client_procs = initialize_clients(client_base_port, client_cnt, server_ports)
    print("All clients have been started...")

    return server_procs, client_procs

def run_transactions(client_cnt, new_transaction_list, not_enough_nodes=False):
    futures = []
    channels = []

    client_base_port = SERVER_BASE_PORTS + server_cnt + 1

    for client_ind in range(client_cnt):
        cur_client_transactions = []
        for cur_transaction in new_transaction_list:
            if client_ind == cur_transaction.sender_id:
                cur_client_transactions.append(cur_transaction)

        if len(cur_client_transactions) == 0:
            continue

        channel = grpc.insecure_channel(f"localhost:{client_base_port + client_ind}")
        client_stub = client_api_pb2_grpc.ClientServiceStub(channel)
        serialized_transaction_list = client_api_pb2.TransactionList(transaction_list=cur_client_transactions)
        future = client_stub.SendTransactionList.future(serialized_transaction_list)
        futures.append(future)

        time.sleep(0.1)

    if not_enough_nodes:
        results = []
    else:
        results = [f.result() for f in futures]

    for channel in channels:
        channel.close()

    return results

def process_get_db_command():
    data_store = ""
    for server_ind in range(server_cnt):
        with grpc.insecure_channel(f"localhost:{SERVER_BASE_PORTS + server_ind}") as channel:
            server_stub = server_api_pb2_grpc.RequestProcessServiceStub(channel)
            server_db = server_stub.GetDatabase(empty_pb2.Empty()).result
            data_store += f"Server {server_ind + 1}: {server_db}\n"
    print(data_store)

def process_get_log_command(server_ind):
    with grpc.insecure_channel(f"localhost:{SERVER_BASE_PORTS + server_ind}") as channel:
        server_stub = server_api_pb2_grpc.RequestProcessServiceStub(channel)
        log = server_stub.GetLog(empty_pb2.Empty()).result
    print(log)

def process_get_seq_info(seq_num):
    result = ""
    for server_ind in range(server_cnt):
        with grpc.insecure_channel(f"localhost:{SERVER_BASE_PORTS + server_ind}") as channel:
            server_stub = server_api_pb2_grpc.RequestProcessServiceStub(channel)
            seq_info = server_stub.GetSeqInfo(server_api_pb2.SeqInfo(seq_num=seq_num)).result
            result += f"Server {server_ind + 1}: {seq_info}\n"
    print(result)

def process_user_command(user_command):
    if user_command == PRINT_DB_COMMAND:
        process_get_db_command()
    if user_command == PRINT_LOG_COMMAND:
        server_ind = int(input("Enter Server Number: ")) - 1
        process_get_log_command(server_ind)
    if user_command == PRINT_SEQ_COMMAND:
        seq_number = int(input("Enter Sequence Number: "))
        process_get_seq_info(seq_number)


def print_user_options(no_decision_flag):
    if no_decision_flag:
        print("\n\nThe system has less than f + 1 nodes! There will be no results! Feel free to execute the next set.\n\n")
    print("Enter one the following commands:\n1- PrintDB\n2- PrintLog\n3- Print Status\n4- Execute Next Set\n")

def process_live_nodes(live_nodes):
    available_server_cnt = 0
    futures = []
    for server_ind in range(server_cnt):
        server_ind_str = str(server_ind + 1)
        with grpc.insecure_channel(f"localhost:{SERVER_BASE_PORTS + server_ind}") as channel:
            server_stub = server_api_pb2_grpc.RequestProcessServiceStub(channel)
            if server_ind_str in live_nodes:
                available_server_cnt += 1
                future = server_stub.ActivateServer.future(empty_pb2.Empty())
            else:
                future = server_stub.DeactivateServer.future(empty_pb2.Empty())
            futures.append(future)
            time.sleep(0.1)
    results = [f.result() for f in futures]
    return available_server_cnt

def process_leader_fail_operation(server_cnt):
    futures = []
    for server_ind in range(server_cnt):
        with grpc.insecure_channel(f"localhost:{SERVER_BASE_PORTS + server_ind}") as channel:
            server_stub = server_api_pb2_grpc.RequestProcessServiceStub(channel)
            future = server_stub.DeactivateLeaderServer.future(empty_pb2.Empty())
            futures.append(future)
            time.sleep(0.1)
    results = [f.result() for f in futures]
    return results

def extract_transaction(transaction):
    transaction = transaction.replace("(", "")
    transaction = transaction.replace(")", "")
    transaction = transaction.replace(" ", "")

    sender_name, receiver_name, amount_str = transaction.split(",")
    sender_ind = ord(sender_name) - ord("A")
    receiver_ind = ord(receiver_name) - ord("A")
    amount = int(amount_str)
    new_transaction = types_pb2.Transaction(sender_id=sender_ind, receiver_id=receiver_ind, amount=amount)
    return new_transaction

def main(client_cnt, server_cnt, test_case_file_path):
    available_nodes_cnt = server_cnt

    with open(test_case_file_path, "r") as test_file:
        reader = csv.DictReader(test_file)
        new_transaction_list = []

        for row in reader:
            set_number = row['Set Number'].rstrip()
            transaction = row['Transactions'].rstrip()
            live_nodes = list(row['Live Nodes'].rstrip())

            if set_number != "":
                set_number = int(set_number)
                print(available_nodes_cnt)
                run_transactions(client_cnt, new_transaction_list, available_nodes_cnt <= SYSTEM_F_VALUE)
                while True:
                    print_user_options(available_nodes_cnt <= SYSTEM_F_VALUE)
                    user_command = int(input())
                    if user_command == 4:
                        break
                    elif user_command == 5:
                        return
                    else:
                        process_user_command(user_command)
                print("Processing New Set of Transactions...")
                time.sleep(0.1)
                new_transaction_list = []

            if len(live_nodes) > 0:
                available_nodes_cnt = process_live_nodes(live_nodes)
            if transaction[0] == "L":
                run_transactions(client_cnt, new_transaction_list, available_nodes_cnt <= SYSTEM_F_VALUE)
                new_transaction_list = []
                process_leader_fail_operation(server_cnt)
                available_nodes_cnt -= 1
            else:
                new_transaction_list.append(extract_transaction(transaction))


if __name__ == "__main__":
    server_cnt = SERVER_CNT
    client_cnt = CLIENT_CNT

    test_case_file_path = sys.argv[TEST_CASE_PATH_ARG_INDEX]
    if len(sys.argv) == 4:
        server_cnt = int(sys.argv[SERVER_CNT_COMMAND_ARG_INDEX])
        client_cnt = int(sys.argv[CLIENT_CNT_COMMAND_ARG_INDEX])

    server_procs, client_procs = initialize_system(server_cnt, client_cnt)

    main(client_cnt, server_cnt, test_case_file_path)

    for server_ind in range(server_cnt):
        if server_procs[server_ind].is_alive():
            server_procs[server_ind].terminate()
    print("Servers has been shut down...")
    for client_ind in range(client_cnt):
        if client_procs[client_ind].is_alive():
            client_procs[client_ind].terminate()
    print("Client has been shut down...")


