import sys
import csv
import multiprocessing
import time
import pandas as pd
import ast
from threading import Thread
import utils.crypto_utils as crypto_utils
from utils.server_utils import ServerState
from utils.client_utils import ClientState
from concurrent import futures
import grpc
from cryptography.hazmat.primitives.asymmetric import dsa

from google.protobuf import empty_pb2

from generated.server.v1 import server_api_pb2, server_api_pb2_grpc
from generated.client.v1 import client_api_pb2, client_api_pb2_grpc
from generated.common.v1 import types_pb2

from services.server_services.request_process_service import RequestProcessService
from services.client_services.client_service import ClientService

TEST_CASE_PATH_ARG_INDEX = 1
SERVER_CNT_COMMAND_ARG_INDEX = 2
CLIENT_CNT_COMMAND_ARG_INDEX = 3

SERVER_MAX_WORKER = 50
SERVER_BASE_PORTS = 8000

SYSTEM_F_VALUE = 2
SERVER_CNT = 3 * SYSTEM_F_VALUE + 1
CLIENT_CNT = 10

PRINT_DB_COMMAND = 1
PRINT_LOG_COMMAND = 2
PRINT_SEQ_COMMAND = 3
PRINT_VIEW_COMMAND = 4


def generate_node_crypto_config_serialized(node_cnt):
    all_node_crypto_info_serialized = []
    all_node_public_key_serialized = []

    for node_ind in range(node_cnt):
        cur_server_private_key = dsa.generate_private_key(key_size=2048)
        cur_server_public_key = cur_server_private_key.public_key()

        serialized_private_key = crypto_utils.serialize_private_key(cur_server_private_key)
        serialized_public_key = crypto_utils.serialize_public_key(cur_server_public_key)

        cur_server_key_tuple = (serialized_private_key, serialized_public_key)
        all_node_crypto_info_serialized.append(cur_server_key_tuple)
        all_node_public_key_serialized.append(serialized_public_key)

    return all_node_crypto_info_serialized, all_node_public_key_serialized


def deserialize_crypto_config(node_crypto_config_serialized, all_servers_public_key_serialized,
                              all_clients_public_key_serialized):
    all_servers_public_key = []
    all_clients_public_key = []

    node_private_key = crypto_utils.deserialize_private_key(node_crypto_config_serialized[0])
    node_public_key = crypto_utils.deserialize_public_key(node_crypto_config_serialized[1])

    for server_public_key_serialized in all_servers_public_key_serialized:
        all_servers_public_key.append(crypto_utils.deserialize_public_key(server_public_key_serialized))

    for client_public_key_serialized in all_clients_public_key_serialized:
        all_clients_public_key.append(crypto_utils.deserialize_public_key(client_public_key_serialized))

    return (node_private_key, node_public_key), all_servers_public_key, all_clients_public_key


def run_server(server_ind, all_servers_port, clients_port, server_crypto_config_serialized,
               all_servers_public_key_serialized, all_clients_public_key_serialized):
    server_port = all_servers_port[server_ind]
    server_crypto_config, all_servers_public_key, all_clients_public_key = deserialize_crypto_config(
        server_crypto_config_serialized, all_servers_public_key_serialized, all_clients_public_key_serialized)

    server_state = ServerState(server_ind, server_port, all_servers_port, server_crypto_config, all_servers_public_key,
                               clients_port, all_clients_public_key, SYSTEM_F_VALUE)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=SERVER_MAX_WORKER))

    server_api_pb2_grpc.add_RequestProcessServiceServicer_to_server(RequestProcessService(server_state), server)

    server.add_insecure_port(f"[::]:{server_port}")

    server.start()
    server.wait_for_termination()


def initialize_servers(server_cnt, all_server_ports, client_ports, all_servers_crypto_config_serialized,
                       all_servers_public_key_serialized, all_clients_public_key_serialized):
    server_procs = []
    server_stubs = []
    for new_server_ind in range(server_cnt):
        new_server_crypto_config_serialized = all_servers_crypto_config_serialized[new_server_ind]
        server_procs.append(
            multiprocessing.Process(target=run_server,
                                    args=(new_server_ind, all_server_ports, client_ports,
                                          new_server_crypto_config_serialized, all_servers_public_key_serialized,
                                          all_clients_public_key_serialized)))
        server_procs[new_server_ind].start()

    time.sleep(5)

    for server_ind in range(server_cnt):
        server_port = all_server_ports[server_ind]
        server_channel = grpc.insecure_channel(f"localhost:{server_port}")
        server_stub = server_api_pb2_grpc.RequestProcessServiceStub(server_channel)
        server_stubs.append(server_stub)

    return server_procs, server_stubs


def run_client(client_ind, client_port, server_ports, client_crypto_config_serialized,
               all_clients_public_key_serialized, all_servers_public_key_serialized):
    client_crypto_config, all_servers_public_key, _ = deserialize_crypto_config(
        client_crypto_config_serialized, all_servers_public_key_serialized, all_clients_public_key_serialized)
    client_state = ClientState(client_ind, server_ports, client_crypto_config, all_servers_public_key, SYSTEM_F_VALUE)
    client = grpc.server(futures.ThreadPoolExecutor(max_workers=SERVER_MAX_WORKER))
    client_api_pb2_grpc.add_ClientServiceServicer_to_server(ClientService(client_state), client)

    client.add_insecure_port(f"[::]:{client_port}")

    client.start()
    client.wait_for_termination()


def initialize_clients(client_base_port, client_cnt, server_ports, all_clients_crypto_config_serialized,
                       all_clients_public_key_serialized, all_servers_public_key_serialized):
    client_procs = []

    for new_client_ind in range(client_cnt):
        new_client_port = client_base_port + new_client_ind
        new_client_crypto_config_serialized = all_clients_crypto_config_serialized[new_client_ind]

        client_procs.append(
            multiprocessing.Process(target=run_client,
                                    args=(
                                        new_client_ind, new_client_port, server_ports,
                                        new_client_crypto_config_serialized,
                                        all_clients_public_key_serialized, all_servers_public_key_serialized)))
        client_procs[new_client_ind].start()

    time.sleep(5)

    return client_procs


def initialize_system(server_cnt, client_cnt):
    server_ports = [SERVER_BASE_PORTS + server_ind for server_ind in range(server_cnt)]
    client_base_port = SERVER_BASE_PORTS + server_cnt + 1
    client_ports = [client_base_port + client_ind for client_ind in range(client_cnt)]

    all_servers_crypto_config_serialized, all_servers_public_key_serialized = generate_node_crypto_config_serialized(
        server_cnt)

    all_clients_crypto_config_serialized, all_clients_public_key_serialized = generate_node_crypto_config_serialized(
        client_cnt)

    server_procs, server_stubs = initialize_servers(server_cnt, server_ports, client_ports,
                                                    all_servers_crypto_config_serialized,
                                                    all_servers_public_key_serialized,
                                                    all_clients_public_key_serialized)
    print("All servers have been started...")

    time.sleep(5)

    client_procs = initialize_clients(client_base_port, client_cnt, server_ports,
                                      all_clients_crypto_config_serialized,
                                      all_clients_public_key_serialized,
                                      all_servers_public_key_serialized)
    print("All clients have been started...")

    return server_procs, client_procs, server_stubs


# TestCase Runner

def generate_operation(transaction):
    transaction = transaction.replace("(", "")
    transaction = transaction.replace(")", "")
    transaction = transaction.replace(" ", "")

    if len(transaction) == 1:
        sender_name = transaction[0]
        sender_id = ord(sender_name) - ord("A")
        new_operation = types_pb2.Operation(sender_id=sender_id, receiver_id=-1, amount=-1)
        return new_operation

    sender_name, receiver_name, amount_str = transaction.split(",")
    sender_id = ord(sender_name) - ord("A")
    receiver_id = ord(receiver_name) - ord("A")
    amount = int(amount_str)
    new_operation = types_pb2.Operation(sender_id=sender_id, receiver_id=receiver_id, amount=amount)
    return new_operation


def generate_testcase_info_list(test_case_file_path):
    test_case_list = {}
    last_set_number = 1
    with open(test_case_file_path, "r") as test_file:
        reader = csv.DictReader(test_file)

        for row in reader:
            set_number = row['Set Number'].rstrip()
            transaction = row['Transactions'].rstrip()
            live_nodes = list(row['Live'].rstrip())
            byzantine_nodes = list(row['Byzantine'].rstrip())
            attack = row['Attack']

            if set_number != "":
                last_set_number = int(set_number)
                test_case_list[last_set_number] = [{}, [], [], [0, 0, 0, [], []]]

            new_operation = generate_operation(transaction)
            if new_operation.sender_id not in test_case_list[last_set_number][0]:
                test_case_list[last_set_number][0][new_operation.sender_id] = []
            test_case_list[last_set_number][0][new_operation.sender_id].append(new_operation.SerializeToString())

            if len(live_nodes) != 0:
                for el in live_nodes:
                    if "1" <= el <= "7":
                        test_case_list[last_set_number][1].append(int(el) - 1)

            if len(byzantine_nodes) != 0:
                for el in byzantine_nodes:
                    if "1" <= el <= "7":
                        test_case_list[last_set_number][2].append(int(el) - 1)

            if attack != "":
                attack = attack.replace("[", "")
                attack = attack.replace("]", "")
                attack_list = attack.split(";")
                if "sign" in attack:
                    test_case_list[last_set_number][3][0] = 1
                if "crash" in attack:
                    test_case_list[last_set_number][3][1] = 1
                if "time" in attack:
                    test_case_list[last_set_number][3][2] = 1

                if "dark" in attack:
                    for el in attack_list:
                        el_2 = el.replace(" ", "")
                        if el_2[0:4] != "dark":
                            continue
                        for c in el_2:
                            if "1" <= c <= "7":
                                test_case_list[last_set_number][3][3].append(int(c) - 1)

                if "equi" in attack:
                    for el in attack_list:
                        el_2 = el.replace(" ", "")
                        if el_2[0:4] != "equi":
                            continue
                        for c in el_2:
                            if "1" <= c <= "7":
                                test_case_list[last_set_number][3][4].append(int(c) - 1)

    return test_case_list, last_set_number


def reset_all_servers(server_stubs):
    for cur_server_stub in server_stubs:
        cur_server_stub.Reset(empty_pb2.Empty())


def enable_live_servers(server_stubs, all_live_servers, all_byz_servers, attack_list):
    for live_server_id in all_live_servers:
        is_byz = live_server_id in all_byz_servers
        enable_info = server_api_pb2.EnableInfo(is_byz=is_byz, sign_attack=attack_list[0], crash_attack=attack_list[1],
                                                time_attack=attack_list[2], dark_attack=attack_list[3],
                                                equivocation_attack=attack_list[4])
        server_stubs[live_server_id].Enable(enable_info)


def process_get_db_command(all_server_stubs):
    data_store = ""
    for server_ind in range(len(all_server_stubs)):
        server_stub = all_server_stubs[server_ind]
        server_db = server_stub.GetDatabase(empty_pb2.Empty()).result
        data_store += f"Server {server_ind + 1}: {server_db}\n"
    print(data_store)


def process_get_log_command(all_server_stubs, server_ind):
    server_stub = all_server_stubs[server_ind]
    log = server_stub.GetLog(empty_pb2.Empty()).result
    print(log)


def process_get_seq_info(all_server_stubs, seq_num):
    result = ""
    for server_ind in range(len(all_server_stubs)):
        server_stub = all_server_stubs[server_ind]
        seq_info = server_stub.GetSeqInfo(server_api_pb2.SeqInfo(seq_num=seq_num)).result
        result += f"Server {server_ind + 1}: {seq_info}\n"
    print(result)


def process_get_view_info(all_server_stubs):
    all_view_logs = ""
    for server_ind in range(len(all_server_stubs)):
        server_stub = all_server_stubs[server_ind]
        server_new_view_logs = server_stub.GetView(empty_pb2.Empty()).result
        all_view_logs += f"Server {server_ind + 1}: \n {server_new_view_logs}\n"
    print(all_view_logs)


def process_user_command(all_server_stubs, user_command):
    if user_command == PRINT_DB_COMMAND:
        process_get_db_command(all_server_stubs)
    if user_command == PRINT_LOG_COMMAND:
        server_ind = int(input("Enter Server Number: ")) - 1
        process_get_log_command(all_server_stubs, server_ind)
    if user_command == PRINT_SEQ_COMMAND:
        seq_number = int(input("Enter Sequence Number: "))
        process_get_seq_info(all_server_stubs, seq_number)
    if user_command == PRINT_VIEW_COMMAND:
        process_get_view_info(all_server_stubs)


def listen_for_queries(all_server_stubs):
    while True:
        print("Enter one the following commands:\n1- PrintDB\n2- PrintLog\n3- Print Status\n4- Print View\n5- Execute Another Set\n")
        user_command = int(input())
        if user_command == 5:
            break
        else:
            process_user_command(all_server_stubs, user_command)


def send_transactions_to_clients(test_case_list, cur_test_ind, client_base_port, client_cnt):
    client_stubs = []
    for client_ind in range(client_cnt):
        client_port = client_base_port + client_ind
        client_channel = grpc.insecure_channel(f"localhost:{client_port}")
        client_stub = client_api_pb2_grpc.ClientServiceStub(client_channel)
        client_stubs.append(client_stub)

    client_futures = []
    for client_ind in range(len(client_stubs)):
        client_stub = client_stubs[client_ind]
        client_test_case_operations = []
        if client_ind in test_case_list[cur_test_ind][0]:
            for serialized_operation in test_case_list[cur_test_ind][0][client_ind]:
                deserialized_operation = types_pb2.Operation()
                deserialized_operation.ParseFromString(serialized_operation)
                client_test_case_operations.append(deserialized_operation)
        client_operation_list = client_api_pb2.OperationList(operation_list=client_test_case_operations)
        future = client_stub.SendOperationList.future(client_operation_list)
        client_futures.append(future)
        time.sleep(0.1)

    for f in client_futures:
        try:
            result = f.result()
        except:
            pass
    print("Transaction Execution Finished...")


def main(server_stubs, test_case_file_path, client_cnt):
    test_case_list, test_cnt = generate_testcase_info_list(test_case_file_path)
    client_base_port = SERVER_BASE_PORTS + len(server_stubs) + 1
    while True:
        reset_all_servers(server_stubs)
        time.sleep(5)
        print("Servers Are Ready...")
        cur_test_ind = int(input("Enter TestCase Number To Execute (0 for Next Test / -1 to Exit): "))
        if cur_test_ind == -1:
            break
        print(test_case_list[cur_test_ind][1])
        enable_live_servers(server_stubs, test_case_list[cur_test_ind][1], test_case_list[cur_test_ind][2],
                            test_case_list[cur_test_ind][3])

        exec_proc = multiprocessing.Process(target=send_transactions_to_clients,
                                            args=(test_case_list, cur_test_ind, client_base_port, client_cnt))
        exec_proc.start()
        print("Transaction are being executed, Meanwhile, You can enter your queries")
        listen_for_queries(server_stubs)
        if exec_proc.is_alive():
            exec_proc.terminate()
            print("Execution Proc Terminated...")


if __name__ == "__main__":
    server_cnt = SERVER_CNT
    client_cnt = CLIENT_CNT

    test_case_file_path = sys.argv[TEST_CASE_PATH_ARG_INDEX]
    if len(sys.argv) == 4:
        server_cnt = int(sys.argv[SERVER_CNT_COMMAND_ARG_INDEX])
        client_cnt = int(sys.argv[CLIENT_CNT_COMMAND_ARG_INDEX])

    server_procs, client_procs, server_stubs = initialize_system(server_cnt, client_cnt)
    print("All Servers and Clients have been initialized...")

    main(server_stubs, test_case_file_path, client_cnt)

    for server_ind in range(server_cnt):
        if server_procs[server_ind].is_alive():
            server_procs[server_ind].terminate()
    print("Servers has been shut down...")
    for client_ind in range(client_cnt):
        if client_procs[client_ind].is_alive():
            client_procs[client_ind].terminate()
    print("Client has been shut down...")
