import sys
import csv
import multiprocessing
import threading
import time
import metis
import networkx as nx

# submit
from utils.server_utils import ServerState
from utils.runner_utils import RunnerState
from concurrent import futures
import grpc

from google.protobuf import empty_pb2
from generated.server.v1 import server_api_pb2, server_api_pb2_grpc
from generated.runner.v1 import runner_api_pb2, runner_api_pb2_grpc
from generated.common.v1 import types_pb2

from services.server_services.request_process_service import RequestProcessService
from services.runner_services.runner_service import RunnerService

TEST_CASE_PATH_ARG_INDEX = 1

SYSTEM_F_VALUE = 2
CLUSTER_CNT = 5
CLUSTER_SIZE = 2 * SYSTEM_F_VALUE + 1
SERVER_CNT = CLUSTER_SIZE * CLUSTER_CNT
RUNNER_CNT = 4
DATA_ITEM_CNT = 9000
RESHARD_TNX_CNT = 20

DEFAULT_VALUE = 10

SERVER_MAX_WORKER = 20
SERVER_BASE_PORTS = 50000

PRINT_DB_COMMAND = 1
PRINT_BALANCE_COMMAND = 2
PRINT_VIEW_COMMAND = 3
PRINT_PERFORMANCE = 4

CLIENT_MESSAGE_TAG = "REQUEST"


def run_server(server_ind, cluster_ind, clusters_size, cluster_cnt, server_port, server_ports, runner_ports,
               data_item_cluster_info):
    server_state = ServerState(server_ind, cluster_ind, clusters_size, cluster_cnt, server_port, server_ports,
                               runner_ports, data_item_cluster_info, SYSTEM_F_VALUE)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=SERVER_MAX_WORKER))

    server_api_pb2_grpc.add_RequestProcessServiceServicer_to_server(RequestProcessService(server_state), server)

    server.add_insecure_port(f"[::]:{server_port}")

    server.start()
    server.wait_for_termination()


def initialize_servers(cluster_cnt, clusters_size, server_cnt, server_ports, runner_ports, data_item_cluster_info):
    server_procs = []
    for new_server_ind in range(server_cnt):
        new_server_port = SERVER_BASE_PORTS + new_server_ind
        cluster_ind = new_server_ind // clusters_size
        server_procs.append(
            multiprocessing.Process(target=run_server,
                                    args=(new_server_ind, cluster_ind, clusters_size, cluster_cnt, new_server_port,
                                          server_ports, runner_ports, data_item_cluster_info)))
        server_procs[new_server_ind].start()
    return server_procs


def start_runners(runner_ind, runner_port, server_ports, clusters_cnt, clusters_size, data_item_cluster_info):
    runner_state = RunnerState(runner_ind, server_ports, clusters_cnt, clusters_size, data_item_cluster_info)
    runner = grpc.server(futures.ThreadPoolExecutor(max_workers=SERVER_MAX_WORKER))
    runner_api_pb2_grpc.add_RunnerServiceServicer_to_server(RunnerService(runner_state), runner)

    runner.add_insecure_port(f"[::]:{runner_port}")

    runner.start()
    runner.wait_for_termination()


def initialize_runners(runner_base_port, runner_cnt, server_ports, clusters_cnt, clusters_size, data_item_cluster_info):
    runner_procs = []
    for new_runner_ind in range(runner_cnt):
        new_runner_port = runner_base_port + new_runner_ind

        runner_procs.append(
            multiprocessing.Process(target=start_runners,
                                    args=(
                                        new_runner_ind, new_runner_port, server_ports, clusters_cnt, clusters_size,
                                        data_item_cluster_info)))
        runner_procs[new_runner_ind].start()
    return runner_procs


def initialize_main_runner_stubs(runner_ports):
    main_runner_stubs = []
    for runner_port in runner_ports:
        runner_channel = grpc.insecure_channel(f"localhost:{runner_port}")
        runner_stub = runner_api_pb2_grpc.RunnerServiceStub(runner_channel)
        main_runner_stubs.append(runner_stub)
    return main_runner_stubs


def initialize_main_server_stubs(server_ports):
    main_server_stubs = []
    for server_port in server_ports:
        server_channel = grpc.insecure_channel(f"localhost:{server_port}")
        cur_main_stub = server_api_pb2_grpc.RequestProcessServiceStub(server_channel)
        main_server_stubs.append(cur_main_stub)
    return main_server_stubs


def initialize_system(clusters_cnt, clusters_size, server_cnt, runner_cnt, data_item_cnt, data_item_cluster_info):
    server_ports = [SERVER_BASE_PORTS + server_ind for server_ind in range(server_cnt)]
    runner_base_port = SERVER_BASE_PORTS + server_cnt + 1
    runner_ports = [runner_base_port + runner_ind for runner_ind in range(runner_cnt)]

    server_procs = initialize_servers(clusters_cnt, clusters_size, server_cnt, server_ports, runner_ports,
                                      data_item_cluster_info)
    print("All servers have been started...")

    runner_procs = initialize_runners(runner_base_port, runner_cnt, server_ports, clusters_cnt, clusters_size,
                                      data_item_cluster_info)
    print("All Runners have been started...")

    main_runner_stubs = initialize_main_runner_stubs(runner_ports)
    print("Main Runner Stubs Created...")

    main_server_stubs = initialize_main_server_stubs(server_ports)
    print("Main Server Stubs Created...")

    return server_procs, runner_procs, main_runner_stubs, main_server_stubs


# Test Runner


def generate_transaction(transaction_string):
    transaction_string = transaction_string.replace("(", "")
    transaction_string = transaction_string.replace(")", "")
    transaction_string = transaction_string.replace(" ", "")

    if "," not in transaction_string:
        sender_id = int(transaction_string)
        new_transaction = types_pb2.Transaction(sender_id=sender_id, receiver_id=-1, amount=-1)
        return new_transaction

    sender_id_str, receiver_id_str, amount_str = transaction_string.split(",")
    sender_id = int(sender_id_str)
    receiver_id = int(receiver_id_str)
    amount = int(amount_str)
    new_transaction = types_pb2.Transaction(sender_id=sender_id, receiver_id=receiver_id, amount=amount)
    return new_transaction


def generate_testcase_info_list(test_case_file_path):
    test_case_list = {}
    last_set_number = 1
    with open(test_case_file_path, "r") as test_file:
        reader = csv.DictReader(test_file)
        cur_transaction_list = []

        for row in reader:
            set_number = row['Set Number'].rstrip()
            transaction_string = row['Transactions'].rstrip()
            live_nodes = list(row['Live Nodes'].rstrip())

            if set_number != "":
                if len(cur_transaction_list) != 0:
                    test_case_list[last_set_number][0].append(cur_transaction_list)
                last_set_number = int(set_number)
                test_case_list[last_set_number] = [[], []]
                cur_transaction_list = []

            if transaction_string[0] == "F" or transaction_string[0] == "R":
                if len(cur_transaction_list) != 0:
                    test_case_list[last_set_number][0].append(cur_transaction_list)
                    cur_transaction_list = []
                transaction_string = transaction_string.replace("(", " ")
                transaction_string = transaction_string.replace(")", "")
                transaction_string = transaction_string.replace("n", "")
                new_transaction = transaction_string.split(" ")
                new_transaction[1] = int(new_transaction[1]) - 1
                test_case_list[last_set_number][0].append(new_transaction)
                continue

            new_transaction = generate_transaction(transaction_string)
            cur_transaction_list.append(new_transaction.SerializeToString())

            if len(live_nodes) != 0:
                tmp = ""
                for el in live_nodes:
                    if "1" <= el <= "9":
                        tmp += el
                    elif tmp != "":
                        test_case_list[last_set_number][1].append(int(tmp) - 1)
                        tmp = ""

        if len(cur_transaction_list) != 0:
            test_case_list[last_set_number][0].append(cur_transaction_list)

    return test_case_list, last_set_number


# End of Test Runner

def process_get_db_command(main_server_stubs):
    data_store = ""
    for server_ind in range(len(main_server_stubs)):
        server_stub = main_server_stubs[server_ind]
        server_db = server_stub.GetDatabase(empty_pb2.Empty()).result
        data_store += f"Server {server_ind + 1}: {server_db}\n"
    print(data_store)


def process_get_balance_command(x, main_server_stubs):
    result = ""
    for server_stub in main_server_stubs:
        server_res = server_stub.GetBalance(server_api_pb2.IntegerMessage(data_item_ind=x)).result
        if server_res != "":
            result += server_res + "\n"
    result += "-----------"
    print(result)


def process_get_view_command(x, main_server_stubs):
    result = main_server_stubs[x - 1].GetNewViewLog(empty_pb2.Empty()).result
    print(f"Node {x} Received New View Messages:")
    print(result)

def process_get_performance(main_runner_stubs, total_time):
    total_latency = 0.0
    successful_transactions_cnt = 0
    for runner_stub in main_runner_stubs:
        result = runner_stub.GetPerformanceMetric(empty_pb2.Empty())
        total_latency += result.latency
        successful_transactions_cnt += result.successful_transactions_cnt
    throughput = successful_transactions_cnt / total_time
    average_latency = total_latency / successful_transactions_cnt
    print(f"Throughput = {throughput} \nAverage Latency = {average_latency}\n")
    print("--------------")

def process_user_command(user_command, main_server_stubs, main_runner_stubs, total_time):
    if user_command == PRINT_DB_COMMAND:
        process_get_db_command(main_server_stubs)
    if user_command == PRINT_BALANCE_COMMAND:
        x = int(input("Enter Data Item Number: "))
        process_get_balance_command(x, main_server_stubs)
    if user_command == PRINT_VIEW_COMMAND:
        x = int(input("Enter Server Number: "))
        process_get_view_command(x, main_server_stubs)
    if user_command == PRINT_PERFORMANCE:
        process_get_performance(main_runner_stubs, total_time)


def listen_for_queries(main_server_stubs, main_runner_stubs, total_time):
    while True:
        print(
            "Enter one the following commands:\n1- PrintDB\n2- Print Balance\n3- Print View\n4- Print Performance\n5- Execute Another Set\n")
        user_command = int(input())
        if user_command == 5:
            break
        else:
            process_user_command(user_command, main_server_stubs, main_runner_stubs, total_time)


def reset_all_servers(main_server_stubs):
    for cur_server_stub in main_server_stubs:
        cur_server_stub.ResetServer(empty_pb2.Empty())


def calculate_transaction_list_start_end_pos(runner_ind, total_transactions, base_transaction_cnt,
                                             remaining_transactions):
    start_pos = 0
    for cur_runner_ind in range(runner_ind):
        start_pos += base_transaction_cnt
        if cur_runner_ind <= remaining_transactions:
            start_pos += 1
    if start_pos >= total_transactions:
        return (-1, -1)

    end_pos = start_pos + base_transaction_cnt
    if runner_ind <= remaining_transactions:
        end_pos += 1
    return (start_pos, end_pos)


def execute_transaction_division(transaction_list, runner_ind, runners_cnt, runner_stub):
    total_transactions = len(transaction_list)
    base_transaction_cnt = total_transactions // runners_cnt
    remaining_transactions = (total_transactions % runners_cnt) - 1

    start_pos, end_pos = calculate_transaction_list_start_end_pos(runner_ind, total_transactions, base_transaction_cnt,
                                                                  remaining_transactions)
    if start_pos == -1:
        print(f"Runner {runner_ind} has executed all transactions...")
        return

    deserialized_transactions = []
    for transaction_ind in range(start_pos, end_pos):
        cur_transaction = types_pb2.Transaction()
        cur_transaction.ParseFromString(transaction_list[transaction_ind])
        deserialized_transactions.append(cur_transaction)

    runner_stub.SendTransactionList(
        runner_api_pb2.TransactionList(transaction_list=deserialized_transactions))

    for response in runner_stub.WatchTransactionListProcess(empty_pb2.Empty()):
        if response.status:
            print(f"Runner {runner_ind} has executed all transactions...")
            break


def execute_transaction_list(transaction_list, runner_cnt, main_runner_stubs):
    threads = []
    for runner_ind in range(runner_cnt):
        new_runner_thread = threading.Thread(target=execute_transaction_division,
                                             args=(
                                                 transaction_list, runner_ind, runner_cnt,
                                                 main_runner_stubs[runner_ind]))
        threads.append(new_runner_thread)
        new_runner_thread.start()
    for runner_thread in threads:
        runner_thread.join()


def execute_servers_config(server_config, main_stubs):
    command = server_config[0]
    server_ind = server_config[1]
    print("Main is doing server Config...")
    if command == "F":
        main_stubs[server_ind].DeactivateServer(empty_pb2.Empty())
    else:
        main_stubs[server_ind].ActivateServer(empty_pb2.Empty())
    print("Server Configuration is done...")


def enable_live_servers(main_server_stubs, live_nodes):
    for server_ind in range(len(main_server_stubs)):
        if server_ind in live_nodes:
            main_server_stubs[server_ind].ActivateServer(empty_pb2.Empty())

def reshard_servers(transactions_list, main_server_stubs, data_item_cluster_info):
    deserialized_transactions = []
    for sub_transaction in transactions_list:
        if sub_transaction[0] == "F" or sub_transaction[0] == "R":
            continue
        else:
            for cur_transaction in sub_transaction:
                new_transaction = types_pb2.Transaction()
                new_transaction.ParseFromString(cur_transaction)
                deserialized_transactions.append(new_transaction)

    all_write_transactions = []
    for new_transaction in deserialized_transactions:
        if new_transaction.receiver_id != -1:
            all_write_transactions.append(new_transaction)

    if len(all_write_transactions) > RESHARD_TNX_CNT:
        all_write_transactions = all_write_transactions[-RESHARD_TNX_CNT:]

    edge_weight = {}
    all_edges = set()
    all_nodes = set()
    for write_transaction in all_write_transactions:
        sender_id = write_transaction.sender_id - 1
        receiver_id = write_transaction.receiver_id - 1
        all_nodes.add(receiver_id)
        all_nodes.add(receiver_id)
        edge_key_value = (min(sender_id, receiver_id), max(sender_id, receiver_id))
        all_edges.add(edge_key_value)
        if edge_key_value not in edge_weight:
            edge_weight[edge_key_value] = 0
        edge_weight[edge_key_value] += 1

    transaction_graph = nx.Graph()
    for edge in all_edges:
        transaction_graph.add_edge(edge[0], edge[1], weight=edge_weight[edge])

    data_item_ind_list = [0 for i in range(DATA_ITEM_CNT)]
    (_, nodes_data_item_ind_list) = metis.part_graph(transaction_graph, nparts=3)

    tmp_ind = 0
    for data_item_ind in range(len(data_item_ind_list)):
        data_item_ind_list[data_item_ind] = data_item_cluster_info[data_item_ind + 1]
        if data_item_ind in all_nodes:
            data_item_ind_list[data_item_ind] = nodes_data_item_ind_list[tmp_ind]
            tmp_ind += 1

    print("Resharding Done...\n")
    for data_item_ind in range(len(data_item_ind_list)):
        if data_item_ind_list[data_item_ind] != data_item_cluster_info[data_item_ind + 1]:
            print(
                f"({data_item_ind + 1}, {data_item_cluster_info[data_item_ind + 1]}, {data_item_ind_list[data_item_ind]})")
            data_item_cluster_info[data_item_ind + 1] = data_item_ind_list[data_item_ind]
    print("---------------")

    for cur_server_stub in main_server_stubs:
        cur_server_stub.ReshardServer(server_api_pb2.ShardInfo(data_item_ind_list=data_item_ind_list))

    return data_item_cluster_info



def main(server_cnt, runner_cnt, data_item_cnt, test_case_file_path, main_runner_stubs, main_server_stubs, data_item_cluster_info):
    test_case_list, test_cnt = generate_testcase_info_list(test_case_file_path)
    transactions_list = None
    while True:
        reset_all_servers(main_server_stubs)
        print("Servers are being reset...")
        time.sleep(5)
        print("Servers Are Ready...")

        if transactions_list is not None:
            reshard_command = int(input("Should Perform Resharding (1 to perform / 0 to continue): "))
            if reshard_command == 1:
                data_item_cluster_info = reshard_servers(transactions_list, main_server_stubs, data_item_cluster_info)

        cur_test_ind = int(input("Enter TestCase Number To Execute (0 for Next Test / -1 to Exit): "))
        if cur_test_ind == -1:
            break
        transactions_list = test_case_list[cur_test_ind][0]
        live_nodes = test_case_list[cur_test_ind][1]
        enable_live_servers(main_server_stubs, live_nodes)

        start_time = time.time()
        for sub_transaction in transactions_list:
            if sub_transaction[0] == "F" or sub_transaction[0] == "R":
                execute_servers_config(sub_transaction, main_server_stubs)
            else:
                execute_transaction_list(sub_transaction, runner_cnt, main_runner_stubs)
            time.sleep(1)
        total_time = time.time() - start_time

        print("All Transactions have been executed...")
        listen_for_queries(main_server_stubs, main_runner_stubs, total_time)


def initialize_range_data_cluster(cluster_cnt, data_item_cnt):
    data_cluster_info = {}
    each_cluster_cnt = data_item_cnt // cluster_cnt

    cur_cluster_ind = 0
    cur_cluster_cnt = 0
    for data_ind in range(1, data_item_cnt + 1):
        data_cluster_info[data_ind] = cur_cluster_ind
        cur_cluster_cnt += 1
        if cur_cluster_cnt == each_cluster_cnt:
            cur_cluster_cnt = 0
            cur_cluster_ind += 1

    return data_cluster_info


if __name__ == "__main__":
    test_case_file_path = sys.argv[TEST_CASE_PATH_ARG_INDEX]

    data_item_cluster_info = initialize_range_data_cluster(CLUSTER_CNT, DATA_ITEM_CNT)
    server_procs, runner_procs, main_runner_stubs, main_server_stubs = initialize_system(CLUSTER_CNT, CLUSTER_SIZE,
                                                                                         SERVER_CNT,
                                                                                         RUNNER_CNT,
                                                                                         DATA_ITEM_CNT,
                                                                                         data_item_cluster_info)
    time.sleep(10)
    print("Stubs are ready")
    main(SERVER_CNT, RUNNER_CNT, DATA_ITEM_CNT, test_case_file_path, main_runner_stubs, main_server_stubs, data_item_cluster_info)

    for server_ind in range(SERVER_CNT):
        if server_procs[server_ind].is_alive():
            server_procs[server_ind].terminate()
    print("Servers have been shut down...")
    for runner_ind in range(RUNNER_CNT):
        if runner_procs[runner_ind].is_alive():
            runner_procs[runner_ind].terminate()
    print("Runners have been shut down...")
