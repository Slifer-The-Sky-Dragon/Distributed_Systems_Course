import random
import numpy as np

SHARD_CNT = 3
DATA_ITEM_CNT = 9000
NODE_CNT = 9

READ_ONLY_TYPE = 0
READ_WRITE_TYPE = 1

INTRA_SHARD = 0
CROSS_SHARD = 1

def exponential_distribution(elements_cnt, s):
    indices = np.arange(elements_cnt)
    weights = np.exp(-s * indices)
    weights /= weights.sum()
    return weights

total = int(input("Enter total number of transactions: "))
rw = float(input("Enter ReadOnly vs ReadWrite Ratio: "))
ic = float(input("Enter intra-shard vs cross-shard Ratio: "))
s = float(input("Enter Skewness Value: "))

shards = [i for i in range(SHARD_CNT)]
shard_weights = exponential_distribution(SHARD_CNT, s)

each_shard_cnt = DATA_ITEM_CNT // SHARD_CNT


shard_elements = {}
shard_elements_weights = {}
for shard_ind in range(SHARD_CNT):
    shard_start = each_shard_cnt * shard_ind
    shard_end = each_shard_cnt * (shard_ind + 1)
    shard_elements[shard_ind] = [i for i in range(shard_start, shard_end)]
    random.shuffle(shard_elements[shard_ind])
    shard_elements_weights[shard_ind] = exponential_distribution(each_shard_cnt, s)

data_item_values = [i for i in range(1, DATA_ITEM_CNT + 1)]
random.shuffle(data_item_values)

result = "Set Number,Transactions,Live Nodes\n"
result += "1"

for i in range(total):
    transaction_type = READ_WRITE_TYPE
    if np.random.random() <= rw:
        transaction_type = READ_ONLY_TYPE

    if transaction_type == READ_ONLY_TYPE:
        shard = np.random.choice(shards, p=shard_weights)
        element = np.random.choice(shard_elements[shard], p=shard_elements_weights[shard])
        result += f",\"({element + 1})\","
    else:
        shard_type = CROSS_SHARD
        if np.random.random() <= ic:
            shard_type = INTRA_SHARD
        if shard_type == CROSS_SHARD:
            selected_shards = np.random.choice(shards, size=2, replace=False, p=shard_weights)
            element_one = np.random.choice(shard_elements[selected_shards[0]], p=shard_elements_weights[selected_shards[0]])
            element_two = np.random.choice(shard_elements[selected_shards[1]], p=shard_elements_weights[selected_shards[1]])
            result += f",\"({element_one + 1}, {element_two + 1}, 1)\","
        else:
            selected_shard = np.random.choice(shards, p=shard_weights)
            elements = np.random.choice(shard_elements[selected_shard], size=2, replace=False, p=shard_elements_weights[selected_shard])
            result += f",\"({elements[0] + 1}, {elements[1] + 1}, 1)\","

    if i == 0:
        tmp = []
        for i in range(1, NODE_CNT + 1):
            tmp.append(f"n{i}")
        result += "\"["+ ",".join(tmp) + "]\"\n"
    else:
        result += "\n"

with open(f"Benchmark_{total}_rw{rw}_ic{ic}_s{s}.csv", "w") as f:
    f.write(result)






