from opensearchpy import OpenSearch

client = OpenSearch(hosts=[{'host': 'localhost', 'port': 9200}], timeout=60)
index_name = "bitcoin-transactions-index"

if client.indices.exists(index=index_name):
    client.indices.delete(index=index_name)

index_body = {
    "settings": {
        "index": {
            "knn": True,
            "knn.algo_param.ef_search": 100
        }
    },
    "mappings": {
        "properties": {
            "blockHash": { "type": "keyword" },
            "blockTime": { "type": "date", "format": "epoch_second" },
            "txId": { "type": "keyword" },
            "txVersion": { "type": "integer" },
            "txSize": { "type": "integer" },
            "txLocktime": { "type": "long" },
            "coinbaseText": { "type": "text" },
            "opReturnData": { "type": "text" },
            "totalOutputSatoshi": { "type": "long" },
            "outputAddresses": { "type": "keyword" },
            "outputScripts": { "type": "keyword" },
            "outputValues": { "type": "long" },
            "isSegWit": { "type": "boolean" },
            "vinCount": { "type": "integer" },
            "voutCount": { "type": "integer" },
            "fullContext": { "type": "text" },
            "embedding": {
                "type": "knn_vector",
                "dimension": 384,
                "method": {
                    "name": "hnsw",
                    "space_type": "l2",
                    "engine": "nmslib"
                }
            }
        }
    }
}

client.indices.create(index=index_name, body=index_body)
print(f"Index {index_name} created with all forensic columns.")