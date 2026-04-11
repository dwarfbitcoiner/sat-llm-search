import os
from pyspark.sql import SparkSession
from opensearchpy import OpenSearch, helpers


def bulk_index_partition(partition):
    """
    Worker-level function. Optimized using functional patterns and lazy evaluation.
    """
    try:
        from sentence_transformers import SentenceTransformer
    except ImportError:
        return

    client = OpenSearch(
        hosts=[{'host': 'localhost', 'port': 9200}],
        timeout=300,
        max_retries=10
    )

    # CPU-bound model initialization
    model = SentenceTransformer('all-MiniLM-L6-v2', device='cpu')

    # Convert partition iterator to a list once to handle small datasets (like limit 10)
    rows = list(partition)
    if not rows:
        return

    # 1. FUNCTIONAL MAP: Extract contexts and generate embeddings
    # We use a smaller batch_size here to ensure even small partitions are processed
    texts = [str(r['fullContext']) for r in rows if r['fullContext']]
    if not texts:
        return

    embeddings = model.encode(texts, batch_size=32, show_progress_bar=False).tolist()

    # 2. FUNCTIONAL MAP: Construct OpenSearch actions
    # Using zip to pair rows with their corresponding embeddings
    def transform_to_action(pair):
        row, embedding = pair
        return {
            "_index": "bitcoin-transactions-index",
            "_source": {
                "blockHash": str(row['blockHash']),
                "blockTime": int(row['blockTime']),
                "txId": str(row['txId']),
                "txVersion": int(row['txVersion']),
                "txSize": int(row['txSize']),
                "txLocktime": int(row['txLocktime']),
                "coinbaseText": str(row['coinbaseText']),
                "opReturnData": str(row['opReturnData']),
                "totalOutputSatoshi": int(row['totalOutputSatoshi']),
                "outputAddresses": list(row['outputAddresses']),
                "outputScripts": list(row['outputScripts']),
                "outputValues": [int(v) for v in row['outputValues']],
                "isSegWit": bool(row['isSegWit']),
                "vinCount": int(row['vinCount']),
                "voutCount": int(row['voutCount']),
                "fullContext": str(row['fullContext']),
                "embedding": embedding
            }
        }

    # Apply transformation using map (Functional Style)
    actions = map(transform_to_action, zip(rows, embeddings))

    # 3. Consume the map/iterator and send to OpenSearch
    helpers.bulk(client, actions, chunk_size=len(rows))


def run_ingest():
    """
    Orchestrate the ingestion bypassing Spark Shuffle to prevent OOM.
    """
    spark = SparkSession.builder \
        .appName("BitcoinForensicIngest") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "8g") \
        .getOrCreate()

    silver_path = "/home/fmgallego/dev/sat-llm-search/data/silver/"

    if not os.path.exists(silver_path):
        return

    df = spark.read.parquet(silver_path)

    # REMOVE limit(10) once tested.
    # foreachPartition is an Action, so it triggers the execution immediately.
    df.rdd.foreachPartition(bulk_index_partition)

    spark.stop()


if __name__ == "__main__":
    run_ingest()