import hashlib
from pyspark.sql.functions import *
from pyspark.sql.types import *

# SCHEME FOR ADVANCED FORENSIC LLM ANALYSIS
gold_schema = StructType([
    # BLOCK LEVEL
    StructField("blockHash", StringType(), True),
    StructField("blockTime", LongType(), True),
    # TX IDENTITY
    StructField("txId", StringType(), True),
    StructField("txVersion", IntegerType(), True),
    StructField("txSize", IntegerType(), True),
    StructField("txLocktime", LongType(), True),
    # SEMANTIC / TEXTUAL DATA
    StructField("coinbaseText", StringType(), True),
    StructField("opReturnData", StringType(), True),
    # FINANCIALS (SATOSHIS FOR PRECISION)
    StructField("totalOutputSatoshi", LongType(), True),
    # ARRAYS FOR ADDRESSES AND SCRIPTS
    StructField("outputAddresses", ArrayType(StringType()), True),
    StructField("outputScripts", ArrayType(StringType()), True),
    StructField("outputValues", ArrayType(LongType()), True),
    # FLAGS AND TYPE
    StructField("isSegWit", BooleanType(), True),
    StructField("vinCount", IntegerType(), True),
    StructField("voutCount", IntegerType(), True),
    # RAG OPTIMIZED CONTEXT
    StructField("fullContext", StringType(), True)
])


def read_varint(buffer, cursor):
    """Standard Bitcoin VarInt parser for dynamic pointers."""
    if cursor >= len(buffer):
        return 0, cursor
    fb = buffer[cursor]
    cursor += 1
    if fb < 0xfd:
        return fb, cursor
    elif fb == 0xfd:
        return int.from_bytes(buffer[cursor:cursor + 2], 'little'), cursor + 2
    elif fb == 0xfe:
        return int.from_bytes(buffer[cursor:cursor + 4], 'little'), cursor + 4
    else:
        return int.from_bytes(buffer[cursor:cursor + 8], 'little'), cursor + 8


def parse_natively_to_gold(filepath):
    """
    High-efficiency 'One-Pass' parser for Bitcoin Mainnet.
    Extracts granular TX data bypassing JVM serialization overhead.
    """
    try:
        with open(filepath, 'rb') as f:
            content = f.read()
    except Exception:
        return

    cursor = 0
    magic = b'\xf9\xbe\xb4\xd9'

    while cursor < len(content) - 8:
        if content[cursor:cursor + 4] == magic:
            block_size = int.from_bytes(content[cursor + 4:cursor + 8], 'little')
            block_data = content[cursor + 8: cursor + 8 + block_size]

            if len(block_data) < 80:
                cursor += 8 + block_size
                continue

            header = block_data[:80]
            block_hash = hashlib.sha256(hashlib.sha256(header).digest()).digest()[::-1].hex()
            block_time = int.from_bytes(header[68:72], 'little')

            tx_count, next_ptr = read_varint(block_data, 80)

            for _ in range(tx_count):
                if next_ptr >= len(block_data): break
                tx_start = next_ptr

                version = int.from_bytes(block_data[next_ptr:next_ptr + 4], 'little')
                next_ptr += 4

                is_segwit = False
                if next_ptr + 2 < len(block_data):
                    if block_data[next_ptr] == 0x00 and block_data[next_ptr + 1] == 0x01:
                        is_segwit = True
                        next_ptr += 2

                # INPUTS
                vin_count, next_ptr = read_varint(block_data, next_ptr)
                coinbase_text = ""
                for i in range(vin_count):
                    prev_hash = block_data[next_ptr:next_ptr + 32][::-1].hex()
                    next_ptr += 36
                    script_len, next_ptr = read_varint(block_data, next_ptr)
                    script_sig = block_data[next_ptr:next_ptr + script_len]

                    if prev_hash == "0000000000000000000000000000000000000000000000000000000000000000":
                        coinbase_text = script_sig.decode('ascii', 'ignore').replace('\x00', '')

                    next_ptr += script_len + 4

                # OUTPUTS
                vout_count, next_ptr = read_varint(block_data, next_ptr)
                total_out_satoshi = 0
                out_addresses = []
                out_scripts = []
                out_values = []
                op_return = ""

                for _ in range(vout_count):
                    val = int.from_bytes(block_data[next_ptr:next_ptr + 8], 'little')
                    total_out_satoshi += val
                    out_values.append(val)
                    next_ptr += 8

                    script_len, next_ptr = read_varint(block_data, next_ptr)
                    script_pubkey = block_data[next_ptr:next_ptr + script_len]

                    script_hex = script_pubkey.hex()
                    out_scripts.append(script_hex)

                    # EXTRACT OP_RETURN
                    if script_pubkey.startswith(b'\x6a'):
                        op_return = script_pubkey[2:].decode('ascii', 'ignore').replace('\x00', '')

                    # PSEUDO-PARSER FOR ADDRESSES (Standard PubKeyHash/ScriptHash)
                    # Real address derivation requires ECDSA/bech32 logic
                    out_addresses.append(f"script_{script_hex[:10]}...")

                    next_ptr += script_len

                # WITNESS SKIPPER
                if is_segwit:
                    for _ in range(vin_count):
                        witness_items, next_ptr = read_varint(block_data, next_ptr)
                        for _ in range(witness_items):
                            item_len, next_ptr = read_varint(block_data, next_ptr)
                            next_ptr += item_len

                locktime = int.from_bytes(block_data[next_ptr:next_ptr + 4], 'little')
                next_ptr += 4

                raw_tx = block_data[tx_start:next_ptr]
                tx_id = hashlib.sha256(hashlib.sha256(raw_tx).digest()).digest()[::-1].hex()

                yield (
                    str(block_hash),
                    int(block_time),
                    str(tx_id),
                    int(version),
                    int(len(raw_tx)),
                    int(locktime),
                    str(coinbase_text[:300]),
                    str(op_return[:300]),
                    int(total_out_satoshi),
                    out_addresses,
                    out_scripts,
                    out_values,
                    bool(is_segwit),
                    int(vin_count),
                    int(vout_count),
                    f"TX:{tx_id} in Block:{block_hash}. Out:{total_out_satoshi} sats. Coinbase:{coinbase_text[:50]}"
                )

            cursor += 8 + block_size
        else:
            cursor += 1


def processToSilver(rddPaths, outputPath, spark):
    """Distributed Silver Orchestrator."""
    rdd_rows = rddPaths.flatMap(parse_natively_to_gold)
    df_gold = spark.createDataFrame(rdd_rows, schema=gold_schema)
    df_gold.repartition(40).write.mode("overwrite").parquet(outputPath)