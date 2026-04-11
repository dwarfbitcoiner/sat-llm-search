def getHexField(offset, length, content):
    if not content or len(content) < (offset + length): return None
    return content[offset:offset+length].hex().upper()

def getIntField(offset, length, content):
    if not content or len(content) < (offset + length): return 0
    return int.from_bytes(content[offset:offset+length], byteorder='little')

def reverse_bytes(hex_str):
    if not hex_str: return None
    ba = bytearray.fromhex(hex_str)
    ba.reverse()
    return ba.hex()