import re,sys
for line in sys.stdin:
    if ' block(s)' in line:
        print(line.strip())
        print("block ID             bytes     replicas  DataNode transfer addresses")
    if 'Live_repl=' in line:
        block = re.search(r'(blk_\d+_\d+) len=(\d+) Live_repl=(\d+)',line)
        print(*block.groups(), *re.findall(r'DatanodeInfoWithStorage\[([^,]+)',line),sep='  ')
