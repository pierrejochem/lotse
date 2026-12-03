# Golden Kafka batches

Kafka v2 record batches written by kafka-python 3.0.13's `DefaultRecordBatchBuilder`, so that
`src/batch/tests.rs` checks the header translation against bytes a Kafka client made, not against this
crate's own idea of them.

| File | What |
| --- | --- |
| `plain.bin` | two records with keys, the first with a header; no producer (id -1, epoch -1, sequence -1) |
| `idempotent.bin` | three records (a null key, a null value) from producer id 7, epoch 1, base sequence 0 |
| `lz4.bin` | five records, the block compressed with LZ4 (Kafka's compression code 3) |
| `gzip.bin` | five records, the block compressed with gzip (code 1) |
| `snappy.bin` | the same five records, the block compressed with raw snappy (code 2; python-snappy 0.7.3) |

`gzip.bin` and `snappy.bin` hold key `key-<i>` and value `"value <i> "` eight times, for i from 0 to 4, written by the same builder
with only the compression code changed (`pip install --break-system-packages python-snappy==0.7.3`). The Java
client's xerial-framed snappy is in `crates/lotse-record/tests/data/`.

All have base offset 0 and partition leader epoch 0, as a producer sends them, and timestamps from
1,764,547,200,000 ms (2025-12-01T00:00:00Z).

To make them again (the files change only if kafka-python or the lz4 module write differently):

```sh
pip install --break-system-packages kafka-python==3.0.13 lz4==4.4.5
python3 -I golden.py crates/lotse-kafka/tests/data
```

with `golden.py`:

```python
import sys
from kafka.record.default_records import DefaultRecordBatchBuilder

out = sys.argv[1]
TS = 1764547200000  # 2025-12-01T00:00:00Z

def write(name, compression, producer_id, producer_epoch, base_sequence, records):
    b = DefaultRecordBatchBuilder(magic=2, compression_type=compression, is_transactional=False,
                                  producer_id=producer_id, producer_epoch=producer_epoch,
                                  base_sequence=base_sequence, batch_size=1 << 20)
    for offset, (ts, key, value, headers) in enumerate(records):
        b.append(offset, timestamp=ts, key=key, value=value, headers=headers)
    with open(f"{out}/{name}", "wb") as f:
        f.write(bytes(b.build()))

two = [(TS, b"k1", b"v1", [("h", b"x")]), (TS + 5, b"k2", b"value two", [])]
write("plain.bin", 0, -1, -1, -1, two)
write("idempotent.bin", 0, 7, 1, 0, [(TS, b"a", b"one", []), (TS + 1, None, b"two", []), (TS + 2, b"c", None, [])])
write("lz4.bin", 3, -1, -1, -1, [(TS + i, b"key-%d" % i, b"lz4 value %d " % i * 8, []) for i in range(5)])
```
