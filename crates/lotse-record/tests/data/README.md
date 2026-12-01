# Golden snappy

`xerial.snappy` is the payload of `xerial_payload()` in `src/tests.rs` (twelve lines `record 0000, the same words
again. ` and so on, 420 bytes) framed the way the Java client frames snappy: the magic `\x82SNAPPY\0`, two big-endian
i32 versions (1 and 1), then chunks of a big-endian i32 length and a raw snappy block. kafka-python 3.0.13 writes the
frame through python-snappy 0.7.3 with chunks of 150 bytes, so three of them.

```sh
pip install --break-system-packages kafka-python==3.0.13 python-snappy==0.7.3
python3 -I make.py crates/lotse-record/tests/data
```

with `make.py`:

```python
import sys
from kafka.codec import snappy_encode

payload = b"".join(b"record %04d, the same words again. " % i for i in range(12))
open(sys.argv[1] + "/xerial.snappy", "wb").write(snappy_encode(payload, xerial_compatible=True, xerial_blocksize=150))
```

The test also builds a two-chunk frame by hand and a raw block, as librdkafka writes it.
