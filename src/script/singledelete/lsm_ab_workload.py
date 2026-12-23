#!/usr/bin/env python3
"""A fixed, repeatable amount of RADOS I/O for comparing RocksDB statistics
between builds or settings (for example single deletes off and on).

Every worker has its own seed, objects and op count, so two runs issue the
same ops; only their interleaving differs. Two kinds of object:

  block   rbd-like: OBJ_SIZE objects mostly overwritten in 4K pieces
  small   up to 64K, created, rewritten, given xattrs and (where the pool
          has omap) omap keys, and deleted and recreated often

usage: lsm_ab_workload.py --pools rep,ecp [--omap-pools rep] [options]
       lsm_ab_workload.py --dry-run ...   count the ops, no cluster
"""

import argparse
import collections
import multiprocessing
import random
import sys
import time

BLOCK = 4096

OPS = [
    # name, weight
    ("block_write4k", 30),
    ("block_write64k", 6),
    ("block_read", 6),
    ("small_writefull", 10),
    ("small_write", 8),
    ("small_delete", 8),
    ("small_read", 6),
    ("small_setxattr", 6),
    ("small_rmxattr", 2),
    ("small_omap_set", 8),
    ("small_omap_rm", 5),
    ("small_truncate", 3),
    ("block_truncate", 2),
]


def worker(args, wid, results):
    start = time.time()
    try:
        counts = run_worker(args, wid)
        results.put((wid, time.time() - start, counts, None))
    except Exception as e:
        results.put((wid, time.time() - start, {}, repr(e)))
        raise


def run_worker(args, wid):
    rng = random.Random(args.seed * 1000 + wid)
    names, weights = zip(*OPS)
    pools = args.pools.split(",")
    omap_pools = set(args.omap_pools.split(",")) if args.omap_pools else set()
    counts = collections.Counter()
    cluster = ioctxs = None
    if not args.dry_run:
        import rados
        cluster = rados.Rados(conffile=args.conf or "")
        cluster.connect()
        ioctxs = {p: cluster.open_ioctx(p) for p in pools}
    small_exists = {}
    small_keys = collections.defaultdict(set)
    small_attrs = collections.defaultdict(set)
    start = time.time()
    step = max(1, args.ops // 10)
    for n in range(args.ops):
        pool = rng.choice(pools)
        op = rng.choices(names, weights)[0]
        if op.startswith("small_omap") and pool not in omap_pools:
            op = "small_write"
        if op.startswith("block"):
            oid = f"w{wid}-block-{rng.randrange(args.block_objects)}"
        else:
            oid = f"w{wid}-small-{rng.randrange(args.small_objects)}"
        key = (pool, oid)
        if op.startswith("small") and op != "small_writefull" and not small_exists.get(key):
            # deleted or never written: the next op recreates it
            op = "small_writefull"
        if op == "block_write4k":
            off = rng.randrange(args.obj_size // BLOCK) * BLOCK
            data = rng.randbytes(BLOCK)
        elif op == "block_write64k":
            off = rng.randrange(args.obj_size // (16 * BLOCK)) * 16 * BLOCK
            data = rng.randbytes(16 * BLOCK)
        elif op == "small_writefull":
            data = rng.randbytes(rng.randrange(1, 17) * BLOCK)
        elif op == "small_write":
            off = rng.randrange(16) * BLOCK
            data = rng.randbytes(BLOCK)
        elif op in ("block_truncate", "small_truncate"):
            size = rng.randrange(args.obj_size if op == "block_truncate" else 16 * BLOCK)
        elif op == "small_setxattr":
            attr = f"a{rng.randrange(8)}"
            data = rng.randbytes(rng.randrange(1, 256))
        elif op == "small_rmxattr":
            attr = f"a{rng.randrange(8)}"
        elif op == "small_omap_set":
            kv = {f"k{rng.randrange(64):02d}": rng.randbytes(rng.randrange(1, 128))
                  for _ in range(rng.randrange(1, 11))}
        elif op == "small_omap_rm":
            rm = [f"k{rng.randrange(64):02d}" for _ in range(rng.randrange(1, 6))]
        counts[op] += 1
        if not args.dry_run:
            io = ioctxs[pool]
            try:
                if op in ("block_write4k", "block_write64k", "small_write"):
                    io.write(oid, data, off)
                elif op == "small_writefull":
                    io.write_full(oid, data)
                elif op in ("block_read", "small_read"):
                    io.read(oid, BLOCK, 0)
                elif op == "small_delete":
                    io.remove_object(oid)
                elif op in ("block_truncate", "small_truncate"):
                    io.trunc(oid, size)
                elif op == "small_setxattr":
                    io.set_xattr(oid, attr, data)
                elif op == "small_rmxattr":
                    io.rm_xattr(oid, attr)
                elif op == "small_omap_set":
                    with rados.WriteOpCtx() as w:
                        io.set_omap(w, tuple(kv), tuple(kv.values()))
                        io.operate_write_op(w, oid)
                elif op == "small_omap_rm":
                    with rados.WriteOpCtx() as w:
                        io.remove_omap_keys(w, tuple(rm))
                        io.operate_write_op(w, oid)
            except (rados.ObjectNotFound, rados.NoData):
                # a block object not written yet, an absent xattr or key
                counts["enoent"] += 1
        if op == "small_writefull":
            small_exists[key] = True
        elif op == "small_delete":
            small_exists[key] = False
        if (n + 1) % step == 0 and wid == 0:
            print(f"worker 0: {n + 1}/{args.ops} ops, {time.time() - start:.0f}s", flush=True)
    if cluster:
        for io in ioctxs.values():
            io.close()
        cluster.shutdown()
    return dict(counts)


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--pools", required=True)
    ap.add_argument("--omap-pools", default="")
    ap.add_argument("--workers", type=int, default=16)
    ap.add_argument("--ops", type=int, default=100000, help="ops per worker")
    ap.add_argument("--block-objects", type=int, default=64, help="per worker")
    ap.add_argument("--small-objects", type=int, default=1000, help="per worker")
    ap.add_argument("--obj-size", type=int, default=1 << 20)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--conf", default=None)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    results = multiprocessing.Queue()
    procs = [multiprocessing.Process(target=worker, args=(args, w, results))
             for w in range(args.workers)]
    start = time.time()
    for p in procs:
        p.start()
    done = [results.get() for _ in procs]
    for p in procs:
        p.join()
    elapsed = time.time() - start
    total = collections.Counter()
    errors = []
    for wid, _, c, err in done:
        total.update(c)
        if err:
            errors.append(f"worker {wid}: {err}")
    bad = errors or [p.exitcode for p in procs if p.exitcode]
    ops = args.workers * args.ops
    print(f"seed {args.seed}: {ops} ops by {args.workers} workers in {elapsed:.0f}s "
          f"({ops / elapsed:.0f} ops/s)")
    for op, n in sorted(total.items()):
        print(f"  {op} {n}")
    for e in errors:
        print(f"FAILED {e}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
