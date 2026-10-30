#!/usr/bin/env python3
import os
import sys
import redis

from common.config import (
    REDIS_HOST,
    REDIS_PORT
)

def fail(msg: str) -> int:
    print(f"GAGAL: {msg}")
    return 1

def main() -> int:
    r = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        db=0,
        decode_responses=True,
        socket_connect_timeout=5,
    )

    try:
        if not r.ping():
            return fail(f"PING tidak membalas dari {REDIS_HOST}:{REDIS_PORT}")
    except Exception as exc:
        return fail(f"Tidak bisa terhubung ke Redis: {exc}")

    test_hash = "glc:smoke:hash"
    test_zset = "glc:smoke:z"
    test_versi = "glc:smoke:versi"
    
    try:
        r.delete(test_hash, test_zset, test_versi)

        # Uji HASH
        r.hset(test_hash, mapping={"event_id": "smoke_1", "negara": "Nepal", "fatality_count": "5000"})
        data_hash = r.hgetall(test_hash)
        if data_hash != {"event_id": "smoke_1", "negara": "Nepal", "fatality_count": "5000"}:
            return fail(f"HASH tidak sesuai: {data_hash}")

        r.zadd(test_zset, {"smoke_1": 5000, "smoke_2": 6000})
        top = r.zrevrange(test_zset, 0, 1, withscores=True)
        if not top or top[0][0] != "smoke_2" or top[1][0] != "smoke_1" or r.zcard(test_zset) != 2:
            return fail(f"ZSET tidak sesuai: {top}")

        r.set(test_versi, "0")
        if r.get(test_versi) != "0":
            return fail("STRING versi uji tidak terbaca")

        cfg_appendonly = r.config_get("appendonly").get("appendonly")
        cfg_appendfsync = r.config_get("appendfsync").get("appendfsync")
        
        if cfg_appendonly != "yes":
            return fail(f"appendonly harus 'yes', dapat {cfg_appendonly!r}")
        if cfg_appendfsync != "everysec":
            return fail(f"appendfsync harus 'everysec', dapat {cfg_appendfsync!r}")

        server_info = r.info("server")
        redis_version = server_info.get("redis_version", "unknown")
        
        print("\n[ LULUS ] Redis berfungsi dengan baik!")
        print(f"Host: {REDIS_HOST}:{REDIS_PORT}")
        print(f"Versi Redis Server: {redis_version}")
        print(f"Versi redis-py: {redis.__version__}")
        print(f"appendonly={cfg_appendonly} | appendfsync={cfg_appendfsync}")
        return 0

    finally:
        r.delete(test_hash, test_zset, test_versi)

if __name__ == "__main__":
    sys.exit(main())