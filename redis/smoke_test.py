#!/usr/bin/env python3
import os
import sys
import redis

# Import dari kontrak repo (karena PYTHONPATH=/app diatur di Docker Compose)
try:
    from common.config import (
        REDIS_HOST,
        REDIS_PORT,
        PREFIX_EVENT,
        KUNCI_ZSET_KORBAN,
        KUNCI_VERSI,
    )
except ImportError:
    REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
    REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
    PREFIX_EVENT = "glc:v0:event"
    KUNCI_ZSET_KORBAN = "glc:v0:z:fatality"
    KUNCI_VERSI = "glc:current"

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

    # 0. Uji Koneksi (Ping)
    try:
        if not r.ping():
            return fail(f"PING tidak membalas dari {REDIS_HOST}:{REDIS_PORT}")
    except Exception as exc:
        return fail(f"Tidak bisa terhubung ke Redis: {exc}")

    test_event_id = "smoke_test_123"
    hash_key = f"{PREFIX_EVENT}:{test_event_id}"

    # Bersihkan sisa uji sebelumnya
    r.delete(hash_key)
    r.zrem(KUNCI_ZSET_KORBAN, test_event_id)
    r.delete(KUNCI_VERSI)

    # 1. Uji HASH (Nilai harus teks string)
    r.hset(hash_key, mapping={
        "event_id": test_event_id,
        "negara": "Nepal",
        "fatality_count": "5000",
    })
    data_hash = r.hgetall(hash_key)
    if data_hash.get("negara") != "Nepal":
        return fail(f"HASH tidak sesuai: {data_hash}")

    # 2. Uji Sorted Set (Skor harus numerik)
    r.zadd(KUNCI_ZSET_KORBAN, {test_event_id: 5000})
    top = r.zrevrange(KUNCI_ZSET_KORBAN, 0, 0, withscores=True)
    if not top or top[0][0] != test_event_id or top[0][1] != 5000.0:
        return fail(f"ZSET tidak sesuai: {top}")

    # 3. Uji STRING glc:current
    r.set(KUNCI_VERSI, "0")
    if r.get(KUNCI_VERSI) != "0":
        return fail("STRING glc:current tidak terbaca")

    # 4. Baca pengaturan AOF (Kontrak Hari 1)
    cfg_appendonly = r.config_get("appendonly").get("appendonly")
    cfg_appendfsync = r.config_get("appendfsync").get("appendfsync")
    
    if cfg_appendonly != "yes":
        return fail(f"appendonly harus 'yes', dapat {cfg_appendonly!r}")
    if cfg_appendfsync != "everysec":
        return fail(f"appendfsync harus 'everysec', dapat {cfg_appendfsync!r}")

    # Bersihkan data uji setelah sukses
    r.delete(hash_key)
    r.zrem(KUNCI_ZSET_KORBAN, test_event_id)
    r.delete(KUNCI_VERSI)

    print("\n✅ OK! Redis berfungsi dengan baik!")
    print(f"   Host: {REDIS_HOST}:{REDIS_PORT}")
    print(f"   appendonly={cfg_appendonly} | appendfsync={cfg_appendfsync}")
    return 0

if __name__ == "__main__":
    sys.exit(main())