"""
pump.fun trade recorder — run inside a GitHub Codespace.

    python record.py            # records for 8 hours (default)
    HOURS=2 python record.py    # records for 2 hours

What it does
  * listens to Solana's free public RPC for every pump.fun bonding-curve transaction
  * decodes each trade (coin, buy/sell, SOL, tokens, wallet, curve reserves, slot)
    and each coin creation
  * saves them in 10-minute gzip CSV files under data/
  * commits and pushes each finished file to this GitHub repo, so nothing is lost
    if the codespace stops
  * prints a status line every 30 s (that also keeps the codespace awake)

Optional: if the public RPC keeps disconnecting, get a free websocket URL from an RPC
provider and run:  RPC_WSS="wss://..." python record.py
"""
import asyncio
import base64
import csv
import gzip
import io
import json
import os
import struct
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone

try:
    import websockets
except ImportError:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "websockets"])
    import websockets

PUMP_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
RPC_WSS = os.environ.get("RPC_WSS", "wss://api.mainnet-beta.solana.com")
HOURS = float(os.environ.get("HOURS", "8"))
CHUNK_MIN = float(os.environ.get("CHUNK_MIN", "10"))
NO_GIT = os.environ.get("NO_GIT") == "1"          # for local testing only
DATA_DIR = os.environ.get("DATA_DIR", "data")
RAW_SAMPLE_N = 1500                                # raw notifications kept for checking the decoder

# Anchor event discriminators = sha256("event:<Name>")[:8]
TRADE_DISC = bytes([189, 219, 127, 211, 78, 230, 97, 238])
CREATE_DISC = bytes([27, 114, 169, 77, 222, 235, 99, 118])
CREATE_V2_DISC = bytes([90, 133, 138, 45, 185, 75, 7, 42])
COMPLETE_DISC = bytes([95, 114, 97, 156, 212, 46, 152, 8])

B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58(b: bytes) -> str:
    n = int.from_bytes(b, "big")
    out = []
    while n:
        n, r = divmod(n, 58)
        out.append(B58[r])
    pad = len(b) - len(b.lstrip(b"\0"))
    return "1" * pad + "".join(reversed(out))


def read_str(b: bytes, off: int):
    (ln,) = struct.unpack_from("<I", b, off)
    off += 4
    return b[off:off + ln].decode("utf-8", "replace"), off + ln


TRADE_COLS = ["recv_ms", "slot", "signature", "mint", "is_buy", "sol_lamports", "token_raw",
              "user", "ts", "v_sol", "v_tok", "r_sol", "r_tok"]
CREATE_COLS = ["recv_ms", "slot", "signature", "mint", "bonding_curve", "user", "name", "symbol", "uri"]


def decode_trade(b: bytes):
    # mint, sol_amount u64, token_amount u64, is_buy bool, user, timestamp i64,
    # virtual_sol, virtual_token, real_sol, real_token (u64 each)
    if len(b) < 129:
        return None
    mint = b58(b[8:40])
    sol, tok = struct.unpack_from("<QQ", b, 40)
    is_buy = b[56]
    user = b58(b[57:89])
    (ts,) = struct.unpack_from("<q", b, 89)
    v_sol, v_tok, r_sol, r_tok = struct.unpack_from("<QQQQ", b, 97)
    return [mint, is_buy, sol, tok, user, ts, v_sol, v_tok, r_sol, r_tok]


def decode_create(b: bytes):
    # name, symbol, uri (borsh strings), mint, bonding_curve, user
    off = 8
    name, off = read_str(b, off)
    symbol, off = read_str(b, off)
    uri, off = read_str(b, off)
    if len(b) < off + 96:
        return None
    mint = b58(b[off:off + 32])
    curve = b58(b[off + 32:off + 64])
    user = b58(b[off + 64:off + 96])
    return [mint, curve, user, name[:60], symbol[:20], uri[:200]]


class Chunked:
    """Writes rows into gzip CSV files that roll over every CHUNK_MIN minutes."""

    def __init__(self, prefix, cols, on_close):
        self.prefix, self.cols, self.on_close = prefix, cols, on_close
        self.f = None
        self.started = 0.0
        self.path = None

    def _open(self):
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        self.path = os.path.join(DATA_DIR, f"{self.prefix}_{stamp}.csv.gz")
        self.f = io.TextIOWrapper(gzip.open(self.path, "wb"), newline="")
        self.w = csv.writer(self.f)
        self.w.writerow(self.cols)
        self.started = time.time()

    def write(self, row):
        if self.f is None or time.time() - self.started >= CHUNK_MIN * 60:
            self.close()
            self._open()
        self.w.writerow(row)

    def close(self, push=True):
        if self.f is None:
            return None
        self.f.close()
        self.f = None
        if push:
            self.on_close(self.path)
        return self.path


class Pusher:
    """Commits and pushes finished files in the background."""

    def __init__(self):
        self.lock = threading.Lock()
        self.pushed = 0
        self.last_error = ""

    def push(self, paths, final=False):
        paths = [p for p in ([paths] if isinstance(paths, str) else paths) if p]
        if not paths:
            return
        if NO_GIT:
            self.pushed += len(paths)
            return
        if final:
            self._push(paths)          # wait for it: the program is about to exit
        else:
            threading.Thread(target=self._push, args=(paths,), daemon=True).start()

    def _push(self, paths):
        with self.lock:
            try:
                subprocess.run(["git", "add"] + paths, check=True, capture_output=True)
                subprocess.run(["git", "commit", "-q", "-m", "data: " + ", ".join(os.path.basename(p) for p in paths)],
                               check=True, capture_output=True)
                for _ in range(3):
                    r = subprocess.run(["git", "push", "-q"], capture_output=True, text=True)
                    if r.returncode == 0:
                        self.pushed += len(paths)
                        self.last_error = ""
                        return
                    subprocess.run(["git", "pull", "-q", "--rebase"], capture_output=True)
                self.last_error = (r.stderr or "push failed").strip()[-120:]
            except subprocess.CalledProcessError as e:
                self.last_error = (e.stderr or b"").decode()[-120:] or "git error"


class Stats:
    def __init__(self):
        self.t0 = time.time()
        self.notes = self.trades = self.creates = self.completes = self.failed_tx = 0
        self.reconnects = 0
        self.last_slot = 0
        self.unknown = {}


async def run():
    os.makedirs(DATA_DIR, exist_ok=True)
    pusher = Pusher()
    st = Stats()
    trades = Chunked("trades", TRADE_COLS, pusher.push)
    creates = Chunked("creates", CREATE_COLS, pusher.push)
    raw_path = os.path.join(DATA_DIR, f"raw_sample_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}.jsonl.gz")
    raw_state = {"f": gzip.open(raw_path, "wt"), "left": RAW_SAMPLE_N, "path": raw_path}
    deadline = st.t0 + HOURS * 3600

    async def status():
        while time.time() < deadline:
            await asyncio.sleep(30)
            el = (time.time() - st.t0) / 60
            unk = ",".join(f"{k}:{v}" for k, v in sorted(st.unknown.items(), key=lambda x: -x[1])[:3])
            print(f"[{datetime.now():%H:%M:%S}] {el:6.1f} min | tx {st.notes:,} | trades {st.trades:,} | "
                  f"new coins {st.creates:,} | graduations {st.completes} | reconnects {st.reconnects} | "
                  f"files pushed {pusher.pushed}"
                  + (f" | other events {unk}" if unk else "")
                  + (f" | PUSH ERROR: {pusher.last_error}" if pusher.last_error else ""), flush=True)

    status_task = asyncio.create_task(status())
    sub = {"jsonrpc": "2.0", "id": 1, "method": "logsSubscribe",
           "params": [{"mentions": [PUMP_PROGRAM]}, {"commitment": "confirmed"}]}
    print(f"Recording pump.fun for {HOURS} h from {RPC_WSS} -> {DATA_DIR}/  (Ctrl+C to stop early)", flush=True)

    try:
        await _loop(st, sub, deadline, trades, creates, pusher, raw_state)
    finally:
        status_task.cancel()
        last = []
        if raw_state["left"] > 0:
            raw_state["f"].close()
            last.append(raw_path)
        last += [trades.close(push=False), creates.close(push=False)]
        print("Saving the last files to GitHub...", flush=True)
        pusher.push(last, final=True)
        print(f"Done: {st.trades:,} trades, {st.creates:,} new coins in {(time.time() - st.t0) / 3600:.2f} h. "
              f"Files pushed: {pusher.pushed}.", flush=True)


async def _loop(st, sub, deadline, trades, creates, pusher, raw_state):
    backoff = 1
    while time.time() < deadline:
        try:
            async with websockets.connect(RPC_WSS, max_size=None, ping_interval=20,
                                          ping_timeout=60, open_timeout=30) as ws:
                await ws.send(json.dumps(sub))
                backoff = 1
                while time.time() < deadline:
                    try:
                        msg = await asyncio.wait_for(ws.recv(), timeout=60)
                    except asyncio.TimeoutError:
                        raise ConnectionError("no data for 60 s")
                    d = json.loads(msg)
                    if d.get("method") != "logsNotification":
                        if "error" in d:
                            print("RPC error:", d["error"], flush=True)
                        continue
                    res = d["params"]["result"]
                    slot = res["context"]["slot"]
                    val = res["value"]
                    st.notes += 1
                    st.last_slot = slot
                    if raw_state["left"] > 0:
                        raw_state["f"].write(msg if isinstance(msg, str) else msg.decode())
                        raw_state["f"].write("\n")
                        raw_state["left"] -= 1
                        if raw_state["left"] == 0:
                            raw_state["f"].close()
                            pusher.push(raw_state["path"])
                    if val.get("err") is not None:
                        st.failed_tx += 1
                        continue
                    now_ms = int(time.time() * 1000)
                    sig = val["signature"]
                    for line in val.get("logs") or []:
                        if not line.startswith("Program data: "):
                            continue
                        try:
                            b = base64.b64decode(line[14:])
                        except Exception:
                            continue
                        disc = b[:8]
                        try:
                            if disc == TRADE_DISC:
                                r = decode_trade(b)
                                if r:
                                    trades.write([now_ms, slot, sig] + r)
                                    st.trades += 1
                            elif disc in (CREATE_DISC, CREATE_V2_DISC):
                                r = decode_create(b)
                                if r:
                                    creates.write([now_ms, slot, sig] + r)
                                    st.creates += 1
                            elif disc == COMPLETE_DISC:
                                st.completes += 1
                            else:
                                k = base64.b64encode(disc).decode()[:6]
                                st.unknown[k] = st.unknown.get(k, 0) + 1
                        except Exception:
                            pass
        except Exception as e:  # network drops, RPC hiccups, malformed messages: reconnect
            st.reconnects += 1
            print(f"connection lost ({type(e).__name__}: {str(e)[:80]}), retrying in {backoff}s", flush=True)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)



if __name__ == "__main__":
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        print("\nStopped early; everything recorded so far was saved and pushed.")
