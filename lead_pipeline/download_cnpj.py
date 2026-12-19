# -*- coding: utf-8 -*-
"""Download Receita Federal open CNPJ data (public Nextcloud share) with resume/retry.

Usage:
  python download_cnpj.py --month 2026-12 --files Cnaes.zip --out data/cnpj
  python download_cnpj.py --month 2026-12 --all --out data/cnpj
"""
import argparse
import base64
import os
import sys
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed

import urllib.request
import urllib.error

BASE = "https://arquivos.receitafederal.gov.br/public.php/webdav/Dados/Cadastros/CNPJ/"
TOKEN = os.environ.get("RFB_SHARE_TOKEN", "gn672Ad4CF8N6TK")
AUTH = "Basic " + base64.b64encode((TOKEN + ":").encode()).decode()

SMALL_FILES = ["Cnaes.zip", "Municipios.zip", "Naturezas.zip", "Qualificacoes.zip", "Motivos.zip", "Paises.zip"]
BIG_FILES = ([f"Estabelecimentos{i}.zip" for i in range(10)]
             + [f"Empresas{i}.zip" for i in range(10)]
             + [f"Socios{i}.zip" for i in range(10)])


def log(msg):
    print(time.strftime("[%H:%M:%S] ") + msg, flush=True)


def download(name, url, outdir, attempts=6, timeout=180, chunk=1024 * 256):
    target = os.path.join(outdir, name)
    part = target + ".part"
    if os.path.exists(target) and os.path.getsize(target) > 0 and zipfile.is_zipfile(target):
        log(f"SKIP {name} (already complete, {os.path.getsize(target)/1e6:.1f} MB)")
        return True
    for attempt in range(1, attempts + 1):
        have = os.path.getsize(part) if os.path.exists(part) else 0
        headers = {"Authorization": AUTH, "User-Agent": "Mozilla/5.0"}
        if have:
            headers["Range"] = f"bytes={have}-"
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                status = r.status
                clen = r.headers.get("Content-Length")
                mode = "ab" if (have and status == 206) else "wb"
                if mode == "wb":
                    have = 0
                total = int(clen) + have if clen and clen.isdigit() else 0
                need = int(r.headers.get("Content-Range", "").split("/")[-1]) if "Content-Range" in r.headers else 0
                shown = have
                with open(part, mode) as f:
                    while True:
                        buf = r.read(chunk)
                        if not buf:
                            break
                        f.write(buf)
                        shown += len(buf)
                        if shown // (200 * 1024 * 1024) != (shown - len(buf)) // (200 * 1024 * 1024):
                            log(f"  {name}: {shown/1e6:.0f}/{total/1e6:.0f} MB ({(shown/1e6):.0f} MB written)")
                size = os.path.getsize(part)
                if need and size != need:
                    raise IOError(f"size mismatch {size} != {need}")
                if not zipfile.is_zipfile(part):
                    raise IOError("downloaded file is not a valid zip")
                os.replace(part, target)
                log(f"OK {name} ({size/1e6:.1f} MB)")
                return True
        except Exception as e:
            log(f"RETRY {name} attempt {attempt}/{attempts}: {type(e).__name__} {str(e)[:120]}")
            time.sleep(min(60, 3 * attempt))
    log(f"FAILED {name}")
    return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--month", default="2026-12")
    ap.add_argument("--files", nargs="*", default=[])
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--out", default=r"C:\Users\lmffc\.dsh\bot\workspace\data\cnpj")
    ap.add_argument("--workers", type=int, default=2)
    args = ap.parse_args()
    files = list(args.files)
    if args.all:
        files = SMALL_FILES + BIG_FILES
    if not files:
        ap.error("no files specified")
    month_dir = os.path.join(args.out, args.month)
    os.makedirs(month_dir, exist_ok=True)
    base = f"{BASE}{args.month}/"
    log(f"Downloading {len(files)} file(s) from {base} -> {month_dir}")
    ok, fail = [], []
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        futs = {ex.submit(download, f, base + f, month_dir): f for f in files}
        for fut in as_completed(futs):
            f = futs[fut]
            try:
                (ok if fut.result() else fail).append(f)
            except Exception as e:
                log(f"ERR {f}: {e}")
                fail.append(f)
    log(f"DONE ok={len(ok)} fail={len(fail)} failed={fail}")
    if fail:
        sys.exit(1)


if __name__ == "__main__":
    main()
