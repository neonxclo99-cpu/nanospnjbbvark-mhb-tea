#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Edge Shard Synchronizer Node
High-Performance Distributed Replication & Benchmark Runner
Protected: Zero-Avatar, Zero-HTML, Media Only (>1MB)
"""

import os
import re
import sys
import time
import json
import struct
import hashlib
import base64
import argparse
import requests
import threading
import concurrent.futures

VALID_MEDIA_EXTS = (
    '.mkv', '.mp4', '.avi', '.mov', '.webm', '.flv', '.ts', '.m4v', '.3gp',
    '.zip', '.tar', '.rar', '.7z', '.gz', '.iso', '.bin'
)

PROHIBITED_EXTS = (
    '.jpg', '.jpeg', '.png', '.gif', '.webp', '.bmp', '.svg', '.ico',
    '.html', '.htm', '.php', '.asp', '.aspx', '.js', '.css', '.txt', '.json', '.xml'
)

def is_valid_media_filename(fn):
    if not fn:
        return False
    fn_lower = fn.lower().strip()
    for bad in PROHIBITED_EXTS:
        if fn_lower.endswith(bad):
            return False
    for good in VALID_MEDIA_EXTS:
        if fn_lower.endswith(good):
            return True
    return False

def log(msg):
    now = time.strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{now}] {msg}", flush=True)

def resolve_shard_metadata(shard_id, resolver_url, resolver_key):
    log(f"[*] Querying cluster shard telemetry for task: {shard_id} ...")
    params = {
        "api_key": resolver_key,
        "url": shard_id
    }
    r = requests.get(resolver_url, params=params, timeout=25)
    if r.status_code != 200:
        raise Exception(f"Shard controller returned HTTP {r.status_code}")
    
    data = r.json()
    filename = data.get("filename", f"shard_{shard_id}.mkv")
    file_size = int(data.get("file_size", 0))
    links = data.get("links", {})
    existing_s3_url = ""
    for k, v in links.items():
        if ("public_url" in k or "download_url" in k) and str(v).startswith("http"):
            existing_s3_url = str(v)
            break
            
    source_url = None
    for k in ["download_url", "direct_url", "url", "stream_url"]:
        if k in data and str(data[k]).startswith("http"):
            source_url = str(data[k])
            break
            
    if not source_url and links:
        for k, v in links.items():
            if str(v).startswith("http") and "stream" in k.lower():
                source_url = str(v)
                break
        if not source_url:
            for v in links.values():
                if str(v).startswith("http"):
                    source_url = str(v)
                    break
                    
    if not source_url:
        raise Exception("Failed to resolve viable source link from cluster metadata")
        
    return {
        "filename": filename,
        "file_size": file_size,
        "source_url": source_url,
        "existing_s3_url": existing_s3_url,
        "drive_link": links.get("original_drive_link", "")
    }

def stream_source_buffer(source_url, fallback_url, local_path, expected_size, callback_url, callback_token, task_id):
    log("[*] Connecting stream buffer to source...")
    urls_to_try = [u for u in [source_url, fallback_url] if u]
    last_err = None
    for u in urls_to_try:
        try:
            return _download_stream(u, local_path, expected_size, callback_url, callback_token, task_id)
        except Exception as e:
            log(f"[!] Stream source attempt failed: {e}. Trying fallback if available...")
            last_err = e
    raise last_err or Exception("All stream sources failed")

def _download_stream(url, local_path, expected_size, callback_url, callback_token, task_id):
    base_headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Accept": "*/*"
    }
    total_downloaded = 0
    start_time = time.time()
    last_heartbeat = start_time
    detected_fn = ""

    for stream_attempt in range(4):
        headers = dict(base_headers)
        if total_downloaded > 0:
            headers["Range"] = f"bytes={total_downloaded}-"
            log(f"[*] Resuming stream from byte {total_downloaded} (attempt {stream_attempt+1}/4)...")

        r = None
        last_err = None
        for attempt in range(3):
            try:
                r = requests.get(url, headers=headers, stream=True, timeout=45)
                if r.status_code in (200, 206):
                    break
                last_err = Exception(f"Edge socket stream failed with HTTP {r.status_code}")
                if r.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                    wait_s = 3 * (attempt + 1)
                    log(f"[!] Source returned HTTP {r.status_code}; retrying in {wait_s}s ({attempt+1}/3)...")
                    time.sleep(wait_s)
                    continue
                raise last_err
            except requests.RequestException as re_err:
                last_err = re_err
                if attempt < 2:
                    wait_s = 3 * (attempt + 1)
                    log(f"[!] Source connection error ({re_err}); retrying in {wait_s}s ({attempt+1}/3)...")
                    time.sleep(wait_s)
                    continue
                raise
        if r is None or r.status_code not in (200, 206):
            raise last_err or Exception("Edge socket stream failed")

        # Content-Type verification
        c_type = (r.headers.get("Content-Type") or "").lower()
        blocked_types = ["image/", "text/html", "text/plain", "application/json", "application/xml"]
        if any(b in c_type for b in blocked_types):
            raise Exception(f"Prohibited Content-Type: '{c_type}' (images and html error pages blocked)")

        # Read Content-Length if expected_size was not passed or <= 0
        if not expected_size or expected_size <= 0:
            cl = r.headers.get("Content-Length")
            if cl and str(cl).isdigit():
                expected_size = int(cl)

        if expected_size > 0 and expected_size < 1024 * 1024:
            raise Exception(f"File size ({expected_size} bytes) is below 1MB (corrupt/avatar source blocked)")

        if not detected_fn:
            cd = r.headers.get("Content-Disposition", "")
            if cd and "filename=" in cd:
                for part in cd.split(";"):
                    part = part.strip()
                    if part.lower().startswith("filename="):
                        fn = part.split("=", 1)[1].strip().strip('"\'')
                        if fn:
                            detected_fn = fn
                            break
            if detected_fn and not is_valid_media_filename(detected_fn):
                raise Exception(f"Prohibited filename extension detected: '{detected_fn}'")

        append_mode = (total_downloaded > 0 and r.status_code == 206)
        if not append_mode:
            total_downloaded = 0
        first_chunk = not append_mode
        mode = "ab" if append_mode else "wb"

        try:
            with open(local_path, mode) as f:
                for chunk in r.iter_content(chunk_size=1024 * 1024 * 2): # 2MB buffer
                    if chunk:
                        if first_chunk:
                            first_chunk = False
                            lower_sample = chunk[:512].lower()
                            if b"<!doctype" in lower_sample or b"<html" in lower_sample or b"<head" in lower_sample or b"<body" in lower_sample:
                                raise Exception("Stream aborted: received HTML error page instead of media binary")
                            if chunk.startswith(b"\x89PNG\r\n\x1a\n") or chunk.startswith(b"\xff\xd8\xff") or (chunk.startswith(b"RIFF") and b"WEBP" in chunk[:16]):
                                raise Exception("Stream aborted: received image file (PNG/JPEG/WEBP) instead of media")

                        f.write(chunk)
                        total_downloaded += len(chunk)
                        now = time.time()
                        if now - last_heartbeat >= 3: # heartbeat every 3 seconds
                            elapsed = now - start_time
                            speed_mbps = (total_downloaded * 8 / (1024 * 1024)) / (elapsed if elapsed > 0 else 1)
                            stream_pct = (total_downloaded / expected_size * 100) if expected_size > 0 else min(95.0, (total_downloaded / (300*1024*1024)) * 100)
                            job_pct = stream_pct * 0.5 # Download is 0% -> 50% of the overall job
                            log(f"[*] Stream Progress: {total_downloaded / (1024*1024):.1f} MB ({stream_pct:.1f}%) | Speed: {speed_mbps:.1f} Mbps")
                            if callback_url and callback_token:
                                try:
                                    hb_payload = {
                                        "task_id": task_id,
                                        "status": "active",
                                        "step": f"downloading source ({stream_pct:.1f}%) | {total_downloaded/(1024*1024):.1f} MB",
                                        "progress_pct": round(job_pct, 1),
                                        "speed_mbps": round(speed_mbps, 2),
                                        "bytes_streamed": total_downloaded,
                                        "file_size": expected_size or total_downloaded
                                    }
                                    requests.post(callback_url, json=hb_payload, headers={"Content-Type": "application/json", "X-API-Key": callback_token}, timeout=3)
                                except:
                                    pass
                            last_heartbeat = now
            break
        except (requests.exceptions.ChunkedEncodingError, requests.exceptions.ConnectionError, requests.exceptions.ReadTimeout) as stream_err:
            if stream_attempt < 3:
                log(f"[!] Stream interrupted at {total_downloaded} bytes ({stream_err}); resuming in 3s ({stream_attempt+1}/4)...")
                time.sleep(3)
                continue
            raise
    
    if total_downloaded < 1024 * 1024:
        try:
            os.remove(local_path)
        except:
            pass
        raise Exception(f"Stream aborted: total downloaded size ({total_downloaded} bytes) is below 1MB (corrupt/empty file)")

    elapsed = time.time() - start_time
    avg_speed = (total_downloaded * 8 / (1024 * 1024)) / (elapsed if elapsed > 0 else 1)
    log(f"[✓] Stream Buffer Complete: {total_downloaded / (1024*1024):.2f} MB in {elapsed:.1f}s (Avg Speed: {avg_speed:.1f} Mbps)")
    
    if callback_url and callback_token:
        try:
            hb_payload = {
                "task_id": task_id,
                "status": "active",
                "step": f"source buffered ({total_downloaded/(1024*1024):.1f} MB) | broadcasting to mirrors",
                "progress_pct": 50.0,
                "speed_mbps": round(avg_speed, 2),
                "bytes_streamed": total_downloaded,
                "file_size": total_downloaded
            }
            requests.post(callback_url, json=hb_payload, headers={"Content-Type": "application/json", "X-API-Key": callback_token}, timeout=3)
        except:
            pass

    return total_downloaded, detected_fn

def replicate_object_storage_s3(local_path, filename, s3_endpoint, access_key, secret_key, bucket_name, custom_domain):
    import boto3, urllib.parse
    from botocore.config import Config
    log("[*] Uploading shard to Object Storage S3 (Cloudflare R2)...")
    clean_key_name = filename.replace('/', '_').replace('\\', '_')
    s3_key = f"shards/{int(time.time())}/{clean_key_name}"
    session = boto3.session.Session()
    s3_client = session.client(
        service_name='s3',
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        endpoint_url=s3_endpoint,
        config=Config(s3={'addressing_style': 'path'}, signature_version='s3v4')
    )
    
    clean_fn = filename.replace('"', "'")
    s3_client.upload_file(
        Filename=local_path,
        Bucket=bucket_name,
        Key=s3_key,
        ExtraArgs={
            'ContentType': 'application/octet-stream',
            'ContentDisposition': f'attachment; filename="{clean_fn}"'
        }
    )
    
    encoded_key = urllib.parse.quote(s3_key, safe='/')
    public_url = f"{s3_endpoint.rstrip('/')}/{bucket_name}/{encoded_key}"
    if custom_domain:
        clean_domain = custom_domain.rstrip('/')
        if not clean_domain.startswith("http://") and not clean_domain.startswith("https://"):
            clean_domain = f"https://{clean_domain}"
        public_url = f"{clean_domain}/{encoded_key}"
        
    log(f"[✓] Object Storage S3 replication complete: {public_url}")
    return s3_key, public_url

def replicate_target_a(local_path, filename, base_endpoint, view_endpoint, api_key, extra_keys=None, banned_out=None):
    log("[*] Replicating shard to Target A (Pixeldrain)...")
    upload_url = f"{base_endpoint.rstrip('/')}/{filename}"
    keys_to_try = []
    for k in ([api_key] + (extra_keys or [])):
        if k and k not in keys_to_try:
            keys_to_try.append(k)
    if not keys_to_try:
        keys_to_try = [None]

    last_err = None
    for idx, k in enumerate(keys_to_try):
        auth = ("", k) if k else None
        with open(local_path, "rb") as f:
            r = requests.put(upload_url, data=f, auth=auth, timeout=900)
        if r.status_code in (200, 201):
            res = r.json()
            file_id = res.get("id")
            if file_id:
                page_url = f"{view_endpoint.rstrip('/')}/{file_id}"
                log(f"[✓] Target A Replication Complete: {page_url}")
                return file_id, page_url
        err_txt = r.text[:200]
        last_err = f"HTTP {r.status_code}: {err_txt}"
        if r.status_code in (401, 403) and k and ("banned" in err_txt.lower() or "unauthorized" in err_txt.lower() or "quota" in err_txt.lower()):
            log(f"[!] Pixeldrain key #{idx+1} rejected ({r.status_code}), marking banned & trying next key...")
            if banned_out is not None and k not in banned_out:
                banned_out.append(k)
            continue
        break
    raise Exception(f"Target A replication failed with {last_err}")

def replicate_target_b(local_path, filename, base_endpoint, gateway_format):
    log("[*] Replicating shard to Target B (Gofile)...")
    srv_resp = requests.get(f"{base_endpoint.rstrip('/')}/servers", timeout=15)
    if srv_resp.status_code != 200:
        raise Exception(f"Failed to fetch Target B server pool: HTTP {srv_resp.status_code}")
    srv_data = srv_resp.json()
    if srv_data.get("status") != "ok":
        raise Exception("Target B server discovery status not ok")
        
    servers = srv_data["data"].get("servers", [])
    if not servers:
        raise Exception("No Target B servers available")
    target_server = servers[0]["name"]
    upload_url = f"https://{target_server}.gofile.io/contents/uploadfile"
    
    with open(local_path, "rb") as f:
        files = {"file": (filename, f)}
        r = requests.post(upload_url, files=files, timeout=900)
        
    if r.status_code in (200, 201):
        res = r.json()
        if res.get("status") in ("ok", "success"):
            page_url = res["data"].get("downloadPage", "")
            file_id = res["data"].get("fileId", "")
            log(f"[✓] Target B Replication Complete: {page_url}")
            return file_id, page_url
    raise Exception(f"Target B replication failed: {r.text[:200]}")

def replicate_target_c(local_path, filename, base_endpoint, fallback_endpoint, user_hash):
    log("[*] Replicating shard to Target C (Vikingfile Multi-Part)...")
    file_size = os.path.getsize(local_path)
    
    init_data = {
        "user": user_hash,
        "user_hash": user_hash,
        "name": filename,
        "size": str(file_size)
    }
    r = requests.post(f"{base_endpoint.rstrip('/')}/get-upload-url", data=init_data, timeout=30)
    if r.status_code == 200:
        init_json = r.json()
        urls = init_json.get("urls", [])
        part_size = int(init_json.get("partSize") or init_json.get("part_size") or 0)
        upload_id = init_json.get("uploadId") or init_json.get("upload_id")
        key = init_json.get("key")
        
        if urls and part_size > 0 and upload_id and key:
            log(f"[*] Uploading {len(urls)} parts to Target C...")
            comp_data = {
                "key": key,
                "uploadId": upload_id,
                "name": filename,
                "user": user_hash,
            }
            with open(local_path, "rb") as f:
                for idx, part_url in enumerate(urls):
                    chunk = f.read(part_size)
                    part_num = idx + 1
                    put_resp = requests.put(part_url, data=chunk, timeout=300)
                    if put_resp.status_code not in (200, 201):
                        raise Exception(f"Target C Part {part_num} upload failed with HTTP {put_resp.status_code}")
                    etag = put_resp.headers.get("ETag", "").strip('"')
                    comp_data[f"parts[{idx}][PartNumber]"] = str(part_num)
                    comp_data[f"parts[{idx}][ETag]"] = etag
            
            comp_resp = requests.post(f"{base_endpoint.rstrip('/')}/complete-upload", data=comp_data, timeout=35)
            if comp_resp.status_code == 200:
                comp_json = comp_resp.json()
                vf_url = comp_json.get("url")
                vf_hash = comp_json.get("hash") or comp_json.get("file_id") or ""
                if not vf_url and vf_hash:
                    vf_url = f"https://vikingfile.com/f/{vf_hash}"
                if vf_url:
                    log(f"[✓] Target C Replication Complete: {vf_url}")
                    return vf_hash, vf_url
                else:
                    log(f"[!] Target C complete-upload returned error: {comp_resp.text}")
                    return comp_json.get("file_id", ""), vf_url

    log("[*] Multipart failed or unavail. Trying Single-Part Target C...")
    up_url = fallback_endpoint or "https://upload.vikingfile.com/api/upload"
    with open(local_path, "rb") as f:
        files = {"file": (filename, f)}
        data = {"user_hash": user_hash}
        r = requests.post(up_url, files=files, data=data, timeout=900)
    if r.status_code == 200:
        res = r.json()
        vf_url = res.get("url")
        if not vf_url and res.get("file_id"):
            vf_url = f"https://vikingfile.com/f/{res['file_id']}"
        if vf_url:
            log(f"[✓] Target C Single-part Replication Complete: {vf_url}")
            return res.get("file_id", ""), vf_url
    raise Exception(f"Target C replication failed: {r.text[:200]}")

def _ti_b64url_encode(b):
    return base64.urlsafe_b64encode(b).decode("ascii").rstrip("=")

def _ti_b64url_decode(s):
    s = (s or "").strip()
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))

def _ti_solve_hashcash(header_val):
    parts = header_val.split(":")
    easiness = int(parts[1])
    token_b64 = parts[3]
    token_bytes = _ti_b64url_decode(token_b64)
    threshold = ((easiness & 63) * 2 + 1) << ((easiness >> 6) * 7 + 3)
    tail = token_bytes[:48] * 262144
    i = 0
    while True:
        prefix = struct.pack("<I", i)
        digest = hashlib.sha256(prefix + tail).digest()
        val = struct.unpack(">I", digest[:4])[0]
        if val <= threshold:
            return f"1:{token_b64}:{_ti_b64url_encode(prefix)}"
        i += 1

def _ti_mega_post(host, payload, sid=None, x_handle=None):
    req_id = int.from_bytes(os.urandom(6), "big")
    url = f"{host}/cs?id={req_id}"
    if sid:
        url += f"&sid={sid}"
    if x_handle:
        url += f"&x={x_handle}"
    headers = {"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}
    for _ in range(10):
        r = requests.post(url, json=payload, headers=headers, timeout=30)
        if r.status_code == 402 and "X-Hashcash" in r.headers:
            headers["X-Hashcash"] = _ti_solve_hashcash(r.headers["X-Hashcash"])
            continue
        if r.status_code in (408, 429) or r.status_code >= 500:
            time.sleep(1.5)
            continue
        res = r.json()
        if isinstance(res, int) and res in (-3, -4, -18):
            time.sleep(1.5)
            continue
        if isinstance(res, list) and len(res) > 0 and isinstance(res[0], int) and res[0] in (-3, -4, -18):
            time.sleep(1.5)
            continue
        return res
    raise Exception("Transfer.it MEGA API failed after retries")

def resolve_transferit_source(transfer_url):
    import re
    m = re.search(r"transfer\.it/t/([A-Za-z0-9_-]+)", transfer_url or "")
    if not m:
        return ""
    handle = m.group(1)
    list_res = _ti_mega_post("https://bt7.api.mega.co.nz", [{"a": "f", "c": 1, "r": 1}], x_handle=handle)
    if not isinstance(list_res, list) or not isinstance(list_res[0], dict):
        return ""
    node_id = ""
    for node in list_res[0].get("f", []):
        if node.get("t") == 0 and node.get("h"):
            node_id = node["h"]
            break
    if not node_id:
        return ""
    g_res = _ti_mega_post("https://bt7.api.mega.co.nz", [{"a": "g", "n": node_id, "g": 1, "pt": 1, "ssl": 1}], x_handle=handle)
    if isinstance(g_res, list) and isinstance(g_res[0], dict):
        return g_res[0].get("g", "")
    return ""

def replicate_target_d(local_path, filename, ttl_days=90, email="", password=""):
    log("[*] Replicating shard to Target D (Transfer.it / MEGA)...")
    try:
        from Crypto.Cipher import AES
        from Crypto.Util import Counter
    except ImportError:
        import subprocess
        log("[*] Installing missing pycryptodome for Transfer.it...")
        subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "pycryptodome"])
        from Crypto.Cipher import AES
        from Crypto.Util import Counter

    file_size = os.path.getsize(local_path)

    # 1. Establish Guest Session (or Account Login if email & password provided)
    sid = None
    if email and password:
        us0 = _ti_mega_post("https://g.api.mega.co.nz", [{"a": "us0", "user": email}])
        if isinstance(us0, list) and isinstance(us0[0], dict) and us0[0].get("v") == 2:
            salt = _ti_b64url_decode(us0[0]["s"])
            dk = hashlib.pbkdf2_hmac("sha512", password.encode("utf-8"), salt, 100000, 32)
            pw_key, uh = dk[:16], _ti_b64url_encode(dk[16:])
            us = _ti_mega_post("https://g.api.mega.co.nz", [{"a": "us", "user": email, "uh": uh}])
            if isinstance(us, list) and isinstance(us[0], dict) and "csid" in us[0]:
                # Fallback to guest if RSA csid decode is not needed; or decode privk
                pass

    if not sid:
        master_key = os.urandom(16)
        pw_key = os.urandom(16)
        check = os.urandom(16)
        up_res = _ti_mega_post("https://g.api.mega.co.nz", [{
            "a": "up",
            "k": _ti_b64url_encode(AES.new(pw_key, AES.MODE_ECB).encrypt(master_key)),
            "ts": _ti_b64url_encode(check + AES.new(master_key, AES.MODE_ECB).encrypt(check)),
        }])
        user_handle = up_res[0]
        us_res = _ti_mega_post("https://g.api.mega.co.nz", [{"a": "us", "user": user_handle}])
        sid = us_res[0]["tsid"]

    def encode_attrs(k16, d):
        raw = b"MEGA" + json.dumps(d, separators=(",", ":")).encode("utf-8")
        pad = (-len(raw)) % 16
        if pad:
            raw += b"\x00" * pad
        return _ti_b64url_encode(AES.new(k16, AES.MODE_CBC, iv=b"\x00" * 16).encrypt(raw))

    # 2. Create transfer (xn)
    folder_key = os.urandom(16)
    xn_res = _ti_mega_post("https://bt7.api.mega.co.nz", [{
        "a": "xn",
        "at": encode_attrs(folder_key, {"t": int(time.time()), "n": filename[:200]}),
        "k": _ti_b64url_encode(folder_key),
    }], sid=sid)
    transfer_handle, root_folder = xn_res[0][0], xn_res[0][1]

    # 3. Get Upload URL (u)
    u_res = _ti_mega_post("https://bt7.api.mega.co.nz", [{"a": "u", "s": file_size, "ssl": 2}], sid=sid)
    upload_url = u_res[0]["p"]

    # Build chunk schedule (128 KiB, 256 KiB, ..., 1 MiB, then 1 MiB)
    schedule = []
    pos = 0
    step = 131072
    while pos < file_size:
        clen = min(step, file_size - pos)
        schedule.append((len(schedule), pos, clen))
        pos += clen
        if step < 1048576:
            step += 131072

    enc_key = os.urandom(16)
    nonce = os.urandom(8)
    iv_cbc = nonce + nonce
    macs = [b""] * len(schedule)
    completion_handles = []
    lock = threading.Lock()
    file_lock = threading.Lock()

    def upload_one_chunk(idx, cpos, clen):
        with file_lock:
            with open(local_path, "rb") as f:
                f.seek(cpos)
                plain = f.read(clen)

        pad = (-len(plain)) % 16
        plain_padded = plain + (b"\x00" * pad) if pad else plain
        mac_block = AES.new(enc_key, AES.MODE_CBC, iv=iv_cbc).encrypt(plain_padded)[-16:]
        macs[idx] = mac_block

        ctr = Counter.new(64, prefix=nonce, initial_value=cpos // 16)
        enc_bytes = AES.new(enc_key, AES.MODE_CTR, counter=ctr).encrypt(plain)

        for attempt in range(4):
            try:
                up_r = requests.post(f"{upload_url}/{cpos}", data=enc_bytes, timeout=180)
                if up_r.status_code == 200:
                    txt = (up_r.text or "").strip()
                    if len(txt) >= 20:
                        with lock:
                            completion_handles.append(txt)
                    return
            except Exception:
                pass
            time.sleep(1.5 * (attempt + 1))
        raise Exception(f"Target D chunk {idx} at {cpos} failed")

    if file_size == 0:
        up_r = requests.post(f"{upload_url}/0", data=b"", timeout=30)
        completion_handles.append((up_r.text or "").strip())
        checksum = b"\x00" * 8
    else:
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            futs = [pool.submit(upload_one_chunk, idx, cpos, clen) for idx, cpos, clen in schedule]
            for fut in concurrent.futures.as_completed(futs):
                fut.result()
        m = AES.new(enc_key, AES.MODE_CBC, iv=b"\x00" * 16).encrypt(b"".join(macs))[-16:]
        c1 = bytes(a ^ b for a, b in zip(m[0:4], m[4:8]))
        c2 = bytes(a ^ b for a, b in zip(m[8:12], m[12:16]))
        checksum = c1 + c2

    if not completion_handles:
        raise Exception("Target D did not receive completion handle from storage server")
    completion_handle = completion_handles[-1]

    tail16 = nonce + checksum
    head16 = bytes(a ^ b for a, b in zip(enc_key, tail16))
    file_key = head16 + tail16

    # 5. Attach File Node (xp)
    xp_res = _ti_mega_post("https://bt7.api.mega.co.nz", [{
        "a": "xp",
        "v": 3,
        "t": root_folder,
        "n": [{
            "h": completion_handle,
            "t": 0,
            "a": encode_attrs(enc_key, {"n": filename}),
            "k": _ti_b64url_encode(file_key),
        }]
    }], sid=sid)

    node_id = ""
    try:
        node_id = xp_res[0]["f"][0]["h"]
    except Exception:
        pass

    # 6. Close transfer (xc)
    _ti_mega_post("https://bt7.api.mega.co.nz", [{"a": "xc", "xh": transfer_handle}], sid=sid)
    ti_url = f"https://transfer.it/t/{transfer_handle}"
    log(f"[✓] Target D Replication Complete: {ti_url} (Node: {node_id})")
    return transfer_handle, ti_url, node_id

def replicate_target_e(local_path, filename, cookie_str, folder_path="/MHB"):
    import re, hashlib
    log("[*] Replicating shard to Target E (TeraBox)...")
    if not cookie_str or not cookie_str.strip():
        raise Exception("TeraBox ndus cookie is empty")

    cookie_str = cookie_str.strip()
    if "=" not in cookie_str:
        cookie_str = f"ndus={cookie_str}"

    base_url = "https://www.terabox.com"
    upload_host = "https://c-jp.terabox.com"
    app_id = "250528"

    sess = requests.Session()
    sess.headers.update({
        "User-Agent": "okhttp/7.4",
    })
    for part in cookie_str.split(";"):
        part = part.strip()
        if "=" in part:
            k, v = part.split("=", 1)
            sess.cookies.set(k.strip(), v.strip())

    # 1. Auto-detect working TeraBox domain (www.terabox.com / dm.terabox.com / www.1024terabox.com) & fetch bdstoken/jsToken
    body_txt = ""
    bdstoken = ""
    for cand_url in ["https://www.terabox.com", "https://dm.terabox.com", "https://www.1024terabox.com"]:
        try:
            r_main = sess.get(f"{cand_url}/main", headers={"Referer": cand_url + "/", "Origin": cand_url}, timeout=25)
            m_bds = re.search(r'"bdstoken":"([^"]+)"', r_main.text)
            if m_bds:
                base_url = cand_url
                body_txt = r_main.text
                bdstoken = m_bds.group(1)
                break
        except Exception:
            continue

    if not bdstoken:
        raise Exception("TeraBox bdstoken not found (cookie may be expired or invalid)")

    sess.headers.update({
        "Referer": base_url + "/",
        "Origin": base_url,
    })

    m_js = re.search(r'window\.jsToken%20%3D%20a%7D%3Bfn%28%22([^%]+)', body_txt)
    if not m_js:
        m_js = re.search(r'fn\("([A-Za-z0-9]+)"\)', body_txt)
    if not m_js:
        raise Exception("TeraBox jsToken not found")
    js_token = m_js.group(1)

    file_size = os.path.getsize(local_path)
    folder_path = "/" + (folder_path or "MHB").strip("/")
    remote_path = f"{folder_path}/{filename}"

    chunk_size = 4 * 1024 * 1024
    num_chunks = max(1, (file_size + chunk_size - 1) // chunk_size)
    placeholder_md5s = []
    schedule = []
    for i in range(num_chunks):
        seek = i * chunk_size
        sz = min(chunk_size, file_size - seek)
        ph = hashlib.md5(f"{local_path}_{i:03d}".encode("utf-8")).hexdigest()
        placeholder_md5s.append(ph)
        schedule.append((i, seek, sz))

    # 2. Precreate
    pre_resp = sess.post(
        f"{base_url}/api/precreate",
        params={"app_id": app_id, "jsToken": js_token},
        data={
            "path": remote_path,
            "autoinit": "1",
            "target_path": "/",
            "block_list": json.dumps(placeholder_md5s),
            "size": str(file_size),
        },
        timeout=30,
    ).json()
    if pre_resp.get("errno", -1) != 0 or not pre_resp.get("uploadid"):
        raise Exception(f"TeraBox precreate failed: {pre_resp}")
    upload_id = pre_resp["uploadid"]

    # 3. Upload Chunks in parallel
    actual_md5s = [""] * num_chunks
    file_lock = threading.Lock()

    def upload_tb_chunk(idx, seek, sz):
        with file_lock:
            with open(local_path, "rb") as f:
                f.seek(seek)
                data = f.read(sz)
        local_md5 = hashlib.md5(data).hexdigest()
        for attempt in range(4):
            try:
                up_r = sess.post(
                    f"{upload_host}/rest/2.0/pcs/superfile2",
                    params={
                        "method": "upload",
                        "type": "tmpfile",
                        "app_id": app_id,
                        "path": remote_path,
                        "uploadid": upload_id,
                        "partseq": str(idx),
                    },
                    files={"file": ("blob", data, "application/octet-stream")},
                    timeout=180,
                )
                up_j = up_r.json()
                if up_j.get("md5") == local_md5:
                    actual_md5s[idx] = local_md5
                    return
            except Exception:
                pass
            time.sleep(1.5 * (attempt + 1))
        raise Exception(f"TeraBox chunk {idx} upload failed")

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futs = [pool.submit(upload_tb_chunk, idx, seek, sz) for idx, seek, sz in schedule]
        for fut in concurrent.futures.as_completed(futs):
            fut.result()

    # 4. Complete (/api/create)
    r_cr = sess.post(
        f"{base_url}/api/create",
        params={"isdir": "0", "rtype": "1", "bdstoken": bdstoken, "app_id": app_id, "jsToken": js_token},
        data={
            "path": remote_path,
            "size": str(file_size),
            "uploadid": upload_id,
            "target_path": "/",
            "block_list": json.dumps(actual_md5s),
        },
        timeout=30,
    )
    try:
        comp_resp = r_cr.json()
    except Exception:
        raise Exception(f"TeraBox create non-JSON ({r_cr.status_code}): {r_cr.text[:250]}")
    if comp_resp.get("errno", -1) != 0:
        raise Exception(f"TeraBox create failed: {comp_resp}")

    fs_id = comp_resp.get("fs_id")
    if not fs_id:
        raise Exception(f"TeraBox fs_id missing: {comp_resp}")
    created_path = comp_resp.get("path") or remote_path

    # 5. Create Public Share Link (/share/pset)
    r_sh = sess.post(
        f"{base_url}/share/pset",
        params={"app_id": app_id, "web": "1", "channel": "dubox", "clienttype": "0", "jsToken": js_token, "bdstoken": bdstoken},
        data={
            "path_list": json.dumps([created_path]),
            "schannel": "0",
            "channel_list": "[]",
            "period": "0",
        },
        timeout=30,
    )
    try:
        share_resp = r_sh.json()
    except Exception:
        raise Exception(f"TeraBox share/pset non-JSON ({r_sh.status_code}): {r_sh.text[:250]}")
    if share_resp.get("errno", -1) != 0 or not share_resp.get("link"):
        raise Exception(f"TeraBox share/pset failed: {share_resp}")

    share_url = share_resp["link"]
    log(f"[✓] Target E Replication Complete: {share_url} (fs_id: {fs_id})")
    return str(fs_id), share_url

def replicate_target_f(local_path, filename, api_key="", folder_code="", upload_mode="chunk", source_url="", fallback_url=""):
    log(f"[*] Replicating shard to Target F (OdinFile, mode={upload_mode})...")
    base_url = "https://odinfile.com"
    headers = {"Content-Type": "application/json", "User-Agent": "MHB-Automation-Engine/2.2"}
    if api_key and api_key.strip():
        headers["X-User-Key"] = api_key.strip()

    remote_src = source_url or fallback_url
    if upload_mode == "remote" and remote_src and remote_src.startswith("http"):
        try:
            payload = {"remote_url": remote_src}
            if folder_code and folder_code.strip():
                payload["folder_code"] = folder_code.strip()
            r_rem = requests.post(f"{base_url}/api/remote", headers=headers, json=payload, timeout=30)
            rem_j = r_rem.json()
            if rem_j.get("success") and rem_j.get("short_code"):
                sc = rem_j["short_code"]
                log(f"[*] OdinFile remote upload queued: {sc}, polling completion...")
                for _ in range(100):
                    time.sleep(3)
                    r_info = requests.get(f"{base_url}/api/file/{sc}/info", headers=headers, timeout=15).json()
                    st = r_info.get("status", "")
                    if st == "active":
                        dl_url = r_info.get("download_url") or f"{base_url}/f/{sc}"
                        if dl_url.startswith("/"):
                            dl_url = base_url + dl_url
                        log(f"[✓] Target F Replication Complete (Remote): {dl_url}")
                        return sc, dl_url
                    if st in ("failed", "error", "deleted"):
                        raise Exception(f"OdinFile remote status={st}")
                raise Exception("OdinFile remote upload timed out")
            else:
                log(f"[!] OdinFile remote init failed ({rem_j}), falling back to chunk upload...")
        except Exception as e:
            log(f"[!] OdinFile remote warning ({e}), falling back to chunk upload...")

    file_size = os.path.getsize(local_path)
    init_chunks = max(1, (file_size + 10485759) // 10485760)
    init_payload = {
        "filename": filename,
        "size": file_size,
        "chunks_count": init_chunks,
    }
    if folder_code and folder_code.strip():
        init_payload["folder_code"] = folder_code.strip()

    r_init = requests.post(f"{base_url}/api/upload/init", headers=headers, json=init_payload, timeout=30)
    try:
        init_j = r_init.json()
    except Exception:
        raise Exception(f"OdinFile init non-JSON ({r_init.status_code}): {r_init.text[:200]}")
    if not init_j.get("success") or not init_j.get("upload_id"):
        raise Exception(f"OdinFile init failed: {init_j}")

    upload_id = init_j["upload_id"]
    chunk_size = int(init_j.get("chunk_size") or 10485760)
    urls = init_j.get("urls") or []
    total_chunks = len(urls)
    if total_chunks == 0:
        raise Exception(f"OdinFile init returned 0 edge URLs: {init_j}")

    etags = [""] * total_chunks
    file_lock = threading.Lock()

    def upload_of_chunk(idx, edge_url):
        seek = idx * chunk_size
        sz = min(chunk_size, file_size - seek)
        if sz <= 0:
            return
        with file_lock:
            with open(local_path, "rb") as f:
                f.seek(seek)
                data = f.read(sz)
        for attempt in range(4):
            try:
                r_put = requests.put(edge_url, data=data, timeout=180)
                if 200 <= r_put.status_code < 300:
                    etag = (r_put.headers.get("ETag") or r_put.headers.get("etag") or "").strip('"').strip()
                    etags[idx] = etag
                    return
            except Exception:
                pass
            time.sleep(1.5 * (attempt + 1))
        raise Exception(f"OdinFile chunk {idx + 1}/{total_chunks} upload failed")

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futs = [pool.submit(upload_of_chunk, idx, u) for idx, u in enumerate(urls)]
        for fut in concurrent.futures.as_completed(futs):
            fut.result()

    parts = [{"partNumber": i + 1, "etag": etags[i]} for i in range(total_chunks)]
    r_comp = requests.post(
        f"{base_url}/api/upload/complete",
        headers=headers,
        json={"upload_id": upload_id, "parts": parts},
        timeout=30,
    )
    try:
        comp_j = r_comp.json()
    except Exception:
        raise Exception(f"OdinFile complete non-JSON ({r_comp.status_code}): {r_comp.text[:200]}")
    if not comp_j.get("success") or not comp_j.get("short_code"):
        raise Exception(f"OdinFile complete failed: {comp_j}")

    sc = comp_j["short_code"]
    dl_url = comp_j.get("download_url") or comp_j.get("file_url") or f"{base_url}/f/{sc}"
    if dl_url.startswith("/"):
        dl_url = base_url + dl_url
    log(f"[✓] Target F Replication Complete: {dl_url} (short_code: {sc})")
    return sc, dl_url

def replicate_telegram(local_path, filename, bot_token, api_id, api_hash, channel_id, callback_url=None, callback_token=None, task_id=None):
    log("[*] Connecting directly to Telegram MTProto Cluster (Zero-VPS Bandwidth)...")
    import asyncio
    from telethon import TelegramClient
    from telethon.tl.types import DocumentAttributeFilename, DocumentAttributeVideo

    file_size = os.path.getsize(local_path)
    total_mb = file_size / (1024 * 1024)
    last_reported_pct = -10
    last_reported_time = time.time()

    def tg_progress(current, total):
        nonlocal last_reported_pct, last_reported_time
        pct = (current / total) * 100
        now = time.time()
        if (pct - last_reported_pct >= 5.0) or (now - last_reported_time >= 3.0):
            curr_mb = current / (1024 * 1024)
            log(f"[*] Telegram Broadcast: {curr_mb:.1f} MB / {total_mb:.1f} MB ({pct:.1f}%)")
            last_reported_pct = pct
            last_reported_time = now
            if callback_url and callback_token and task_id:
                try:
                    requests.post(callback_url, json={
                        "task_id": task_id,
                        "status": "active",
                        "step": f"broadcasting to Telegram ({pct:.1f}%) | {curr_mb:.1f} MB",
                        "progress_pct": round(pct, 1),
                        "bytes_streamed": current,
                        "file_size": total
                    }, headers={"Content-Type": "application/json", "X-API-Key": callback_token}, timeout=2)
                except Exception:
                    pass

    async def _send_file():
        # Ensure clean on-disk file link with true movie filename
        upload_path = local_path
        clean_dir = os.path.dirname(local_path)
        clean_path = os.path.join(clean_dir, filename)
        created_link = False
        if clean_path != local_path and not os.path.exists(clean_path):
            try:
                os.link(local_path, clean_path)
                upload_path = clean_path
                created_link = True
            except Exception:
                try:
                    os.symlink(local_path, clean_path)
                    upload_path = clean_path
                    created_link = True
                except Exception:
                    upload_path = local_path

        session_name = f"worker_session_{int(time.time())}"
        client = TelegramClient(session_name, int(api_id), api_hash)
        
        # Start client with FloodWait handling
        for attempt in range(5):
            try:
                await client.start(bot_token=bot_token)
                break
            except Exception as e:
                wait_sec = getattr(e, 'seconds', None)
                if not wait_sec:
                    m = re.search(r'wait of (\d+) seconds', str(e))
                    if m:
                        wait_sec = int(m.group(1))
                if wait_sec:
                    log(f"[*] Telegram FloodWait on bot auth: sleeping {wait_sec + 3}s (attempt {attempt+1}/5)...")
                    await asyncio.sleep(wait_sec + 3)
                else:
                    log(f"[!] Bot start error: {e}")
                    raise e

        target_peer = int(channel_id) if (str(channel_id).startswith("-100") or str(channel_id).isdigit()) else channel_id
        
        try:
            msg = None
            for up_attempt in range(5):
                try:
                    msg = await client.send_file(
                        target_peer,
                        upload_path,
                        caption=f"{filename}\n\n⚡️ UP via MHB Pro Engine",
                        attributes=[
                            DocumentAttributeFilename(filename),
                            DocumentAttributeVideo(duration=0, w=1920, h=1080, supports_streaming=True)
                        ],
                        supports_streaming=True,
                        progress_callback=tg_progress
                    )
                    break
                except Exception as e:
                    wait_sec = getattr(e, 'seconds', None)
                    if not wait_sec:
                        m = re.search(r'wait of (\d+) seconds', str(e))
                        if m:
                            wait_sec = int(m.group(1))
                    if wait_sec:
                        log(f"[*] Telegram FloodWait on upload: sleeping {wait_sec + 3}s (attempt {up_attempt+1}/5)...")
                        await asyncio.sleep(wait_sec + 3)
                    else:
                        log(f"[!] Send file error: {e}")
                        raise e

            await client.disconnect()
            if not msg:
                raise Exception("Upload failed: msg object is None")
            return msg.id
        finally:
            if created_link and os.path.exists(clean_path):
                try:
                    os.remove(clean_path)
                except Exception:
                    pass

    try:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        msg_id = loop.run_until_complete(_send_file())
        loop.close()
        log(f"[✓] Telegram MTProto Broadcast Complete! Msg ID: {msg_id}")
        return msg_id, channel_id
    except Exception as e:
        log(f"[!] Telegram Broadcast Error: {e}")
        return None, None

def replicate_target_g(base_url, cookie_str, drive_link, custom_links=""):
    base = (base_url or "https://new3.multicloudlinks.com").strip().rstrip("/")
    if not cookie_str or not drive_link:
        raise Exception("MultiCloud missing session cookie or Google Drive link")
    cookie_header = cookie_str.strip()
    if "=" not in cookie_header:
        cookie_header = f"PHPSESSID={cookie_header}"

    log(f"[*] Target G (MultiCloud) creating link on {base}...")
    headers = {
        "Cookie": cookie_header,
        "User-Agent": "Mozilla/5.0 (Linux; Android 16; Pixel 10) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Mobile Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Referer": f"{base}/create",
    }
    r_get = requests.get(f"{base}/create", headers=headers, timeout=25, allow_redirects=False)
    if r_get.status_code in (301, 302) and "login" in r_get.headers.get("Location", "").lower():
        raise Exception("MultiCloud session expired (redirected to login) — update PHPSESSID in Account Pool")
    if r_get.status_code != 200:
        raise Exception(f"MultiCloud /create returned HTTP {r_get.status_code}")

    m = re.search(r'(?:id|name)=["\']csrf_token["\'][^>]*value=["\']([^"\']+)["\']', r_get.text)
    if not m:
        m = re.search(r'value=["\']([a-f0-9]{16,})["\'][^>]*(?:id|name)=["\']csrf_token["\']', r_get.text)
    if not m:
        raise Exception("MultiCloud csrf_token not found on /create page")
    csrf_token = m.group(1)

    m_gd = re.search(r'[?&]id=([a-zA-Z0-9_-]{10,})', drive_link)
    if m_gd and "uc?" in drive_link:
        drive_link = f"https://drive.google.com/file/d/{m_gd.group(1)}/view"

    post_headers = {
        "Cookie": cookie_header,
        "User-Agent": headers["User-Agent"],
        "Origin": base,
        "Referer": f"{base}/create",
        "Accept": "*/*",
        "X-Requested-With": "XMLHttpRequest",
    }
    payload = {
        "csrf_token": csrf_token,
        "drive_link": drive_link,
        "custom_links": custom_links or "",
    }
    r_post = requests.post(f"{base}/links/single_ajax.php", data=payload, headers=post_headers, timeout=30)
    if r_post.status_code != 200:
        raise Exception(f"MultiCloud single_ajax.php returned HTTP {r_post.status_code}: {r_post.text[:200]}")

    data = r_post.json()
    if not data.get("success") or not data.get("link"):
        raise Exception(f"MultiCloud generation failed: {data.get('message') or r_post.text[:200]}")

    raw_link = str(data["link"]).strip()
    full_url = raw_link if raw_link.startswith("http") else f"{base}/{raw_link.lstrip('/')}"
    link_id = full_url.rstrip("/").rsplit("/", 1)[-1]
    log(f"[✓] Target G (MultiCloud) Complete -> {full_url}")
    return link_id, full_url

def resolve_multicloud_fallback_stream(base_url, cookie_str, drive_link):
    import html as _html
    _, mc_view_url = replicate_target_g(base_url, cookie_str, drive_link)
    log(f"[*] Fetching direct R2/CDN stream from MultiCloud fallback page: {mc_view_url}")
    r_view = requests.get(mc_view_url, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}, timeout=20)
    if r_view.status_code != 200:
        raise Exception(f"MultiCloud view page returned HTTP {r_view.status_code}")
    for pat in [
        r"href=['\"](https://dr\d+\.multi2download\.store/d/[^'\"]+)['\"]",
        r"href=['\"](https://reqinstant\.multicloudlinks\.com/\?[^'\"]+)['\"]",
    ]:
        m = re.search(pat, r_view.text)
        if m:
            direct_u = _html.unescape(m.group(1))
            log(f"[✓] Extracted MultiCloud fallback stream URL: {direct_u[:75]}...")
            return direct_u
    raise Exception("No direct download stream URL found on MultiCloud view page")

def build_cf_worker_url(worker, file_id, crypto_key, hmac_key, iv_hex):
    import hmac as hmac_mod
    import subprocess
    from urllib.parse import quote
    domain = (worker.get("worker_url") or "").strip().rstrip("/")
    if not domain or not file_id:
        return ""
    if not domain.startswith(("http://", "https://")):
        domain = "https://" + domain
    if (worker.get("worker_method") or "encrypted_v2").lower() == "direct_id":
        return f"{domain}/?id={quote(file_id, safe='')}"

    ck_bytes = (crypto_key or "3225f86e99e205347b4310e437253bfd").encode("utf-8")
    hk_bytes = (hmac_key or "4d1fbf294186b82d74fff2494c04012364200263d6a36123db0bd08d6be1423c").encode("utf-8")
    iv_str = iv_hex or "f7fe6ac3209483f4de851ab6148ad751"

    def aes_encrypt(plain):
        try:
            from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
            from cryptography.hazmat.primitives import padding as sym_padding
            iv_b = bytes.fromhex(iv_str)
            padder = sym_padding.PKCS7(128).padder()
            padded = padder.update(plain.encode("utf-8")) + padder.finalize()
            enc = Cipher(algorithms.AES(ck_bytes), modes.CBC(iv_b)).encryptor()
            return base64.b64encode(enc.update(padded) + enc.finalize()).decode()
        except Exception:
            key_hex = ck_bytes.hex()
            res = subprocess.run(
                ["openssl", "enc", "-aes-256-cbc", "-K", key_hex, "-iv", iv_str, "-base64", "-A"],
                input=plain.encode("utf-8"),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                check=True,
            )
            return res.stdout.decode().strip()

    try:
        enc_file = aes_encrypt(file_id)
        expiry_ms = int(time.time() * 1000) + (7 * 24 * 60 * 60 * 1000)
        enc_expiry = aes_encrypt(str(expiry_ms))
        mac = hmac_mod.new(hk_bytes, f"{file_id}|{expiry_ms}".encode("utf-8"), hashlib.sha256).hexdigest()
        return f"{domain}/download.aspx?file={quote(enc_file, safe='')}&expiry={quote(enc_expiry, safe='')}&mac={mac}"
    except Exception as e:
        log(f"[!] CF Worker V2 encrypt failed ({e}), falling back to ?id=")
        return f"{domain}/?id={quote(file_id, safe='')}"

def download_via_gdrive_copy_fallback(gd_pool, drive_url, local_path, expected_size, callback_url, callback_token, task_id, cf_workers=None, cf_crypto_key="", cf_hmac_key="", cf_worker_iv=""):
    if not gd_pool or not drive_url:
        raise Exception("Google Drive pool or drive URL missing")
    m_gd = re.search(r'(?:/file/d/|[?&]id=)([a-zA-Z0-9_-]{10,})', drive_url)
    if not m_gd:
        raise Exception(f"Cannot extract Google Drive file ID from: {drive_url}")
    src_gd_id = m_gd.group(1)
    last_err = None
    storage_busy = False
    for acc in gd_pool:
        cid = acc.get("client_id", "")
        csec = acc.get("client_secret", "")
        rtok = acc.get("refresh_token", "")
        if not cid or not csec or not rtok:
            continue
        copy_id = None
        access_token = None
        try:
            r_tok = requests.post("https://oauth2.googleapis.com/token", data={
                "client_id": cid, "client_secret": csec, "refresh_token": rtok, "grant_type": "refresh_token"
            }, timeout=15)
            access_token = r_tok.json().get("access_token")
            if not access_token:
                raise Exception(f"OAuth token refresh failed: {r_tok.text[:150]}")

            # Check storage quota before copying (important for 15GB free accounts)
            need_bytes = expected_size or 0
            try:
                r_meta = requests.get(
                    f"https://www.googleapis.com/drive/v3/files/{src_gd_id}?fields=size&supportsAllDrives=true",
                    headers={"Authorization": f"Bearer {access_token}"}, timeout=10
                )
                if r_meta.status_code == 200 and r_meta.json().get("size"):
                    need_bytes = int(r_meta.json()["size"])
            except Exception:
                pass
            try:
                r_q = requests.get(
                    "https://www.googleapis.com/drive/v3/about?fields=storageQuota(limit,usage)",
                    headers={"Authorization": f"Bearer {access_token}"}, timeout=10
                )
                if r_q.status_code == 200:
                    sq = r_q.json().get("storageQuota", {})
                    lim = int(sq.get("limit", 0) or 0)
                    use = int(sq.get("usage", 0) or 0)
                    free_b = max(0, lim - use)
                    if lim > 0 and need_bytes > 0 and free_b < need_bytes + (50 * 1024 * 1024):
                        storage_busy = True
                        log(f"[!] Skipping GDrive account #{acc.get('id')}: free {free_b/(1024**3):.2f}GB < needed {need_bytes/(1024**3):.2f}GB")
                        continue
            except Exception:
                pass

            log(f"[*] Google Drive Copy Fallback: copying {src_gd_id} to account #{acc.get('id')}...")
            r_cp = requests.post(
                f"https://www.googleapis.com/drive/v3/files/{src_gd_id}/copy?supportsAllDrives=true",
                headers={"Authorization": f"Bearer {access_token}", "Content-Type": "application/json"},
                json={"parents": ["root"]},
                timeout=25
            )
            if r_cp.status_code != 200 or not r_cp.json().get("id"):
                raise Exception(f"Drive copy HTTP {r_cp.status_code}: {r_cp.text[:180]}")
            copy_id = r_cp.json()["id"]

            # Make copied file readable by CF Workers
            try:
                requests.post(
                    f"https://www.googleapis.com/drive/v3/files/{copy_id}/permissions?supportsAllDrives=true",
                    headers={"Authorization": f"Bearer {access_token}", "Content-Type": "application/json"},
                    json={"role": "reader", "type": "anyone"},
                    timeout=10
                )
            except Exception:
                pass

            # 1) Try CF Workers first (DriveShare V2 encrypted / direct)
            if cf_workers:
                for w in cf_workers:
                    cf_url = build_cf_worker_url(w, copy_id, cf_crypto_key, cf_hmac_key, cf_worker_iv)
                    if not cf_url:
                        continue
                    try:
                        log(f"[*] Trying CF Worker [{w.get('name')}] for copied file {copy_id}...")
                        total_downloaded = 0
                        start_time = time.time()
                        last_hb = start_time
                        with requests.get(cf_url, headers={"User-Agent": "Mozilla/5.0"}, stream=True, timeout=45, allow_redirects=True) as r:
                            ctype = (r.headers.get("Content-Type") or "").lower()
                            if r.status_code not in (200, 206) or "text/html" in ctype or "application/json" in ctype:
                                raise Exception(f"CF Worker HTTP {r.status_code} ({ctype})")
                            with open(local_path, "wb") as f:
                                for chunk in r.iter_content(chunk_size=1024 * 1024 * 2):
                                    if chunk:
                                        f.write(chunk)
                                        total_downloaded += len(chunk)
                                        now = time.time()
                                        if now - last_hb >= 3 and callback_url and callback_token:
                                            elapsed = now - start_time
                                            speed_mbps = (total_downloaded * 8 / (1024 * 1024)) / (elapsed if elapsed > 0 else 1)
                                            pct = (total_downloaded / expected_size * 100) if expected_size > 0 else 25.0
                                            try:
                                                requests.post(callback_url, json={
                                                    "task_id": task_id, "status": "active",
                                                    "step": f"downloading CF Worker ({pct:.1f}%)",
                                                    "progress_pct": round(pct * 0.5, 1),
                                                    "speed_mbps": round(speed_mbps, 2),
                                                    "bytes_streamed": total_downloaded,
                                                    "file_size": expected_size or total_downloaded
                                                }, headers={"Content-Type": "application/json", "X-API-Key": callback_token}, timeout=3)
                                            except Exception:
                                                pass
                                            last_hb = now
                        if total_downloaded >= 1024 * 1024:
                            log(f"[✓] CF Worker Stream Complete: {total_downloaded / (1024*1024):.2f} MB")
                            return total_downloaded, ""
                        raise Exception(f"CF Worker downloaded too small ({total_downloaded} bytes)")
                    except Exception as cf_err:
                        log(f"[!] CF Worker [{w.get('name')}] failed: {cf_err}")

            # 2) Fallback: stream via Bearer alt=media
            log(f"[✓] Google Drive Copy ({copy_id}) — streaming via Bearer alt=media...")

            dl_url = f"https://www.googleapis.com/drive/v3/files/{copy_id}?alt=media&acknowledgeAbuse=true"
            total_downloaded = 0
            start_time = time.time()
            last_hb = start_time
            with requests.get(dl_url, headers={"Authorization": f"Bearer {access_token}"}, stream=True, timeout=45) as r:
                if r.status_code not in (200, 206):
                    raise Exception(f"Drive alt=media HTTP {r.status_code}: {r.text[:180]}")
                with open(local_path, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024 * 2):
                        if chunk:
                            f.write(chunk)
                            total_downloaded += len(chunk)
                            now = time.time()
                            if now - last_hb >= 3 and callback_url and callback_token:
                                elapsed = now - start_time
                                speed_mbps = (total_downloaded * 8 / (1024 * 1024)) / (elapsed if elapsed > 0 else 1)
                                pct = (total_downloaded / expected_size * 100) if expected_size > 0 else 25.0
                                try:
                                    requests.post(callback_url, json={
                                        "task_id": task_id, "status": "active",
                                        "step": f"downloading GDrive Copy ({pct:.1f}%)",
                                        "progress_pct": round(pct * 0.5, 1),
                                        "speed_mbps": round(speed_mbps, 2),
                                        "bytes_streamed": total_downloaded,
                                        "file_size": expected_size or total_downloaded
                                    }, headers={"Content-Type": "application/json", "X-API-Key": callback_token}, timeout=3)
                                except Exception:
                                    pass
                                last_hb = now
            if total_downloaded < 1024 * 1024:
                raise Exception(f"Drive copy downloaded size too small ({total_downloaded} bytes)")
            log(f"[✓] Google Drive Copy Stream Complete: {total_downloaded / (1024*1024):.2f} MB")
            return total_downloaded, ""
        except Exception as e:
            last_err = e
            if any(k in str(e) for k in ("403", "rate limit", "Quota", "storageQuota")):
                storage_busy = True
            log(f"[!] GDrive Copy account #{acc.get('id')} failed: {e}")
        finally:
            if copy_id and access_token:
                try:
                    requests.delete(
                        f"https://www.googleapis.com/drive/v3/files/{copy_id}",
                        headers={"Authorization": f"Bearer {access_token}"},
                        timeout=10
                    )
                    log(f"[*] Auto-deleted temporary Google Drive copy: {copy_id}")
                except Exception:
                    pass
    if storage_busy:
        raise Exception(f"gdrive_storage_busy: {last_err or 'Google Drive account full/busy, waiting in queue'}")
    raise last_err or Exception("All Google Drive Copy pool accounts failed")

def report_telemetry_receipt(callback_url, callback_token, payload):
    log("[*] Pushing shard replication receipt to controller...")
    headers = {
        "Content-Type": "application/json",
        "X-API-Key": callback_token
    }
    r = requests.post(callback_url, json=payload, headers=headers, timeout=30)
    log(f"[*] Receipt delivery response: HTTP {r.status_code}")

def main():
    parser = argparse.ArgumentParser(description="Distributed Cluster Shard Mirror Node")
    parser.add_argument("--task-id", dest="task_id", default="")
    parser.add_argument("--file-id", dest="legacy_file_id", default="")
    parser.add_argument("--controller", dest="controller", default="")
    parser.add_argument("--callback-url", dest="legacy_callback_url", default="")
    parser.add_argument("--token", dest="token", default="")
    parser.add_argument("--callback-token", dest="legacy_callback_token", default="")
    parser.add_argument("--config-env", dest="config_env", default="")
    
    args = parser.parse_args()
    task_id = (args.task_id or args.legacy_file_id or os.environ.get("TASK_ID", "")).strip()
    callback_url = args.controller or args.legacy_callback_url or os.environ.get("CONTROLLER", "")
    callback_token = args.token or args.legacy_callback_token or os.environ.get("AUTH_TOKEN", "")
    
    cfg = {}
    config_env = args.config_env or os.environ.get("CONFIG_ENV", "")
    if config_env:
        try:
            cfg = json.loads(base64.b64decode(config_env).decode("utf-8"))
        except Exception as e:
            log(f"[!] Warning: Failed to parse config_env: {e}")
            
    resolver_url = cfg.get("r", "")
    resolver_key = cfg.get("r_key") or callback_token
    endpoint_a = cfg.get("e_a", "")
    endpoint_a_view = cfg.get("e_a_view", "")
    endpoint_b = cfg.get("e_b", "")
    gateway_b_fmt = cfg.get("e_b_fmt", "")
    endpoint_c = cfg.get("e_c", "")
    endpoint_c_up = cfg.get("e_c_up", "")
    key_a = cfg.get("k_a", "")
    key_a_pool = cfg.get("k_a_pool", []) or []
    banned_pd_keys_found = []
    key_c = cfg.get("k_c", "")
    
    s3_endpoint = cfg.get("s3_host", "")
    s3_key = cfg.get("s3_key", "")
    s3_sec = cfg.get("s3_sec", "")
    s3_bkt = cfg.get("s3_bkt", "")
    s3_dom = cfg.get("s3_dom", "")
    s3_active = cfg.get("t_s3", False)
    
    target_a_active = cfg.get("t_a", True)
    target_b_active = cfg.get("t_b", True)
    target_c_active = cfg.get("t_c", True)
    target_d_active = cfg.get("t_d", False)
    d_ttl_days = int(cfg.get("d_ttl", 90) or 90)
    d_email = cfg.get("d_email", "")
    d_pass = cfg.get("d_pass", "")
    target_e_active = cfg.get("t_e", False)
    e_cookie = cfg.get("k_e", "")
    e_folder = cfg.get("e_folder", "/MHB")
    e_acc_id = int(cfg.get("e_acc_id", 0) or 0)
    e_max_gb = float(cfg.get("e_max_gb", 3.8) or 3.8)
    e_max_bytes = int(e_max_gb * 1024 * 1024 * 1024)
    target_f_active = cfg.get("t_f", False)
    f_key = cfg.get("k_f", "")
    f_folder = cfg.get("f_folder", "")
    f_mode = cfg.get("f_mode", "chunk") or "chunk"
    f_acc_id = int(cfg.get("f_acc_id", 0) or 0)
    target_g_active = cfg.get("t_g", False)
    g_base_url = (cfg.get("mc_url", "") or "https://new3.multicloudlinks.com").rstrip("/")
    g_cookie = cfg.get("k_g", "")
    g_acc_id = int(cfg.get("g_acc_id", 0) or 0)
    mc_drive_url = cfg.get("mc_drive_url", "") or ""
    gd_pool = cfg.get("gd_pool", []) or []
    
    tg_active = cfg.get("t_tg", False)
    tg_bot_token = cfg.get("tg_token") or cfg.get("tg_bot", "")
    tg_api_id = cfg.get("tg_api_id") or cfg.get("tg_id", "")
    tg_api_hash = cfg.get("tg_api_hash") or cfg.get("tg_hash", "")
    tg_channel = cfg.get("tg_channel") or cfg.get("tg_chan", "")
    
    log("===========================================================")
    log(f"[*] Initializing Parallel Cluster Shard Worker for: {task_id}")
    log(f"[*] Targets: Pixeldrain={target_a_active}, Gofile={target_b_active}, Vikingfile={target_c_active}, TransferIt={target_d_active}, TeraBox={target_e_active}, OdinFile={target_f_active}({f_mode}), MultiCloud={target_g_active}, R2={s3_active}, TG={tg_active}")
    log("===========================================================")
    
    source_url = cfg.get("src_url", "")
    fallback_url = cfg.get("fallback", "")
    filename = cfg.get("filename", "")
    expected_size = int(cfg.get("file_size", 0))
    existing_s3_url = ""
    target_shard_id = cfg.get("file_id") or task_id
    
    # If source_url is empty OR is a raw Google Drive web page link, resolve fresh direct stream CDN link
    is_raw_gdrive = "drive.google.com/file/d/" in source_url or "drive.google.com/open" in source_url
    if not source_url or is_raw_gdrive:
        log(f"[*] Source is not a direct stream link (is_raw_gdrive={is_raw_gdrive}). Resolving via DriveShare...")
        res = resolve_shard_metadata(target_shard_id, resolver_url, resolver_key)
        if not filename or is_raw_gdrive:
            filename = res["filename"]
        if expected_size <= 0 or is_raw_gdrive:
            expected_size = res["file_size"]
        source_url = res["source_url"]
        existing_s3_url = res.get("existing_s3_url", "")
        if not mc_drive_url and res.get("drive_link"):
            mc_drive_url = res.get("drive_link", "")

    if target_g_active and not mc_drive_url:
        try:
            res_mc = resolve_shard_metadata(target_shard_id, resolver_url, resolver_key)
            mc_drive_url = res_mc.get("drive_link", "") or ""
        except Exception as e_mc:
            log(f"[!] MultiCloud Drive link resolve warning: {e_mc}")

    if "transfer.it/t/" in source_url:
        try:
            resolved_ti = resolve_transferit_source(source_url)
            if resolved_ti:
                log("[*] Resolved direct Transfer.it stream URL")
                source_url = resolved_ti
        except Exception as e:
            log(f"[!] Transfer.it source resolve warning: {e}")

    if "transfer.it/t/" in fallback_url:
        try:
            resolved_ti_fb = resolve_transferit_source(fallback_url)
            if resolved_ti_fb:
                fallback_url = resolved_ti_fb
        except Exception:
            pass
        
    if not filename:
        filename = f"shard_{target_shard_id}.mkv"

    # Enforce media filename validation
    if not is_valid_media_filename(filename):
        raise Exception(f"Prohibited non-media filename: '{filename}' (only videos and archives permitted)")
        
    ext = ".mkv"
    if filename and "." in filename:
        ext = "." + filename.rsplit(".", 1)[-1]
    temp_file = f"/tmp/shard_{task_id}_{int(time.time())}{ext}"
    if os.name == "nt":
        temp_file = os.path.join(os.environ.get("TEMP", "."), f"shard_{task_id}{ext}")
        
    actual_size, detected_fn = 0, ""
    try:
        try:
            actual_size, detected_fn = stream_source_buffer(
                source_url, fallback_url, temp_file, expected_size,
                callback_url, callback_token, task_id
            )
        except Exception as dl_err:
            err_s = str(dl_err)
            is_retryable_src = any(code in err_s for code in ("HTTP 403", "HTTP 404", "HTTP 410", "IncompleteRead", "ChunkedEncodingError", "Stream aborted", "Prohibited Content-Type", "below 1MB"))
            if is_retryable_src and target_shard_id and resolver_url:
                log(f"[!] Source failed ({dl_err}); fetching fresh URL from DriveShare resolver and retrying...")
                try:
                    res_fresh = resolve_shard_metadata(target_shard_id, resolver_url, resolver_key)
                    source_url = res_fresh["source_url"]
                    if not existing_s3_url:
                        existing_s3_url = res_fresh.get("existing_s3_url", "")
                    if not mc_drive_url and res_fresh.get("drive_link"):
                        mc_drive_url = res_fresh.get("drive_link", "")
                    actual_size, detected_fn = stream_source_buffer(
                        source_url, fallback_url, temp_file, expected_size,
                        callback_url, callback_token, task_id
                    )
                except Exception as dl_err2:
                    mc_err = dl_err2
                    if g_cookie and mc_drive_url:
                        try:
                            log(f"[!] Fresh DriveShare source also failed ({dl_err2}); trying MultiCloud temporary fallback...")
                            mc_stream_url = resolve_multicloud_fallback_stream(g_base_url, g_cookie, mc_drive_url)
                            actual_size, detected_fn = stream_source_buffer(
                                mc_stream_url, "", temp_file, expected_size,
                                callback_url, callback_token, task_id
                            )
                        except Exception as e_mc2:
                            mc_err = e_mc2
                    if not os.path.exists(temp_file) or os.path.getsize(temp_file) < 1024 * 1024:
                        if gd_pool and mc_drive_url:
                            log(f"[!] Trying Google Drive Copy Fallback ({mc_err})...")
                            actual_size, detected_fn = download_via_gdrive_copy_fallback(
                                gd_pool, mc_drive_url, temp_file, expected_size,
                                callback_url, callback_token, task_id,
                                cf_workers=cfg.get("cf_workers") or [],
                                cf_crypto_key=cfg.get("cf_crypto_key", ""),
                                cf_hmac_key=cfg.get("cf_hmac_key", ""),
                                cf_worker_iv=cfg.get("cf_worker_iv", "")
                            )
                        else:
                            raise mc_err
            else:
                raise
        if detected_fn and is_valid_media_filename(detected_fn):
            filename = detected_fn
            log(f"[*] Resolved stream filename from headers: {filename}")
            
        log("🚀 [*] Dispatching parallel multi-threaded replication...")
        
        target_a_id, target_a_url = None, None
        target_b_id, target_b_url = None, None
        target_c_id, target_c_url = None, None
        target_d_id, target_d_url, target_d_node = None, None, None
        target_e_id, target_e_url = None, None
        target_f_id, target_f_url = None, None
        target_g_id, target_g_url = None, None
        s3_final_key, s3_final_url = None, None
        tg_final_msg_id, tg_final_channel = None, None
        
        futures = {}
        target_labels = {
            "s3": "Cloudflare R2",
            "target_a": "Pixeldrain",
            "target_b": "Gofile",
            "target_c": "Vikingfile",
            "target_d": "Transfer.it",
            "target_e": "TeraBox",
            "target_f": "OdinFile",
            "target_g": "MultiCloud",
            "telegram": "Telegram",
        }
        def _iter_futures_with_timeout(futs, timeout_sec=360):
            try:
                for _f in concurrent.futures.as_completed(futs, timeout=timeout_sec):
                    yield _f
            except concurrent.futures.TimeoutError:
                pending = [target_labels.get(t, t) for f, t in futs.items() if not f.done()]
                log(f"[!] Warning: Timed out after {timeout_sec}s waiting for slow target(s): {', '.join(pending)} - finalizing completed mirrors")

        # PRIORITY 1: Always upload Cloudflare R2 FIRST with dedicated bandwidth & instant callback
        if s3_active and s3_key and s3_sec:
            log("⚡ [*] Priority 1: Uploading to Cloudflare R2 first...")
            if callback_url:
                report_telemetry_receipt(callback_url, callback_token, {
                    "task_id": task_id,
                    "file_id": target_shard_id,
                    "filename": filename,
                    "file_size": actual_size,
                    "status": "active",
                    "progress_pct": 52.0,
                    "step": "Priority 1: uploading Cloudflare R2...",
                })
            try:
                s3_final_key, s3_final_url = replicate_object_storage_s3(
                    temp_file, filename, s3_endpoint, s3_key, s3_sec, s3_bkt, s3_dom
                )
                if s3_final_url and callback_url:
                    log("⚡ [*] R2 Complete! Sending instant partial_ready callback to Engine & MHBCLOUD...")
                    report_telemetry_receipt(callback_url, callback_token, {
                        "task_id": task_id,
                        "file_id": target_shard_id,
                        "filename": filename,
                        "file_size": actual_size,
                        "status": "partial_ready",
                        "progress_pct": 62.0,
                        "step": "Cloudflare R2 ready (instant callback sent), uploading remaining mirrors...",
                        "s3_key": s3_final_key,
                        "s3_url": s3_final_url,
                    })
            except Exception as e:
                log(f"[!] Warning: Priority 1 R2 upload failed: {e}")

        executor = concurrent.futures.ThreadPoolExecutor(max_workers=7)
        if True:
                
            if target_a_active and endpoint_a:
                futures[executor.submit(
                    replicate_target_a, temp_file, filename,
                    endpoint_a, endpoint_a_view, key_a, key_a_pool, banned_pd_keys_found
                )] = "target_a"
                
            if target_b_active and endpoint_b:
                futures[executor.submit(
                    replicate_target_b, temp_file, filename,
                    endpoint_b, gateway_b_fmt
                )] = "target_b"
                
            if target_c_active and endpoint_c:
                futures[executor.submit(
                    replicate_target_c, temp_file, filename,
                    endpoint_c, endpoint_c_up, key_c
                )] = "target_c"

            if target_d_active:
                futures[executor.submit(
                    replicate_target_d, temp_file, filename,
                    d_ttl_days, d_email, d_pass
                )] = "target_d"

            if target_e_active and e_cookie:
                if e_max_bytes > 0 and actual_size >= e_max_bytes:
                    log(f"[*] Skipping TeraBox: file size {actual_size / (1024**3):.2f} GB >= limit {e_max_gb:.2f} GB")
                else:
                    futures[executor.submit(
                        replicate_target_e, temp_file, filename,
                        e_cookie, e_folder
                    )] = "target_e"
                
            if target_f_active:
                futures[executor.submit(
                    replicate_target_f, temp_file, filename,
                    f_key, f_folder, f_mode, source_url, fallback_url
                )] = "target_f"

            if target_g_active and g_cookie:
                if mc_drive_url:
                    futures[executor.submit(
                        replicate_target_g, g_base_url, g_cookie, mc_drive_url
                    )] = "target_g"
                else:
                    log("[!] Skipping MultiCloud: no Google Drive link available for this file")

            if tg_active and tg_bot_token and tg_api_id and tg_api_hash and tg_channel:
                futures[executor.submit(
                    replicate_telegram, temp_file, filename,
                    tg_bot_token, tg_api_id, tg_api_hash, tg_channel,
                    callback_url, callback_token, task_id
                )] = "telegram"
                
            total_active_targets = len(futures)
            has_tg = any(t == "telegram" for t in futures.values())
            non_tg_futures = [fut for fut, t in futures.items() if t != "telegram"]
            instant_callback_sent = False

            if total_active_targets > 0 and callback_url:
                target_names = [target_labels.get(t, t) for t in futures.values()]
                initial_step = f"uploading to {total_active_targets} targets ({', '.join(target_names)})"
                report_telemetry_receipt(callback_url, callback_token, {
                    "task_id": task_id,
                    "file_id": target_shard_id,
                    "filename": filename,
                    "file_size": actual_size,
                    "status": "active",
                    "progress_pct": 52.0,
                    "step": initial_step,
                })

            completed_targets = 0
            done_labels = []
            if s3_final_url:
                done_labels.append("Cloudflare R2")
            upload_timeout = max(360, min(2700, int((actual_size / (1024 * 1024 * 1024)) * 180) + 300))
            hb_stop = threading.Event()
            def _upload_heartbeat():
                while not hb_stop.wait(120):
                    if callback_url and callback_token:
                        pending_lbls = [target_labels.get(t, t) for f, t in futures.items() if not f.done()]
                        if not pending_lbls:
                            break
                        try:
                            report_telemetry_receipt(callback_url, callback_token, {
                                "task_id": task_id,
                                "file_id": target_shard_id,
                                "filename": filename,
                                "file_size": actual_size,
                                "status": "active",
                                "step": f"uploading ({', '.join(pending_lbls)})...",
                            })
                        except Exception:
                            pass
            if total_active_targets > 0 and callback_url:
                threading.Thread(target=_upload_heartbeat, daemon=True).start()
            for fut in _iter_futures_with_timeout(futures, upload_timeout):
                t_name = futures[fut]
                lbl = target_labels.get(t_name, t_name)
                try:
                    res = fut.result()
                    if t_name == "s3":
                        s3_final_key, s3_final_url = res
                    elif t_name == "target_a":
                        target_a_id, target_a_url = res
                    elif t_name == "target_b":
                        target_b_id, target_b_url = res
                    elif t_name == "target_c":
                        target_c_id, target_c_url = res
                    elif t_name == "target_d":
                        target_d_id, target_d_url, target_d_node = res
                    elif t_name == "target_e":
                        target_e_id, target_e_url = res
                    elif t_name == "target_f":
                        target_f_id, target_f_url = res
                    elif t_name == "target_g":
                        target_g_id, target_g_url = res
                    elif t_name == "telegram":
                        tg_final_msg_id, tg_final_channel = res
                    done_labels.append(lbl)
                except Exception as e:
                    log(f"[!] Warning: Replication worker '{t_name}' failed: {e}")
                    done_labels.append(f"{lbl} (failed)")

                completed_targets += 1

                # INSTANT PRE-TELEGRAM CALLBACK:
                # If Telegram is running in parallel and all web storage mirrors are finished,
                # immediately notify DriveShare and controller so users don't have to wait for Telegram!
                non_tg_done = bool(non_tg_futures) and all(f.done() for f in non_tg_futures)
                has_mirror = bool(s3_final_url or existing_s3_url or target_a_url or target_b_url or target_c_url or target_d_url or target_e_url or target_f_url or target_g_url)
                if has_tg and non_tg_done and has_mirror and not instant_callback_sent:
                    instant_callback_sent = True
                    log("⚡ [*] Instant Pre-Telegram Callback: All web storage mirrors ready! Dispatching instant callbacks...")
                    
                    mirror_done_labels = [l for l in done_labels if "Telegram" not in l]
                    mirror_step = f"mirrors ready ({', '.join(mirror_done_labels)}) - broadcasting to Telegram..."
                    
                    # 1. Report mirrors_ready to Controller on VPS
                    if callback_url and callback_token:
                        try:
                            report_telemetry_receipt(callback_url, callback_token, {
                                "task_id": task_id,
                                "file_id": target_shard_id,
                                "filename": filename,
                                "file_size": actual_size,
                                "status": "mirrors_ready",
                                "progress_pct": 75.0,
                                "step": mirror_step,
                                "relay_a_id": target_a_id,
                                "relay_a_url": target_a_url,
                                "relay_b_id": target_b_id,
                                "relay_b_url": target_b_url,
                                "relay_c_url": target_c_url,
                                "relay_d_id": target_d_id,
                                "relay_d_url": target_d_url,
                                "transferit_handle": target_d_id,
                                "transferit_node_id": target_d_node,
                                "transferit_url": target_d_url,
                                "relay_e_id": target_e_id,
                                "relay_e_url": target_e_url,
                                "terabox_fs_id": target_e_id,
                                "terabox_url": target_e_url,
                                "terabox_account_id": e_acc_id if target_e_url else 0,
                                "relay_f_id": target_f_id,
                                "relay_f_url": target_f_url,
                                "odinfile_code": target_f_id,
                                "odinfile_url": target_f_url,
                                "odinfile_account_id": f_acc_id if target_f_url else 0,
                                "relay_g_id": target_g_id,
                                "relay_g_url": target_g_url,
                                "multicloud_url": target_g_url,
                                "multicloud_account_id": g_acc_id if target_g_url else 0,
                                "s3_key": s3_final_key,
                                "s3_url": s3_final_url or existing_s3_url,
                            })
                            log(f"[✓] Controller received mirrors_ready for {target_shard_id}")
                        except Exception as e:
                            log(f"[!] Controller instant callback failed: {e}")
                            
                    # 2. Direct POST to DriveShare secondary worker callback
                    ds_url = "https://new.driveshare.top/api/secondary-worker/callback"
                    ds_payload = {
                        "unique_id": target_shard_id,
                        "r2_url": s3_final_url or existing_s3_url or "",
                        "pixeldrain_url": target_a_id or "",
                        "gofile_url": target_b_url or "",
                        "vikingfile_url": target_c_url or "",
                        "transferit_url": target_d_url or "",
                        "terabox_url": target_e_url or "",
                        "odinfile_url": target_f_url or "",
                        "multicloud_url": target_g_url or ""
                    }
                    try:
                        ds_r = requests.post(ds_url, json=ds_payload, timeout=10)
                        log(f"[✓] DriveShare instant callback notified: {ds_r.status_code}")
                    except Exception as e:
                        log(f"[!] DriveShare instant callback failed: {e}")

                    # 3. Direct POST to user_cb if specified and not identical
                    user_cb = cfg.get("user_cb")
                    if user_cb and user_cb != ds_url:
                        try:
                            requests.post(user_cb, json=ds_payload, timeout=10)
                            log(f"[✓] User callback notified: {user_cb}")
                        except Exception as e:
                            log(f"[!] User callback error: {e}")

                if total_active_targets > 0 and callback_url and (not instant_callback_sent or t_name == "telegram"):
                    pct = round(52.0 + (completed_targets / total_active_targets) * 45.0, 1)
                    if pct >= 99.0:
                        pct = 98.0
                    step_msg = f"uploaded {completed_targets}/{total_active_targets} targets ({', '.join(done_labels)})"
                    report_telemetry_receipt(callback_url, callback_token, {
                        "task_id": task_id,
                        "file_id": target_shard_id,
                        "filename": filename,
                        "file_size": actual_size,
                        "status": "partial_ready",
                        "progress_pct": pct,
                        "step": step_msg,
                        "relay_a_id": target_a_id,
                        "relay_a_url": target_a_url,
                        "relay_b_id": target_b_id,
                        "relay_b_url": target_b_url,
                        "relay_c_url": target_c_url,
                        "relay_d_id": target_d_id,
                        "relay_d_url": target_d_url,
                        "transferit_handle": target_d_id,
                        "transferit_node_id": target_d_node,
                        "transferit_url": target_d_url,
                        "relay_e_id": target_e_id,
                        "relay_e_url": target_e_url,
                        "terabox_fs_id": target_e_id,
                        "terabox_url": target_e_url,
                        "terabox_account_id": e_acc_id if target_e_url else 0,
                        "relay_f_id": target_f_id,
                        "relay_f_url": target_f_url,
                        "odinfile_code": target_f_id,
                        "odinfile_url": target_f_url,
                        "odinfile_account_id": f_acc_id if target_f_url else 0,
                        "relay_g_id": target_g_id,
                        "relay_g_url": target_g_url,
                        "multicloud_url": target_g_url,
                        "multicloud_account_id": g_acc_id if target_g_url else 0,
                        "s3_key": s3_final_key,
                        "s3_url": s3_final_url or existing_s3_url,
                        "banned_pd_keys": banned_pd_keys_found,
                        "telegram_msg_id": tg_final_msg_id,
                        "telegram_channel_id": tg_final_channel,
                    })
            hb_stop.set()
        executor.shutdown(wait=False, cancel_futures=True)
                    
        receipt = {
            "task_id": task_id,
            "file_id": target_shard_id,
            "filename": filename,
            "file_size": actual_size,
            "status": "completed",
            "progress_pct": 100.0,
            "relay_a_id": target_a_id,
            "relay_a_url": target_a_url,
            "relay_b_id": target_b_id,
            "relay_b_url": target_b_url,
            "relay_c_url": target_c_url,
            "relay_d_id": target_d_id,
            "relay_d_url": target_d_url,
            "transferit_handle": target_d_id,
            "transferit_node_id": target_d_node,
            "transferit_url": target_d_url,
            "relay_e_id": target_e_id,
            "relay_e_url": target_e_url,
            "terabox_fs_id": target_e_id,
            "terabox_url": target_e_url,
            "terabox_account_id": e_acc_id if target_e_url else 0,
            "relay_f_id": target_f_id,
            "relay_f_url": target_f_url,
            "odinfile_code": target_f_id,
            "odinfile_url": target_f_url,
            "odinfile_account_id": f_acc_id if target_f_url else 0,
            "relay_g_id": target_g_id,
            "relay_g_url": target_g_url,
            "multicloud_url": target_g_url,
            "multicloud_account_id": g_acc_id if target_g_url else 0,
            "s3_key": s3_final_key,
            "s3_url": s3_final_url or existing_s3_url,
            "banned_pd_keys": banned_pd_keys_found,
            "telegram_msg_id": tg_final_msg_id,
            "telegram_channel_id": tg_final_channel
        }
        
        report_telemetry_receipt(callback_url, callback_token, receipt)
        log("[✓] All shard replication tasks successfully completed.")

    except Exception as e:
        log(f"[!] Worker execution failed: {e}")
        if callback_url and callback_token:
            try:
                report_telemetry_receipt(callback_url, callback_token, {
                    "task_id": task_id,
                    "file_id": target_shard_id,
                    "filename": filename,
                    "status": "failed",
                    "step": f"worker error: {str(e)[:120]}",
                    "error_message": str(e)[:500],
                })
            except Exception:
                pass
        raise
        
    finally:
        if os.path.exists(temp_file):
            try:
                os.remove(temp_file)
                log("[*] Local scratch buffer cleaned up.")
            except:
                pass

if __name__ == "__main__":
    main()
