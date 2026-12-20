import os
import re
import math
import uuid
import time
import json
import shutil
import threading
import subprocess
from typing import Dict, Any, Optional
import requests
from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI(title="MeetFlow MP3 Engine v2.2")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

JOBS: Dict[str, Dict[str, Any]] = {}
JOB_CONTROLS: Dict[str, Dict[str, Any]] = {}
MAX_CONCURRENT_JOBS = int(os.environ.get("MAX_CONCURRENT_JOBS", "1"))
JOB_SEMAPHORE = threading.Semaphore(MAX_CONCURRENT_JOBS)
API_SECRET = os.environ.get("MEETFLOW_API_KEY", "").strip()


class JobCancelled(Exception):
    pass


class JobRequest(BaseModel):
    file_id: str
    access_token: str
    bitrate: str = "64k"
    max_min: int = 60
    public_share: bool = True


def _headers(token: str) -> Dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _check_cancel(job_id: str):
    ctrl = JOB_CONTROLS.get(job_id)
    if ctrl and ctrl["cancel"].is_set():
        raise JobCancelled("Đã huỷ tiến trình theo yêu cầu.")


def _kill_job_proc(job_id: str):
    ctrl = JOB_CONTROLS.get(job_id)
    if not ctrl:
        return
    proc = ctrl.get("proc")
    if proc and proc.poll() is None:
        try:
            proc.terminate()
            proc.wait(timeout=2)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass


def _retry_call(fn, retries: int = 4, delay: float = 2.0, job_id: Optional[str] = None):
    last_err = None
    for attempt in range(retries):
        if job_id:
            _check_cancel(job_id)
        try:
            return fn()
        except JobCancelled:
            raise
        except Exception as e:
            last_err = e
            if attempt < retries - 1:
                time.sleep(delay * (attempt + 1))
    raise last_err


def _cleanup_old_jobs():
    now = time.time()
    stale = [k for k, v in JOBS.items() if now - v.get("created_at", now) > 3600]
    for k in stale:
        JOBS.pop(k, None)
        JOB_CONTROLS.pop(k, None)


def _fmt_dur(sec: float) -> str:
    sec_i = max(0, int(round(sec)))
    h, rem = divmod(sec_i, 3600)
    m, s = divmod(rem, 60)
    return f"{h}:{m:02d}:{s:02d}" if h > 0 else f"{m:02d}:{s:02d}"


def _get_or_create_fallback_folder(token: str, name: str = "Meet_MP3", job_id: Optional[str] = None) -> str:
    q = f"name='{name}' and mimeType='application/vnd.google-apps.folder' and trashed=false"
    r = _retry_call(lambda: requests.get(
        "https://www.googleapis.com/drive/v3/files",
        headers=_headers(token),
        params={"q": q, "fields": "files(id)"},
        timeout=30,
    ), job_id=job_id)
    r.raise_for_status()
    files = r.json().get("files", [])
    if files:
        return files[0]["id"]

    cr = _retry_call(lambda: requests.post(
        "https://www.googleapis.com/drive/v3/files",
        headers={**_headers(token), "Content-Type": "application/json"},
        json={"name": name, "mimeType": "application/vnd.google-apps.folder"},
        timeout=30,
    ), job_id=job_id)
    cr.raise_for_status()
    return cr.json()["id"]


def _find_existing_mp3(token: str, mp3_name: str, parents: list):
    esc_name = mp3_name.replace("\\", "\\\\").replace("'", "\\'")
    folders = list(parents or [])
    try:
        q_fb = "name='Meet_MP3' and mimeType='application/vnd.google-apps.folder' and trashed=false"
        r_fb = requests.get(
            "https://www.googleapis.com/drive/v3/files",
            headers=_headers(token),
            params={"q": q_fb, "fields": "files(id)"},
            timeout=20,
        )
        if r_fb.ok and r_fb.json().get("files"):
            fb_id = r_fb.json()["files"][0]["id"]
            if fb_id not in folders:
                folders.append(fb_id)
    except Exception:
        pass

    for folder_id in folders:
        try:
            q = f"name='{esc_name}' and mimeType='audio/mpeg' and trashed=false and '{folder_id}' in parents"
            r = requests.get(
                "https://www.googleapis.com/drive/v3/files",
                headers=_headers(token),
                params={
                    "q": q,
                    "fields": "files(id, name, size)",
                    "supportsAllDrives": "true",
                    "includeItemsFromAllDrives": "true",
                },
                timeout=20,
            )
            if r.ok and r.json().get("files"):
                return r.json()["files"][0]
        except Exception:
            continue
    return None


def _share_public(token: str, file_id: str):
    try:
        requests.post(
            f"https://www.googleapis.com/drive/v3/files/{file_id}/permissions",
            headers={**_headers(token), "Content-Type": "application/json"},
            params={"supportsAllDrives": "true"},
            json={"type": "anyone", "role": "reader"},
            timeout=20,
        )
    except Exception:
        pass


def _get_duration(filepath: str) -> float:
    try:
        out = subprocess.check_output(
            [
                "ffprobe", "-v", "error",
                "-show_entries", "format=duration",
                "-of", "default=noprint_wrappers=1:nokey=1",
                filepath,
            ],
            text=True,
        ).strip()
        return float(out)
    except Exception:
        return 0.0


def _resumable_upload(
    token: str,
    filepath: str,
    mp3_name: str,
    parents: list,
    job: dict,
    part_idx: int,
    total_parts: int,
    job_id: str,
) -> str:
    file_size = os.path.getsize(filepath)
    p_txt = f" (Phần {part_idx + 1}/{total_parts})" if total_parts > 1 else ""

    def _init_session(parent_list):
        body = {"name": mp3_name, "mimeType": "audio/mpeg"}
        if parent_list:
            body["parents"] = parent_list
        return _retry_call(lambda: requests.post(
            "https://www.googleapis.com/upload/drive/v3/files",
            headers={
                **_headers(token),
                "Content-Type": "application/json; charset=UTF-8",
                "X-Upload-Content-Type": "audio/mpeg",
                "X-Upload-Content-Length": str(file_size),
            },
            params={"uploadType": "resumable", "supportsAllDrives": "true", "fields": "id"},
            data=json.dumps(body),
            timeout=30,
        ), job_id=job_id)

    init_resp = _init_session(parents)
    if init_resp.status_code in (403, 404):
        fb_id = _get_or_create_fallback_folder(token, job_id=job_id)
        init_resp = _init_session([fb_id])

    init_resp.raise_for_status()
    upload_url = init_resp.headers["Location"]

    chunk_size = 2 * 1024 * 1024
    uploaded_bytes = 0
    with open(filepath, "rb") as f:
        while uploaded_bytes < file_size:
            _check_cancel(job_id)
            chunk = f.read(chunk_size)
            if not chunk:
                break
            start = uploaded_bytes
            end = uploaded_bytes + len(chunk) - 1

            def _put_chunk(c=chunk, s=start, e=end):
                resp = requests.put(
                    upload_url,
                    headers={
                        "Content-Length": str(len(c)),
                        "Content-Range": f"bytes {s}-{e}/{file_size}",
                    },
                    data=c,
                    timeout=180,
                )
                if resp.status_code >= 500:
                    resp.raise_for_status()
                return resp

            put_resp = _retry_call(_put_chunk, retries=4, delay=2.0, job_id=job_id)
            uploaded_bytes += len(chunk)
            pct_part = uploaded_bytes / max(1, file_size)
            overall = (part_idx + pct_part) / max(1, total_parts)
            job.update(
                pct=round(82 + overall * 17),
                stage=f"☁️ Đang lưu MP3{p_txt} lên Drive: {int(pct_part * 100)}%",
            )
            if put_resp.status_code in (200, 201):
                return put_resp.json()["id"]
            if put_resp.status_code != 308:
                put_resp.raise_for_status()

    raise RuntimeError(f"Upload {mp3_name} lên Google Drive không hoàn tất.")


def _worker(job_id: str, req: JobRequest):
    job = JOBS[job_id]
    ctrl = JOB_CONTROLS[job_id]
    token = req.access_token
    file_id = req.file_id.strip()
    bitrate = req.bitrate if req.bitrate in ("64k", "96k", "128k") else "64k"
    max_min = int(req.max_min) if req.max_min and int(req.max_min) > 0 else 0
    work_dir = f"/tmp/mm_{job_id}"
    acquired = False

    try:
        # Chờ lượt trong hàng đợi nhưng vẫn phản hồi nút Huỷ ngay lập tức
        while not JOB_SEMAPHORE.acquire(timeout=0.5):
            _check_cancel(job_id)
            job.update(pct=2, stage="⏳ Server đang xử lý video khác trong team, đang chờ lượt...")
        acquired = True
        _check_cancel(job_id)

        os.makedirs(work_dir, exist_ok=True)
        job.update(pct=3, stage="🔍 Đang kiểm tra file trên Google Drive...")

        meta_resp = _retry_call(lambda: requests.get(
            f"https://www.googleapis.com/drive/v3/files/{file_id}",
            headers=_headers(token),
            params={"fields": "id,name,mimeType,parents,size,videoMediaMetadata", "supportsAllDrives": "true"},
            timeout=30,
        ), job_id=job_id)
        if meta_resp.status_code == 401:
            raise RuntimeError("Phiên đăng nhập Google Drive đã hết hạn. Hãy F5 lại trang Web App.")
        if not meta_resp.ok:
            err_msg = ""
            try:
                err_msg = meta_resp.json().get("error", {}).get("message", "")
            except Exception:
                err_msg = meta_resp.text[:200]
            raise RuntimeError(f"Không đọc được file trên Drive (mã {meta_resp.status_code}): {err_msg or 'Kiểm tra quyền xem file.'}")

        meta = meta_resp.json()
        orig_name = meta["name"]
        mime_type = (meta.get("mimeType") or "").lower()
        total_bytes = int(meta.get("size") or 0)
        total_mb = round(total_bytes / (1024 * 1024), 1) if total_bytes else 0
        parents = meta.get("parents", [])

        # Smart Skip 1: File gốc vốn đã là MP3
        if orig_name.lower().endswith(".mp3") or mime_type == "audio/mpeg":
            if req.public_share:
                _share_public(token, file_id)
            part = {
                "file_id": file_id,
                "mp3_name": orig_name,
                "mp3_mb": total_mb,
                "dur_text": "—",
                "view_link": f"https://drive.google.com/file/d/{file_id}/view",
                "direct_link": f"https://drive.google.com/uc?export=download&id={file_id}",
            }
            job.update(
                pct=100,
                stage="⚡ File đã là MP3 sẵn — chuyển thẳng sang bước nạp!",
                done=True,
                result={
                    "orig_name": orig_name,
                    "dur_text": "—",
                    "mp4_mb": total_mb,
                    "total_mp3_mb": total_mb,
                    "parts": [part],
                },
            )
            return

        base_name = os.path.splitext(orig_name)[0]
        safe_base = re.sub(r'[\\/*?:"<>|]', "_", base_name)

        # Smart Skip 2 (không cần tải MP4): kiểm tra duration từ metadata Drive nếu có
        meta_dur_ms = (meta.get("videoMediaMetadata") or {}).get("durationMillis")
        est_dur = float(meta_dur_ms) / 1000.0 if meta_dur_ms else 0.0
        max_sec = max_min * 60 if max_min > 0 else 0

        if est_dur > 0:
            est_parts = math.ceil(est_dur / max_sec) if (max_sec > 0 and est_dur > max_sec) else 1
            expected_names = (
                [f"{base_name}.mp3"]
                if est_parts == 1
                else [f"{base_name}_Part{i + 1}of{est_parts}.mp3" for i in range(est_parts)]
            )
            found_parts = []
            for ename in expected_names:
                _check_cancel(job_id)
                ex = _find_existing_mp3(token, ename, parents)
                if not ex:
                    found_parts = []
                    break
                ex_id = ex["id"]
                ex_mb = round(int(ex.get("size") or 0) / (1024 * 1024), 1)
                if req.public_share:
                    _share_public(token, ex_id)
                found_parts.append({
                    "file_id": ex_id,
                    "mp3_name": ename,
                    "mp3_mb": ex_mb,
                    "dur_text": _fmt_dur(est_dur / est_parts),
                    "view_link": f"https://drive.google.com/file/d/{ex_id}/view",
                    "direct_link": f"https://drive.google.com/uc?export=download&id={ex_id}",
                })
            if found_parts:
                total_mp3_mb = round(sum(p["mp3_mb"] for p in found_parts), 1)
                job.update(
                    pct=100,
                    stage=f"⚡ Đã có sẵn {len(found_parts)} file MP3 trên Drive — bỏ qua convert!",
                    done=True,
                    result={
                        "orig_name": orig_name,
                        "dur_text": _fmt_dur(est_dur),
                        "mp4_mb": total_mb,
                        "total_mp3_mb": total_mp3_mb,
                        "parts": found_parts,
                    },
                )
                return

        tmp_mp4 = os.path.join(work_dir, "input.mp4")

        # 1. Tải MP4 (5% -> 40%)
        job.update(pct=6, stage="⬇️ Đang tải video MP4 từ Google Drive...")
        with _retry_call(lambda: requests.get(
            f"https://www.googleapis.com/drive/v3/files/{file_id}",
            headers=_headers(token),
            params={"alt": "media", "supportsAllDrives": "true"},
            stream=True,
            timeout=600,
        ), job_id=job_id) as dl:
            dl.raise_for_status()
            downloaded = 0
            with open(tmp_mp4, "wb") as f:
                for chunk in dl.iter_content(chunk_size=2 * 1024 * 1024):
                    _check_cancel(job_id)
                    if chunk:
                        f.write(chunk)
                        downloaded += len(chunk)
                        if total_bytes > 0:
                            ratio = min(1.0, downloaded / total_bytes)
                            dl_mb = round(downloaded / (1024 * 1024), 1)
                            job.update(
                                pct=round(5 + ratio * 35),
                                stage=f"⬇️ Đang tải video: {int(ratio * 100)}% ({dl_mb}/{total_mb} MB)",
                            )

        _check_cancel(job_id)
        mp4_mb = round(os.path.getsize(tmp_mp4) / (1024 * 1024), 1)
        duration = _get_duration(tmp_mp4) or est_dur

        # Tính số phần chia đều thông minh
        if max_sec > 0 and duration > max_sec:
            num_parts = math.ceil(duration / max_sec)
            chunk_sec = math.ceil(duration / num_parts)
        else:
            num_parts = 1
            chunk_sec = duration

        # 2. Tách & cắt từng phần bằng ffmpeg (40% -> 82%)
        part_files = []
        err_log_path = os.path.join(work_dir, "ffmpeg.err")

        for idx in range(num_parts):
            _check_cancel(job_id)
            start_sec = idx * chunk_sec
            is_last = (idx == num_parts - 1)
            part_dur = max(1.0, (duration - start_sec) if is_last else chunk_sec) if duration > 0 else 0.0

            if num_parts == 1:
                mp3_name = f"{base_name}.mp3"
                tmp_mp3 = os.path.join(work_dir, f"{safe_base}.mp3")
            else:
                mp3_name = f"{base_name}_Part{idx + 1}of{num_parts}.mp3"
                tmp_mp3 = os.path.join(work_dir, f"{safe_base}_part{idx + 1}.mp3")

            part_label = f" (Phần {idx + 1}/{num_parts})" if num_parts > 1 else ""
            job.update(
                pct=round(40 + (idx / num_parts) * 42),
                stage=f"⚙️ Đang tách audio sang MP3{part_label}...",
            )

            cmd = ["ffmpeg", "-y"]
            if num_parts > 1:
                cmd += ["-ss", str(start_sec)]
            cmd += ["-i", tmp_mp4]
            if num_parts > 1 and not is_last:
                cmd += ["-t", str(chunk_sec)]
            cmd += [
                "-vn", "-ac", "1", "-b:a", bitrate,
                "-progress", "pipe:1", "-nostats", "-loglevel", "error",
                tmp_mp3,
            ]

            with open(err_log_path, "w", encoding="utf-8") as err_f:
                proc = subprocess.Popen(
                    cmd, stdout=subprocess.PIPE, stderr=err_f, text=True, bufsize=1
                )
                ctrl["proc"] = proc
                for line in proc.stdout:
                    if ctrl["cancel"].is_set():
                        _kill_job_proc(job_id)
                        raise JobCancelled("Đã huỷ tiến trình theo yêu cầu.")
                    line = line.strip()
                    if line.startswith("out_time_us=") or line.startswith("out_time_ms="):
                        val = line.split("=", 1)[1]
                        if val.isdigit() and part_dur > 0:
                            ratio = min(1.0, (int(val) / 1_000_000.0) / part_dur)
                            overall = (idx + ratio) / num_parts
                            job.update(
                                pct=round(40 + overall * 42),
                                stage=f"⚙️ Đang tách MP3{part_label}: {int(ratio * 100)}%",
                            )
                proc.wait()
                ctrl["proc"] = None

            _check_cancel(job_id)
            if proc.returncode != 0:
                err_txt = ""
                if os.path.exists(err_log_path):
                    with open(err_log_path, "r", encoding="utf-8", errors="ignore") as f:
                        err_txt = f.read().strip()[-400:]
                raise RuntimeError(f"ffmpeg lỗi{part_label}: {err_txt or 'Không đọc được luồng âm thanh'}")

            actual_dur = _get_duration(tmp_mp3) or part_dur
            part_mb = round(os.path.getsize(tmp_mp3) / (1024 * 1024), 1)
            part_files.append({
                "path": tmp_mp3,
                "name": mp3_name,
                "mb": part_mb,
                "dur_text": _fmt_dur(actual_dur),
            })

        # Xoá ngay file MP4 để giải phóng ổ đĩa tạm trước khi upload
        if os.path.exists(tmp_mp4):
            os.remove(tmp_mp4)

        # 3. Upload từng phần MP3 lên Drive (82% -> 99%)
        results = []
        for i, pf in enumerate(part_files):
            _check_cancel(job_id)
            p_txt = f" (Phần {i + 1}/{len(part_files)})" if len(part_files) > 1 else ""
            job.update(
                pct=round(82 + (i / len(part_files)) * 17),
                stage=f"☁️ Đang lưu {pf['name']} ({pf['mb']} MB){p_txt} lên Drive...",
            )
            new_id = _resumable_upload(token, pf["path"], pf["name"], parents, job, i, len(part_files), job_id)
            if req.public_share:
                _share_public(token, new_id)

            results.append({
                "file_id": new_id,
                "mp3_name": pf["name"],
                "mp3_mb": pf["mb"],
                "dur_text": pf["dur_text"],
                "view_link": f"https://drive.google.com/file/d/{new_id}/view",
                "direct_link": f"https://drive.google.com/uc?export=download&id={new_id}",
            })

        total_mp3_mb = round(sum(r["mp3_mb"] for r in results), 1)
        job.update(
            pct=100,
            stage=f"✅ Hoàn tất tách {len(results)} file MP3!",
            done=True,
            result={
                "orig_name": orig_name,
                "dur_text": _fmt_dur(duration) if duration > 0 else "—",
                "mp4_mb": mp4_mb,
                "total_mp3_mb": total_mp3_mb,
                "parts": results,
            },
        )
    except JobCancelled as ce:
        job.update(done=True, cancelled=True, error=str(ce), stage="⏹️ Đã huỷ tiến trình.")
    except Exception as e:
        job.update(done=True, error=str(e))
    finally:
        _kill_job_proc(job_id)
        if acquired:
            JOB_SEMAPHORE.release()
        shutil.rmtree(work_dir, ignore_errors=True)


def _verify_api_key(x_api_key: Optional[str]):
    if API_SECRET and (x_api_key or "").strip() != API_SECRET:
        raise HTTPException(status_code=403, detail="Sai hoặc thiếu mã bảo mật API Key.")


@app.get("/")
@app.get("/health")
def health():
    active = sum(1 for j in JOBS.values() if not j.get("done"))
    return {
        "ok": True,
        "service": "meetflow-mp3-engine",
        "version": "2.2",
        "max_concurrent": MAX_CONCURRENT_JOBS,
        "active_jobs": active,
    }


@app.post("/jobs")
def start_job(req: JobRequest, x_api_key: Optional[str] = Header(default=None)):
    _verify_api_key(x_api_key)
    _cleanup_old_jobs()
    job_id = uuid.uuid4().hex[:12]
    JOBS[job_id] = {
        "pct": 1,
        "stage": "🚀 Đang khởi tạo...",
        "done": False,
        "cancelled": False,
        "error": None,
        "result": None,
        "created_at": time.time(),
    }
    JOB_CONTROLS[job_id] = {"cancel": threading.Event(), "proc": None}
    t = threading.Thread(target=_worker, args=(job_id, req), daemon=True)
    t.start()
    return {"ok": True, "job_id": job_id}


@app.get("/jobs/{job_id}")
def get_job(job_id: str, x_api_key: Optional[str] = Header(default=None)):
    _verify_api_key(x_api_key)
    job = JOBS.get(job_id)
    if not job:
        return {"done": True, "error": "Không tìm thấy tiến trình (có thể server vừa khởi động lại)."}
    return {k: v for k, v in job.items() if k != "created_at"}


@app.post("/jobs/{job_id}/cancel")
def cancel_job(job_id: str):
    ctrl = JOB_CONTROLS.get(job_id)
    job = JOBS.get(job_id)
    if ctrl:
        ctrl["cancel"].set()
        _kill_job_proc(job_id)
    if job and not job.get("done"):
        job.update(cancelled=True, stage="⏹️ Đang huỷ tiến trình...")
    return {"ok": True, "cancelled": True}


@app.post("/jobs/cancel-all")
def cancel_all_jobs(x_api_key: Optional[str] = Header(default=None)):
    _verify_api_key(x_api_key)
    count = 0
    for jid, ctrl in list(JOB_CONTROLS.items()):
        job = JOBS.get(jid)
        if job and not job.get("done"):
            ctrl["cancel"].set()
            _kill_job_proc(jid)
            job.update(cancelled=True, stage="⏹️ Đã dọn hàng đợi.")
            count += 1
    return {"ok": True, "cancelled_count": count}
