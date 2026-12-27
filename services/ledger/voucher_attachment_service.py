"""
Voucher (transaction) attachments
=================================
Optional images / PDFs linked to any ledger transaction (voucher).
A voucher appears in every ledger it touches, so one upload shows up on
that entry in all of those ledgers.

Storage: public bucket `bill`, path  ledger-vouchers/{voucher_id}/{ts}_{n}.{ext}
DB:      voucher_attachments (migrations/034_voucher_attachments.sql)

Before migration 034 is run, uploads still work: files go to storage and
are listed from the storage folder (no caption / uploader / delete log).
"""
import re
import time
import uuid as _uuid
from datetime import datetime, timezone

from services.supabase_client import get_supabase

BUCKET = "bill"
PREFIX = "ledger-vouchers"
MAX_FILE_BYTES = 10 * 1024 * 1024   # 10 MB a file
MAX_FILES_PER_CALL = 10
MAX_PER_VOUCHER = 25
COLS = ("id, voucher_id, bucket, path, url, file_name, content_type, size_bytes, "
        "caption, uploaded_by, created_at")

_TYPES = {
    "image/jpeg": "jpg", "image/jpg": "jpg", "image/png": "png",
    "image/webp": "webp", "image/heic": "heic", "image/heif": "heif",
    "application/pdf": "pdf",
}
_EXTS = {"jpg", "jpeg", "png", "webp", "heic", "heif", "pdf"}
_CT_FOR_EXT = {"jpg": "image/jpeg", "jpeg": "image/jpeg", "png": "image/png", "webp": "image/webp",
               "heic": "image/heic", "heif": "image/heif", "pdf": "application/pdf"}

_TABLE_OK: bool | None = None


def _err(msg: str, code: int = 400) -> dict:
    return {"status": "error", "message": msg, "status_code": code}


def _is_uuid(v) -> bool:
    try:
        _uuid.UUID(str(v))
        return True
    except (ValueError, TypeError):
        return False


def table_ready(sb) -> bool:
    global _TABLE_OK
    if _TABLE_OK:
        return True
    try:
        sb.table("voucher_attachments").select("id").limit(1).execute()
        _TABLE_OK = True
    except Exception:
        _TABLE_OK = False
    return _TABLE_OK


def _ext(content_type: str | None, filename: str | None) -> str | None:
    ct = (content_type or "").lower()
    if ct in _TYPES:
        return _TYPES[ct]
    if filename and "." in filename:
        e = filename.rsplit(".", 1)[-1].lower()
        if e in _EXTS:
            return "jpg" if e == "jpeg" else e
    return None


def _public_url(sb, path: str) -> str:
    return sb.storage.from_(BUCKET).get_public_url(path).rstrip("?")


def _voucher(sb, voucher_id: str):
    r = sb.table("vouchers").select("id, voucher_no, is_active").eq("id", voucher_id).execute().data
    return r[0] if r else None


def _storage_list(sb, voucher_id: str) -> list[dict]:
    """Fallback listing straight from the bucket folder (pre-migration)."""
    folder = f"{PREFIX}/{voucher_id}"
    try:
        files = sb.storage.from_(BUCKET).list(folder, {"limit": 100}) or []
    except Exception:
        return []
    out = []
    for f in files:
        if not f.get("id"):          # sub-folder placeholder
            continue
        path = f"{folder}/{f['name']}"
        meta = f.get("metadata") or {}
        out.append({
            "id": None, "voucher_id": voucher_id, "bucket": BUCKET, "path": path,
            "url": _public_url(sb, path), "file_name": f["name"],
            "content_type": meta.get("mimetype"), "size_bytes": meta.get("size"),
            "caption": None, "uploaded_by": None, "created_at": f.get("created_at"),
        })
    out.sort(key=lambda a: a.get("created_at") or "")
    return out


def _active_rows(sb, voucher_id: str) -> list[dict]:
    return (sb.table("voucher_attachments").select(COLS).eq("voucher_id", voucher_id)
            .eq("is_active", True).order("created_at").execute().data or [])


def _decorate(a: dict) -> dict:
    ct = (a.get("content_type") or "").lower()
    a["is_image"] = ct.startswith("image/") or (a.get("path") or "").lower().endswith(
        (".jpg", ".jpeg", ".png", ".webp", ".heic", ".heif"))
    a["is_pdf"] = ct == "application/pdf" or (a.get("path") or "").lower().endswith(".pdf")
    return a


# ── public API ──────────────────────────────────────────────────────────

def list_attachments(voucher_id: str) -> dict:
    if not _is_uuid(voucher_id):
        return _err("voucher_id must be a UUID")
    sb = get_supabase()
    v = _voucher(sb, voucher_id)
    if not v:
        return _err("Voucher not found", 404)
    ready = table_ready(sb)
    rows = _active_rows(sb, voucher_id) if ready else _storage_list(sb, voucher_id)
    rows = [_decorate(r) for r in rows]
    return {"status": "success", "data": {
        "voucher_id": voucher_id, "voucher_no": v["voucher_no"],
        "attachments": rows, "count": len(rows), "db_ready": ready,
    }}


def upload_attachments(voucher_id: str, files: list[tuple[bytes, str | None, str | None]],
                       caption: str | None = None, user_id: str | None = None) -> dict:
    """files = [(bytes, content_type, filename), ...]. All are checked before any upload."""
    if not _is_uuid(voucher_id):
        return _err("voucher_id must be a UUID")
    if not files:
        return _err("At least one file is required (form field `files`)")
    if len(files) > MAX_FILES_PER_CALL:
        return _err(f"At most {MAX_FILES_PER_CALL} files per upload")
    if user_id and not _is_uuid(user_id):
        user_id = None

    prepared = []
    for i, (data, ct, name) in enumerate(files, 1):
        label = name or f"file {i}"
        if not data:
            return _err(f"{label}: file is empty")
        if len(data) > MAX_FILE_BYTES:
            return _err(f"{label}: larger than 10 MB")
        ext = _ext(ct, name)
        if not ext:
            return _err(f"{label}: unsupported type '{ct}'. Allowed: jpg, png, webp, heic, pdf")
        prepared.append((data, ct if (ct or "").lower() in _TYPES else _CT_FOR_EXT[ext], name, ext))

    sb = get_supabase()
    v = _voucher(sb, voucher_id)
    if not v:
        return _err("Voucher not found", 404)
    if not v.get("is_active"):
        return _err("Voucher is cancelled — attachments cannot be added", 409)

    ready = table_ready(sb)
    existing = len(_active_rows(sb, voucher_id)) if ready else len(_storage_list(sb, voucher_id))
    if existing + len(prepared) > MAX_PER_VOUCHER:
        return _err(f"A transaction can have at most {MAX_PER_VOUCHER} attachments "
                    f"(already {existing})")

    cap = (caption or "").strip()[:300] or None
    ts = int(time.time() * 1000)
    uploaded, rows = [], []
    try:
        for n, (data, ct, name, ext) in enumerate(prepared, 1):
            path = f"{PREFIX}/{voucher_id}/{ts}_{n}.{ext}"
            sb.storage.from_(BUCKET).upload(path, data, {"content-type": ct, "upsert": "false"})
            uploaded.append(path)
            clean_name = re.sub(r"[\r\n\t]", " ", name or "")[:200] or f"{ts}_{n}.{ext}"
            rows.append({
                "voucher_id": voucher_id, "bucket": BUCKET, "path": path,
                "url": _public_url(sb, path), "file_name": clean_name,
                "content_type": ct, "size_bytes": len(data), "caption": cap,
                "uploaded_by": user_id,
            })
        if ready:
            saved = sb.table("voucher_attachments").insert(rows).execute().data or []
            rows = [{k: r.get(k) for k in COLS.split(", ")} for r in saved]
    except Exception as exc:
        if uploaded:     # don't leave orphans in the bucket
            try:
                sb.storage.from_(BUCKET).remove(uploaded)
            except Exception:
                pass
        return _err(f"Upload failed: {exc}", 500)

    rows = [_decorate(r) for r in rows]
    return {"status": "success", "message": f"{len(rows)} attachment(s) added to {v['voucher_no']}",
            "data": {"voucher_id": voucher_id, "voucher_no": v["voucher_no"],
                     "attachments": rows, "count": existing + len(rows), "db_ready": ready}}


def update_attachment(voucher_id: str, attachment_id: str, data: dict) -> dict:
    """Only the caption can be changed."""
    if not (_is_uuid(voucher_id) and _is_uuid(attachment_id)):
        return _err("voucher_id and attachment_id must be UUIDs")
    sb = get_supabase()
    if not table_ready(sb):
        return _err("Captions need migrations/034_voucher_attachments.sql — run it first", 503)
    cap = (data.get("caption") or "").strip()[:300] or None
    res = (sb.table("voucher_attachments").update({"caption": cap})
           .eq("id", attachment_id).eq("voucher_id", voucher_id).eq("is_active", True).execute().data)
    if not res:
        return _err("Attachment not found", 404)
    return {"status": "success", "data": _decorate({k: res[0].get(k) for k in COLS.split(", ")})}


def delete_attachment(voucher_id: str, attachment_id: str | None = None, path: str | None = None,
                      user_id: str | None = None) -> dict:
    """Soft-delete in the DB (the file stays in storage for audit).
    Pre-migration: pass `path` and the storage file is removed."""
    if not _is_uuid(voucher_id):
        return _err("voucher_id must be a UUID")
    sb = get_supabase()
    if table_ready(sb):
        if not _is_uuid(attachment_id):
            return _err("attachment_id must be a UUID")
        res = (sb.table("voucher_attachments").update({
                "is_active": False,
                "deleted_by": user_id if _is_uuid(user_id) else None,
                "deleted_at": datetime.now(timezone.utc).isoformat(),
            }).eq("id", attachment_id).eq("voucher_id", voucher_id).eq("is_active", True).execute().data)
        if not res:
            return _err("Attachment not found", 404)
        return {"status": "success", "message": "Attachment removed", "data": {"id": attachment_id}}

    folder = f"{PREFIX}/{voucher_id}/"
    if not path or not path.startswith(folder) or ".." in path:
        return _err("path of the file is required (before migration 034)")
    sb.storage.from_(BUCKET).remove([path])
    return {"status": "success", "message": "Attachment removed", "data": {"path": path}}


def counts_for(sb, voucher_ids) -> dict:
    """{voucher_id: n} for active attachments — {} before migration 034."""
    ids = [v for v in {*voucher_ids} if v]
    if not ids or not table_ready(sb):
        return {}
    out: dict = {}
    for i in range(0, len(ids), 200):
        for r in (sb.table("voucher_attachments").select("voucher_id").in_("voucher_id", ids[i:i + 200])
                  .eq("is_active", True).execute().data or []):
            out[r["voucher_id"]] = out.get(r["voucher_id"], 0) + 1
    return out


def attachments_for_voucher(sb, voucher_id: str) -> list[dict]:
    rows = _active_rows(sb, voucher_id) if table_ready(sb) else _storage_list(sb, voucher_id)
    return [_decorate(r) for r in rows]
