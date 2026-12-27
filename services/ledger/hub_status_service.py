"""
Hub unloading status per bilty + challan completion
=====================================================
After a truck is unloaded at the hub, staff mark every bilty of the challan:

  crossing_done          "Crossing done" - went to a delivery transport (transport_id required).
                         With post_to_ledger (default true) it is also posted into that transport's ledger
                         through the normal assign (transport_ledger_service.assign_bilties).
  in_godown              "Godown mein hai" - unloaded, still in our godown.
  not_received           "Nahi aaya" - did not come on the truck (left at the booking branch, e.g. Aligarh).
  short                  "Short" - came with fewer packages (received_packages < total).
  delivered_from_godown  "Godown se delivery" - delivered by us / party picked it up from our godown.

A bilty already posted in a transport ledger but never marked is shown as crossing_done (derived=true).
"Complete challan" is allowed once no bilty is pending. Godown / short / not-received bilties stay on the
Godown list until they are moved on, even after the challan is completed.

Tables: migration 033 (hub_bilty_status, hub_bilty_status_log, hub_challan_completion).
"""
from datetime import datetime, timezone, date, timedelta
from services.supabase_client import get_supabase

STATUSES = ("crossing_done", "in_godown", "not_received", "short", "delivered_from_godown")
OPEN_STATUSES = ("in_godown", "not_received", "short")            # still need action
LABELS = {"crossing_done": "Crossing done", "in_godown": "Godown mein hai", "not_received": "Nahi aaya",
          "short": "Short", "delivered_from_godown": "Godown se delivery", None: "Pending"}
MIGRATION_MSG = "Hub status tables are missing - run migrations/033_hub_bilty_status.sql in Supabase"


def _now():
    return datetime.now(timezone.utc).isoformat()


def _err(msg, code=400, **extra):
    return {"status": "error", "message": msg, "status_code": code, **extra}


def _chunks(xs, n=150):
    for i in range(0, len(xs), n):
        yield xs[i:i + n]


def tables_ready(sb=None) -> bool:
    try:
        (sb or get_supabase()).table("hub_bilty_status").select("id").limit(1).execute()
        return True
    except Exception:
        return False


def _norm_ch(no):
    no = (no or "").strip()
    return no.zfill(4) if no.isdigit() else no


# ── read helpers (used by transport_ledger_service too) ──────────────────────
def statuses_for(sb, challan_nos: list[str]) -> dict[tuple[str, str], dict]:
    """(challan_no, gr_no) -> status row. {} when the tables don't exist yet."""
    out = {}
    if not challan_nos or not tables_ready(sb):
        return out
    for part in _chunks(list(set(challan_nos))):
        for r in sb.table("hub_bilty_status").select("*").in_("challan_no", part).execute().data or []:
            out[(r["challan_no"], r["gr_no"])] = r
    return out


def completions_for(sb, challan_nos: list[str]) -> dict[str, dict]:
    out = {}
    if not challan_nos or not tables_ready(sb):
        return out
    for part in _chunks(list(set(challan_nos))):
        for r in sb.table("hub_challan_completion").select("*").in_("challan_no", part).execute().data or []:
            out[r["challan_no"]] = r
    return out


def hub_view(st: dict | None, assigned: dict | None, packages=None) -> dict:
    """What the UI shows for one bilty."""
    if st:
        return {"status": st["status"], "label": LABELS[st["status"]], "derived": False,
                "transport_id": st.get("transport_id"), "transport_name": st.get("transport_name"),
                "total_packages": st.get("total_packages") if st.get("total_packages") is not None else packages,
                "received_packages": st.get("received_packages"),
                "short_packages": (max(0, int(st["total_packages"]) - int(st["received_packages"]))
                                   if st.get("total_packages") is not None and st.get("received_packages") is not None else None),
                "remark": st.get("remark"), "status_date": st.get("status_date"), "updated_by": st.get("updated_by")}
    if assigned:
        return {"status": "crossing_done", "label": LABELS["crossing_done"], "derived": True,
                "transport_id": None, "transport_name": assigned.get("ledger_name"), "total_packages": packages,
                "received_packages": None, "short_packages": None, "remark": None, "status_date": None, "updated_by": None}
    return {"status": None, "label": LABELS[None], "derived": False, "transport_id": None, "transport_name": None,
            "total_packages": packages, "received_packages": None, "short_packages": None, "remark": None,
            "status_date": None, "updated_by": None}


def count_views(views: list[dict]) -> dict:
    c = {s: 0 for s in STATUSES}
    c["pending"] = 0
    for v in views:
        c[v["status"] or "pending"] += 1
    c["total"] = len(views)
    c["open_items"] = sum(c[s] for s in OPEN_STATUSES)
    c["done"] = c["total"] - c["pending"]
    c["can_complete"] = c["total"] > 0 and c["pending"] == 0
    return c


def completion_view(comp: dict | None, counts: dict) -> dict:
    done = bool(comp) and comp.get("status") == "completed"
    return {"is_completed": done, "completed_at": comp.get("completed_at") if comp else None,
            "completed_by": comp.get("completed_by") if comp else None, "remark": comp.get("remark") if comp else None,
            "summary_at_completion": comp.get("summary") if comp else None,
            "reopened_at": comp.get("reopened_at") if comp else None,
            "can_complete": counts["can_complete"] and not done,
            "state": "completed" if done else ("ready" if counts["can_complete"] else "in_progress")}


# ── challan view ─────────────────────────────────────────────────────────────
def _challan_bilties(sb, challan_no):
    from services.ledger.transport_ledger_service import _load_bilties, _active_links
    transit = sb.table("transit_details").select("gr_no, bilty_id, challan_no").eq("challan_no", challan_no).execute().data or []
    bilties = _load_bilties(sb, transit)
    links = _active_links(sb, list(bilties))
    return transit, bilties, links


def get_challan_hub(challan_no: str) -> dict:
    """Light view: every bilty's hub status + counts + completion (no kaat maths)."""
    sb = get_supabase()
    if not tables_ready(sb):
        return _err(MIGRATION_MSG, 503)
    no = _norm_ch(challan_no)
    ch = sb.table("challan_details").select("challan_no, date, is_received_at_hub, received_at_hub_timing") \
           .eq("challan_no", no).eq("is_active", True).order("date", desc=True).limit(1).execute().data
    if not ch:
        return _err(f"Challan {no} not found", 404)
    transit, bilties, links = _challan_bilties(sb, no)
    st = statuses_for(sb, [no])
    rows = []
    for gr, b in bilties.items():
        lk = links.get(gr)
        rows.append({"gr_no": gr, "consignee": b.get("consignee"), "packages": b.get("packages"),
                     "payment_mode": b.get("payment_mode"),
                     "assigned": {"ledger_id": lk["ledger_id"]} if lk else None,
                     "hub": hub_view(st.get((no, gr)), {"ledger_name": None} if lk else None, b.get("packages"))})
    rows.sort(key=lambda r: r["gr_no"])
    counts = count_views([r["hub"] for r in rows])
    comp = completions_for(sb, [no]).get(no)
    return {"status": "success", "data": {"challan": ch[0], "bilties": rows, "hub_counts": counts,
                                          "completion": completion_view(comp, counts)}}


# ── write ────────────────────────────────────────────────────────────────────
def set_hub_status(data: dict) -> dict:
    """
    data = { challan_no?, items: [{ gr_no, status, transport_id?, received_packages?, remark?, challan_no? }],
             post_to_ledger? (default true), allow_zero_kaat?, status_date?, updated_by }
    - crossing_done needs transport_id; with post_to_ledger it is also assigned to that transport's ledger.
    - short needs received_packages (less than the bilty's packages).
    - status: null (or "pending") clears the status.
    """
    sb = get_supabase()
    if not tables_ready(sb):
        return _err(MIGRATION_MSG, 503)
    user = data.get("updated_by")
    items = [i for i in (data.get("items") or []) if i.get("gr_no")]
    if not items or not user:
        return _err("items: [{gr_no, status, ...}] and updated_by are required")
    if len(items) > 300:
        return _err("At most 300 bilties per call")
    default_ch = _norm_ch(data.get("challan_no"))

    grs = [i["gr_no"] for i in items]
    transit = []
    for part in _chunks(grs):
        transit += sb.table("transit_details").select("gr_no, bilty_id, challan_no").in_("gr_no", part).execute().data or []
    t_by = {}
    for t in transit:
        t_by.setdefault(t["gr_no"], []).append(t)
    from services.ledger.transport_ledger_service import _load_bilties, _active_links, assign_bilties
    bilties = _load_bilties(sb, transit)
    links = _active_links(sb, grs)
    tids = list({i["transport_id"] for i in items if i.get("transport_id")})
    tnames = {t["id"]: t["transport_name"] for t in
              (sb.table("transports").select("id, transport_name").in_("id", tids).execute().data if tids else [])}

    results, to_assign, writes = [], [], []
    for it in items:
        gr = it["gr_no"]
        status = it.get("status")
        status = None if status in (None, "", "pending") else status
        rows = t_by.get(gr) or []
        ch = _norm_ch(it.get("challan_no")) or default_ch or (rows[0]["challan_no"] if len(rows) == 1 else None)
        if not rows or (ch and ch not in {r["challan_no"] for r in rows}):
            results.append({"gr_no": gr, "status": "error", "message": f"GR {gr} is not on challan {ch or '?'}"}); continue
        if not ch:
            results.append({"gr_no": gr, "status": "error", "message": "GR is on several challans - send challan_no"}); continue
        if status is not None and status not in STATUSES:
            results.append({"gr_no": gr, "status": "error", "message": f"status must be one of {', '.join(STATUSES)}"}); continue
        pk = (bilties.get(gr) or {}).get("packages")
        row = {"challan_no": ch, "gr_no": gr, "status": status, "transport_id": None, "transport_name": None,
               "total_packages": int(pk) if pk is not None else None, "received_packages": None,
               "remark": (it.get("remark") or "").strip() or None,
               "status_date": it.get("status_date") or data.get("status_date") or _now(),
               "updated_by": user, "updated_at": _now()}
        if status == "crossing_done":
            tid = it.get("transport_id")
            if not tid and gr in links:
                tid = None          # already in a ledger: keep, name filled below
            elif not tid:
                results.append({"gr_no": gr, "status": "error", "message": "Pick the transport for Crossing done"}); continue
            row["transport_id"] = tid
            row["transport_name"] = tnames.get(tid) if tid else None
        if status == "short":
            rp = it.get("received_packages")
            try:
                rp = int(rp)
            except (TypeError, ValueError):
                results.append({"gr_no": gr, "status": "error", "message": "Enter how many packages came (received_packages)"}); continue
            if pk is not None and not (0 <= rp < int(pk)):
                results.append({"gr_no": gr, "status": "error",
                                "message": f"received_packages must be 0 to {int(pk) - 1} (bilty has {int(pk)})"}); continue
            row["received_packages"] = rp
        writes.append((row, it))

    # existing rows -> log old status
    old = statuses_for(sb, list({w[0]["challan_no"] for w in writes}))
    for row, it in writes:
        key = (row["challan_no"], row["gr_no"])
        prev = old.get(key)
        prev_status = prev["status"] if prev else None
        warn = None
        if row["status"] is None:
            if prev:
                sb.table("hub_bilty_status").delete().eq("id", prev["id"]).execute()
        else:
            if prev:
                sb.table("hub_bilty_status").update(row).eq("id", prev["id"]).execute()
            else:
                sb.table("hub_bilty_status").insert(row).execute()
        sb.table("hub_bilty_status_log").insert({
            "challan_no": row["challan_no"], "gr_no": row["gr_no"], "old_status": prev_status,
            "new_status": row["status"] or "pending", "transport_id": row["transport_id"], "transport_name": row["transport_name"],
            "received_packages": row["received_packages"], "remark": row["remark"], "changed_by": data.get("updated_by"),
        }).execute()
        if row["gr_no"] in links and row["status"] not in ("crossing_done", None):
            warn = "This bilty is still posted in a transport ledger - unassign it there if it did not go"
        if row["status"] == "crossing_done" and row["transport_id"] and row["gr_no"] not in links \
                and data.get("post_to_ledger", True):
            to_assign.append({"gr_no": row["gr_no"], "transport_id": row["transport_id"]})
        results.append({"gr_no": row["gr_no"], "challan_no": row["challan_no"], "status": "success",
                        "hub_status": row["status"], "label": LABELS[row["status"]], **({"warning": warn} if warn else {})})

    ledger = None
    if to_assign:
        ledger = assign_bilties({"items": to_assign, "updated_by": user, "allow_zero_kaat": bool(data.get("allow_zero_kaat"))})
        skipped = {s.get("gr_no"): s.get("reason") for s in (ledger.get("data") or ledger).get("skipped", []) or []} \
            if isinstance(ledger, dict) else {}
        assigned_grs = {x.get("gr_no") for x in (ledger.get("assigned") or [])} if isinstance(ledger, dict) else set()
        for r in results:
            if r["gr_no"] in skipped:
                r["ledger_pending"] = skipped[r["gr_no"]]
            elif ledger.get("status") != "success" and any(x["gr_no"] == r["gr_no"] for x in to_assign) \
                    and r["gr_no"] not in assigned_grs:
                r["ledger_pending"] = ledger.get("message") or "not posted to the ledger"
    ok = sum(1 for r in results if r["status"] == "success")
    bad = len(results) - ok
    return {"status": "success" if ok else "error",
            "message": f"{ok} bilties updated" + (f", {bad} failed" if bad else ""),
            "updated": ok, "failed": bad, "results": results, "ledger_result": ledger,
            **({} if ok else {"status_code": 400})}


def complete_challan(challan_no: str, data: dict) -> dict:
    """data = { updated_by, remark?, confirm_open_items? }  - every bilty must have a status (no pending).
    If some are in godown / short / not received, confirm_open_items: true is needed (they stay on the Godown list)."""
    sb = get_supabase()
    if not tables_ready(sb):
        return _err(MIGRATION_MSG, 503)
    user = data.get("updated_by")
    if not user:
        return _err("updated_by is required")
    view = get_challan_hub(challan_no)
    if view["status"] != "success":
        return view
    d = view["data"]
    no = d["challan"]["challan_no"]
    c = d["hub_counts"]
    if d["completion"]["is_completed"]:
        return _err(f"Challan {no} is already completed", 409)
    if c["pending"]:
        pend = [r["gr_no"] for r in d["bilties"] if not r["hub"]["status"]]
        return _err(f"{c['pending']} bilties have no status yet", 400, pending_gr_nos=pend)
    if c["open_items"] and not data.get("confirm_open_items"):
        open_ = [{"gr_no": r["gr_no"], "status": r["hub"]["status"]} for r in d["bilties"] if r["hub"]["status"] in OPEN_STATUSES]
        return _err(f"{c['open_items']} bilties are in godown / short / not received - send confirm_open_items: true "
                    "to complete anyway (they stay on the Godown list)", 409, open_items=open_)
    row = {"challan_no": no, "status": "completed", "completed_at": _now(), "completed_by": user,
           "summary": c, "remark": (data.get("remark") or "").strip() or None, "updated_at": _now()}
    if completions_for(sb, [no]).get(no):
        sb.table("hub_challan_completion").update(row).eq("challan_no", no).execute()
    else:
        sb.table("hub_challan_completion").insert(row).execute()
    return {"status": "success", "message": f"Challan {no} completed", "data": {"challan_no": no, "summary": c}}


def reopen_challan(challan_no: str, data: dict) -> dict:
    sb = get_supabase()
    if not tables_ready(sb):
        return _err(MIGRATION_MSG, 503)
    no = _norm_ch(challan_no)
    comp = completions_for(sb, [no]).get(no)
    if not comp or comp.get("status") != "completed":
        return _err(f"Challan {no} is not completed")
    sb.table("hub_challan_completion").update({
        "status": "open", "reopened_at": _now(), "reopened_by": data.get("updated_by"),
        "reopen_reason": (data.get("reason") or "").strip() or None, "updated_at": _now()}).eq("challan_no", no).execute()
    return {"status": "success", "message": f"Challan {no} reopened"}


def list_godown(status: str | None = None, from_date: str | None = None, to_date: str | None = None,
                q: str | None = None) -> dict:
    """Bilties still needing action across all challans: in godown / short / not received (or one status)."""
    sb = get_supabase()
    if not tables_ready(sb):
        return _err(MIGRATION_MSG, 503)
    wanted = [status] if status in STATUSES else list(OPEN_STATUSES)
    qy = sb.table("hub_bilty_status").select("*").in_("status", wanted)
    if from_date:
        qy = qy.gte("status_date", from_date)
    if to_date:
        qy = qy.lte("status_date", to_date + "T23:59:59")
    rows = qy.order("status_date").limit(2000).execute().data or []
    from services.ledger.transport_ledger_service import _load_bilties
    transit = [{"gr_no": r["gr_no"], "bilty_id": None, "challan_no": r["challan_no"]} for r in rows]
    tr = []
    for part in _chunks([r["gr_no"] for r in rows]):
        tr += sb.table("transit_details").select("gr_no, bilty_id, challan_no").in_("gr_no", part).execute().data or []
    bilties = _load_bilties(sb, tr or transit)
    today = date.today()
    out = []
    for r in rows:
        b = bilties.get(r["gr_no"]) or {}
        sd = (r.get("status_date") or r["created_at"])[:10]
        item = {"gr_no": r["gr_no"], "challan_no": r["challan_no"], "status": r["status"], "label": LABELS[r["status"]],
                "since": sd, "days": (today - date.fromisoformat(sd)).days,
                "consignor": b.get("consignor"), "consignee": b.get("consignee"), "station_city_id": b.get("to_city_id"),
                "payment_mode": b.get("payment_mode"), "total": b.get("total"), "weight": b.get("weight"),
                "packages": r.get("total_packages") if r.get("total_packages") is not None else b.get("packages"),
                "received_packages": r.get("received_packages"), "remark": r.get("remark")}
        if q and q.strip().lower() not in " ".join(str(item.get(k) or "") for k in ("gr_no", "challan_no", "consignor", "consignee")).lower():
            continue
        out.append(item)
    if out:
        cids = list({i["station_city_id"] for i in out if i["station_city_id"]})
        cities = {c["id"]: c["city_name"] for c in (sb.table("cities").select("id, city_name").in_("id", cids).execute().data if cids else [])}
        for i in out:
            i["station"] = cities.get(i["station_city_id"])
    counts = {s: sum(1 for i in out if i["status"] == s) for s in OPEN_STATUSES}
    return {"status": "success", "data": {"rows": out, "count": len(out), "counts": counts}}


def bilty_hub_history(gr_no: str) -> dict:
    sb = get_supabase()
    if not tables_ready(sb):
        return _err(MIGRATION_MSG, 503)
    rows = sb.table("hub_bilty_status_log").select("*").eq("gr_no", gr_no).order("changed_at", desc=True).execute().data or []
    for r in rows:
        r["old_label"] = LABELS.get(r["old_status"]); r["new_label"] = LABELS.get(None if r["new_status"] == "pending" else r["new_status"])
    return {"status": "success", "data": rows}
