"""
Challan lookup for the Truck Bhada ("Bhada jodo") and Labour ("Kaam jodo") forms
================================================================================
GET /api/ledger/challans                -> dropdown list (recent first, or search by challan no / truck no)
GET /api/ledger/challans/{challan_no}   -> one challan with truck, driver, bilty count, packages and weight

Each row also says whether Truck Bhada / Labour Kharcha was already added for that challan
(an active voucher with reference_no = challan_no), so the form can warn before a double entry.
"""
from datetime import date, timedelta
from services.supabase_client import get_supabase

CH_COLS = ("id, challan_no, branch_id, truck_id, driver_id, owner_id, date, dispatch_date, is_dispatched, "
           "is_received_at_hub, received_at_hub_timing, total_bilty_count, remarks, is_active")


def _err(msg, code=400):
    return {"status": "error", "message": msg, "status_code": code}


def _maps(sb, rows):
    tids = list({r["truck_id"] for r in rows if r.get("truck_id")})
    sids = list({x for r in rows for x in (r.get("driver_id"), r.get("owner_id")) if x})
    trucks = {t["id"]: t for t in (sb.table("trucks").select("id, truck_number").in_("id", tids).execute().data if tids else [])}
    staff = {s["id"]: s for s in (sb.table("staff").select("id, name, mobile_number").in_("id", sids).execute().data if sids else [])}
    return trucks, staff


def _used(sb, nos):
    """challan_no -> {'bhada': [voucher_no..], 'labour': [voucher_no..]} from active vouchers.
    Matched by reference_no (with or without leading zeros) and told apart by the expense ledger
    the voucher debits (Truck Bhada Expense / Labour ... Expense), so a custom note does not hide it."""
    out = {n: {"bhada": [], "labour": []} for n in nos}
    if not nos:
        return out
    key = {}
    for n in nos:
        for v in {n, n.lstrip("0") or n}:
            key[v] = n
    rows = sb.table("vouchers").select("id, voucher_no, reference_no").in_("reference_no", list(key)) \
             .eq("is_active", True).execute().data or []
    if not rows:
        return out
    ents = sb.table("voucher_entries").select("voucher_id, ledger_id").in_("voucher_id", [r["id"] for r in rows]) \
             .eq("entry_type", "dr").execute().data or []
    lids = list({e["ledger_id"] for e in ents})
    names = {l["id"]: (l["name"] or "").lower() for l in
             (sb.table("ledgers").select("id, name").in_("id", lids).execute().data if lids else [])}
    kind_of = {}
    for e in ents:
        nm = names.get(e["ledger_id"], "")
        if "bhada" in nm:
            kind_of[e["voucher_id"]] = "bhada"
        elif "labour" in nm:
            kind_of[e["voucher_id"]] = "labour"
    for v in rows:
        k = kind_of.get(v["id"])
        n = key.get(v["reference_no"])
        if k and n in out:
            out[n][k].append(v["voucher_no"])
    return out


def _shape(r, trucks, staff, used):
    t = trucks.get(r.get("truck_id")) or {}
    d = staff.get(r.get("driver_id")) or {}
    o = staff.get(r.get("owner_id")) or {}
    u = used.get(r["challan_no"], {"bhada": [], "labour": []})
    return {
        "id": r["id"], "challan_no": r["challan_no"], "branch_id": r.get("branch_id"),
        "date": r.get("date"), "dispatch_date": r.get("dispatch_date"),
        "is_dispatched": bool(r.get("is_dispatched")), "is_received_at_hub": bool(r.get("is_received_at_hub")),
        "truck_number": t.get("truck_number"),
        "driver_name": d.get("name"), "driver_mobile": d.get("mobile_number"),
        "owner_name": o.get("name"),
        "total_bilty_count": r.get("total_bilty_count") or 0, "remarks": r.get("remarks") or "",
        "bhada_added": bool(u["bhada"]), "bhada_vouchers": u["bhada"],
        "labour_added": bool(u["labour"]), "labour_vouchers": u["labour"],
        "label": " · ".join(x for x in [f"Challan {r['challan_no']}", t.get("truck_number"), d.get("name"),
                                        (r.get("dispatch_date") or r.get("date") or "")[:10]] if x),
    }


def search_challans(q: str | None = None, branch_id: str | None = None, days: int = 60, limit: int = 30,
                    only_dispatched: bool = False) -> dict:
    """q empty -> latest challans of the last `days` days. q = challan no (or part of it) or truck number."""
    sb = get_supabase()
    limit = max(1, min(int(limit or 30), 100))
    q = (q or "").strip()
    base = lambda: sb.table("challan_details").select(CH_COLS).eq("is_active", True)
    rows = []
    if q:
        digits = q.lstrip("0")
        qs = base().ilike("challan_no", f"%{digits or q}%")
        if branch_id:
            qs = qs.eq("branch_id", branch_id)
        rows = qs.order("date", desc=True).limit(limit).execute().data or []
        if len(rows) < limit:   # truck number search
            tids = [t["id"] for t in sb.table("trucks").select("id").ilike("truck_number", f"%{q.replace(' ', '')}%")
                    .limit(20).execute().data or []]
            if tids:
                qt = base().in_("truck_id", tids)
                if branch_id:
                    qt = qt.eq("branch_id", branch_id)
                have = {r["id"] for r in rows}
                rows += [r for r in qt.order("date", desc=True).limit(limit).execute().data or [] if r["id"] not in have]
    else:
        qs = base().gte("date", (date.today() - timedelta(days=int(days or 60))).isoformat())
        if branch_id:
            qs = qs.eq("branch_id", branch_id)
        rows = qs.order("date", desc=True).order("challan_no", desc=True).limit(limit).execute().data or []
    if only_dispatched:
        rows = [r for r in rows if r.get("is_dispatched")]
    rows = rows[:limit]
    trucks, staff = _maps(sb, rows)
    used = _used(sb, list({r["challan_no"] for r in rows}))
    return {"status": "success", "data": [_shape(r, trucks, staff, used) for r in rows], "count": len(rows)}


def get_challan(challan_no: str, branch_id: str | None = None) -> dict:
    """One challan (latest active one with this number) + packages and weight of its bilties."""
    sb = get_supabase()
    no = (challan_no or "").strip()
    if not no:
        return _err("challan_no is required")
    if no.isdigit():
        no = no.zfill(4)
    q = sb.table("challan_details").select(CH_COLS).eq("challan_no", no).eq("is_active", True)
    if branch_id:
        q = q.eq("branch_id", branch_id)
    rows = q.order("date", desc=True).limit(1).execute().data or []
    if not rows:
        return _err(f"Challan {no} not found", 404)
    trucks, staff = _maps(sb, rows)
    out = _shape(rows[0], trucks, staff, _used(sb, [no]))
    grs = [t["gr_no"] for t in sb.table("transit_details").select("gr_no").eq("challan_no", no).execute().data or []]
    pkg = wt = 0.0
    found = set()
    for k in range(0, len(grs), 150):
        part = grs[k:k + 150]
        for b in sb.table("bilty").select("gr_no, no_of_pkg, wt").in_("gr_no", part).eq("is_active", True).execute().data or []:
            if b["gr_no"] in found:
                continue
            found.add(b["gr_no"]); pkg += float(b.get("no_of_pkg") or 0); wt += float(b.get("wt") or 0)
        rest = [g for g in part if g not in found]
        if rest:
            for m in sb.table("station_bilty_summary").select("gr_no, no_of_packets, weight").in_("gr_no", rest).execute().data or []:
                if m["gr_no"] in found:
                    continue
                found.add(m["gr_no"]); pkg += float(m.get("no_of_packets") or 0); wt += float(m.get("weight") or 0)
    out.update({"bilty_count": len(grs), "total_packages": int(pkg), "total_weight": round(wt, 2)})
    return {"status": "success", "data": out}
