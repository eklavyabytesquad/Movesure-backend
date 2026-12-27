"""
Challan-wise accounting
========================
GET /api/ledger/challan-accounts                 -> one row per challan: freight, truck bhada, loading / unloading labour, margin
GET /api/ledger/challan-accounts/{challan_no}    -> one challan in full: truck hisab, loading labour, unloading labour,
                                                    other labour, bilty freight summary, totals

Where the numbers come from (nothing new is stored):
  * Truck hisab   = vouchers with reference_no = challan that debit 'Truck Bhada Expense' (Bhada jodo), credited to a
                    driver ledger. Breakdown (bhada / toll / sales tax / other) from the bill metadata.
  * Labour        = vouchers with reference_no = challan that debit a '... Labour ...' expense ledger (Kaam jodo).
                    Loading vs Unloading is decided by the LABOUR LEDGER name ('unload' -> unloading, 'load' ->
                    loading); otherwise by the bill breakdown (only 'unloading' filled -> unloading); else 'other'.
  * Paid / Baaki  = from the bill: bill_amount - balance_amount.
  * Freight       = bilties on the challan (transit_details): regular bilty.total / manual amount, split to-pay / paid.
Vouchers are matched to a challan only if dated within -15..+120 days of the challan date (challan numbers repeat
across years / books).
"""
from datetime import date, timedelta
from services.supabase_client import get_supabase

CH_COLS = "id, challan_no, branch_id, truck_id, driver_id, owner_id, date, dispatch_date, is_dispatched, " \
          "is_received_at_hub, received_at_hub_timing, total_bilty_count, is_active"
WINDOW_BEFORE, WINDOW_AFTER = 15, 120


def _err(msg, code=400):
    return {"status": "error", "message": msg, "status_code": code}


def _chunks(xs, n=150):
    for i in range(0, len(xs), n):
        yield xs[i:i + n]


def _variants(no):
    return {no, no.lstrip("0") or no}


def _labour_kind(ledger_name: str, md: dict) -> str:
    n = (ledger_name or "").lower()
    if "unload" in n:
        return "unloading"
    if "load" in n:
        return "loading"
    md = md or {}
    filled = {k for k in ("unloading", "crossing", "dala_munshiyana", "labour_wage", "other_charge") if float(md.get(k) or 0)}
    if filled == {"unloading"}:
        return "unloading"
    return "other"


def _entries_for(sb, challans: list[dict]) -> dict:
    """challan_no -> {'truck': [...], 'loading': [...], 'unloading': [...], 'other_labour': [...]}"""
    out = {c["challan_no"]: {"truck": [], "loading": [], "unloading": [], "other_labour": []} for c in challans}
    if not challans:
        return out
    key, cdate = {}, {}
    for c in challans:
        for v in _variants(c["challan_no"]):
            key[v] = c["challan_no"]
        cdate[c["challan_no"]] = date.fromisoformat((c.get("date") or c.get("dispatch_date") or date.today().isoformat())[:10])
    vouchers = []
    for part in _chunks(list(key)):
        vouchers += sb.table("vouchers").select("id, voucher_no, voucher_type, voucher_date, reference_no, narration, "
                                                "total_amount, created_by, created_at") \
                      .in_("reference_no", part).eq("is_active", True).execute().data or []
    vouchers = [v for v in vouchers
                if -WINDOW_BEFORE <= (date.fromisoformat(v["voucher_date"][:10]) - cdate[key[v["reference_no"]]]).days <= WINDOW_AFTER]
    if not vouchers:
        return out
    ents = []
    for part in _chunks([v["id"] for v in vouchers]):
        ents += sb.table("voucher_entries").select("voucher_id, ledger_id, entry_type, amount, bill_reference_id, "
                                                   "bill_allocation_type").in_("voucher_id", part).execute().data or []
    lids = list({e["ledger_id"] for e in ents})
    names = {}
    for part in _chunks(lids):
        for l in sb.table("ledgers").select("id, name, phone").in_("id", part).execute().data or []:
            names[l["id"]] = l
    bill_ids = list({e["bill_reference_id"] for e in ents if e.get("bill_reference_id") and e["entry_type"] == "cr"})
    bills = {}
    for part in _chunks(bill_ids):
        for b in sb.table("ledger_bill_references").select("id, reference_no, bill_amount, balance_amount, metadata, is_settled") \
                   .in_("id", part).execute().data or []:
            bills[b["id"]] = b
    by_v = {}
    for e in ents:
        by_v.setdefault(e["voucher_id"], []).append(e)

    for v in vouchers:
        es = by_v.get(v["id"], [])
        dr = next((e for e in es if e["entry_type"] == "dr" and ("bhada" in (names.get(e["ledger_id"], {}).get("name") or "").lower()
                                                                  or "labour" in (names.get(e["ledger_id"], {}).get("name") or "").lower())), None)
        cr = next((e for e in es if e["entry_type"] == "cr"), None)
        if not dr or not cr:
            continue
        exp_name = (names.get(dr["ledger_id"], {}).get("name") or "").lower()
        party = names.get(cr["ledger_id"], {})
        b = bills.get(cr.get("bill_reference_id")) or {}
        md = b.get("metadata") or {}
        amt = round(float(cr["amount"] or 0), 2)
        bal = round(float(b["balance_amount"]), 2) if b.get("balance_amount") is not None else amt
        row = {"voucher_id": v["id"], "voucher_no": v["voucher_no"], "voucher_date": v["voucher_date"],
               "ledger_id": cr["ledger_id"], "ledger_name": party.get("name") or "", "phone": party.get("phone"),
               "amount": amt, "paid": round(amt - bal, 2), "baaki": bal, "narration": v.get("narration") or "",
               "breakdown": {k: v2 for k, v2 in md.items() if k not in ("challan_no", "truck_number", "note")} or None,
               "truck_number": md.get("truck_number"), "note": md.get("note")}
        cn = key[v["reference_no"]]
        if "bhada" in exp_name:
            out[cn]["truck"].append(row)
        else:
            kind = _labour_kind(row["ledger_name"], md)
            row["labour_type"] = kind
            out[cn]["loading" if kind == "loading" else "unloading" if kind == "unloading" else "other_labour"].append(row)
    return out


def _freight_for(sb, challan_nos: list[str]) -> dict:
    """challan_no -> {bilties, packages, weight, total, topay, paid, tbb}"""
    out = {n: {"bilties": 0, "packages": 0, "weight": 0.0, "total": 0.0, "topay": 0.0, "paid": 0.0, "tbb": 0.0}
           for n in challan_nos}
    if not challan_nos:
        return out
    gr_ch = {}
    for part in _chunks(challan_nos):
        for t in sb.table("transit_details").select("gr_no, challan_no").in_("challan_no", part).execute().data or []:
            gr_ch[t["gr_no"]] = t["challan_no"]
    grs, seen = list(gr_ch), set()

    def add(ch, pkg, wt, amt, mode):
        f = out[ch]
        f["bilties"] += 1; f["packages"] += int(pkg or 0); f["weight"] += float(wt or 0); f["total"] += float(amt or 0)
        m = (mode or "").lower().replace("_", "-")
        f["paid" if m == "paid" else "tbb" if "tbb" in m or "bill" in m else "topay"] += float(amt or 0)
    for part in _chunks(grs):
        for b in sb.table("bilty").select("gr_no, no_of_pkg, wt, total, payment_mode, saving_option") \
                   .in_("gr_no", part).eq("is_active", True).is_("deleted_at", "null").execute().data or []:
            if b["gr_no"] in seen or "CANCEL" in (b.get("saving_option") or "").upper():
                continue
            seen.add(b["gr_no"]); add(gr_ch[b["gr_no"]], b["no_of_pkg"], b["wt"], b["total"], b["payment_mode"])
        rest = [g for g in part if g not in seen]
        for part2 in _chunks(rest):
            for m in sb.table("station_bilty_summary").select("gr_no, no_of_packets, weight, amount, payment_status") \
                       .in_("gr_no", part2).execute().data or []:
                if m["gr_no"] in seen:
                    continue
                seen.add(m["gr_no"]); add(gr_ch[m["gr_no"]], m["no_of_packets"], m["weight"], m["amount"], m["payment_status"])
    for f in out.values():
        for k in ("weight", "total", "topay", "paid", "tbb"):
            f[k] = round(f[k], 2)
    return out


def _people(sb, chs):
    tids = list({c["truck_id"] for c in chs if c.get("truck_id")})
    sids = list({x for c in chs for x in (c.get("driver_id"), c.get("owner_id")) if x})
    trucks = {t["id"]: t["truck_number"] for t in (sb.table("trucks").select("id, truck_number").in_("id", tids).execute().data if tids else [])}
    staff = {s["id"]: s for s in (sb.table("staff").select("id, name, mobile_number").in_("id", sids).execute().data if sids else [])}
    return trucks, staff


def _sum(rows, k="amount"):
    return round(sum(float(r.get(k) or 0) for r in rows), 2)


def _summary(c, e, f, trucks, staff):
    truck_bhada = _sum(e["truck"]); loading = _sum(e["loading"]); unloading = _sum(e["unloading"])
    other = _sum(e["other_labour"]); expense = round(truck_bhada + loading + unloading + other, 2)
    all_rows = e["truck"] + e["loading"] + e["unloading"] + e["other_labour"]
    d = staff.get(c.get("driver_id")) or {}
    missing = [k for k, rows in (("truck", e["truck"]), ("loading", e["loading"]), ("unloading", e["unloading"])) if not rows]
    return {
        "challan_no": c["challan_no"], "challan_id": c["id"], "branch_id": c.get("branch_id"),
        "date": c.get("date"), "dispatch_date": c.get("dispatch_date"),
        "is_dispatched": bool(c.get("is_dispatched")), "is_received_at_hub": bool(c.get("is_received_at_hub")),
        "truck_number": trucks.get(c.get("truck_id")), "driver_name": d.get("name"), "driver_mobile": d.get("mobile_number"),
        "bilties": f["bilties"], "packages": f["packages"], "weight": f["weight"],
        "freight_total": f["total"], "freight_topay": f["topay"], "freight_paid": f["paid"], "freight_tbb": f["tbb"],
        "truck_bhada": truck_bhada, "loading_labour": loading, "unloading_labour": unloading, "other_labour": other,
        "total_expense": expense, "margin": round(f["total"] - expense, 2),
        "paid": _sum(all_rows, "paid"), "baaki": _sum(all_rows, "baaki"),
        "missing": missing,          # which of truck / loading / unloading has no entry yet
    }


def list_challan_accounts(from_date: str | None = None, to_date: str | None = None, branch_id: str | None = None,
                          q: str | None = None, only_missing: bool = False, limit: int = 100) -> dict:
    sb = get_supabase()
    to = to_date or date.today().isoformat()
    frm = from_date or (date.fromisoformat(to) - timedelta(days=30)).isoformat()
    if frm > to:
        return _err("from_date is after to_date")
    limit = max(1, min(int(limit or 100), 300))
    qy = sb.table("challan_details").select(CH_COLS).eq("is_active", True).gte("date", frm).lte("date", to)
    if branch_id:
        qy = qy.eq("branch_id", branch_id)
    if q and q.strip():
        qy = qy.ilike("challan_no", f"%{q.strip().lstrip('0') or q.strip()}%")
    chs = qy.order("date", desc=True).order("challan_no", desc=True).limit(limit).execute().data or []
    trucks, staff = _people(sb, chs)
    ents = _entries_for(sb, chs)
    fr = _freight_for(sb, [c["challan_no"] for c in chs])
    rows = [_summary(c, ents[c["challan_no"]], fr[c["challan_no"]], trucks, staff) for c in chs]
    if only_missing:
        rows = [r for r in rows if r["missing"]]
    keys = ("bilties", "packages", "weight", "freight_total", "freight_topay", "freight_paid", "freight_tbb", "truck_bhada",
            "loading_labour", "unloading_labour", "other_labour", "total_expense", "margin", "paid", "baaki")
    totals = {k: round(sum(r[k] for r in rows), 2) for k in keys}
    totals["challans"] = len(rows)
    return {"status": "success", "from_date": frm, "to_date": to, "data": rows, "totals": totals, "count": len(rows)}


def get_challan_account(challan_no: str, branch_id: str | None = None) -> dict:
    sb = get_supabase()
    no = (challan_no or "").strip()
    if not no:
        return _err("challan_no is required")
    if no.isdigit():
        no = no.zfill(4)
    qy = sb.table("challan_details").select(CH_COLS).eq("challan_no", no).eq("is_active", True)
    if branch_id:
        qy = qy.eq("branch_id", branch_id)
    chs = qy.order("date", desc=True).limit(1).execute().data or []
    if not chs:
        return _err(f"Challan {no} not found", 404)
    c = chs[0]
    trucks, staff = _people(sb, chs)
    e = _entries_for(sb, chs)[no]
    f = _freight_for(sb, [no])[no]
    s = _summary(c, e, f, trucks, staff)
    o = staff.get(c.get("owner_id")) or {}
    s["owner_name"] = o.get("name")

    def section(rows, title):
        return {"title": title, "entries": rows, "total": _sum(rows), "paid": _sum(rows, "paid"), "baaki": _sum(rows, "baaki")}
    tb = {k: round(sum(float((r.get("breakdown") or {}).get(k) or 0) for r in e["truck"]), 2)
          for k in ("bhada", "toll", "sales_tax", "other_charge")}
    if e["truck"] and not any(tb.values()):
        tb["bhada"] = s["truck_bhada"]
    truck = section(e["truck"], "Truck hisab")
    truck["breakdown"] = tb
    return {"status": "success", "data": {
        "summary": s,
        "truck": truck,
        "loading": section(e["loading"], "Loading labour"),
        "unloading": section(e["unloading"], "Unloading labour"),
        "other_labour": section(e["other_labour"], "Other labour"),
        "freight": f,
    }}
