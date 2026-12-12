"""
Invoice ↔ Bilty link service
----------------------------
Which bill (invoice) went on which bilty and challan, with history.

Background
  Manual bilties (station_bilty_summary) are entered daily; when the bill is not ready the
  consignor/consignee are left empty. Bills are then made in the invoice module from our
  billing firms (Komaley Ent.P, Rita Traders, Kunal Traders, N.S Wood & Hardware ...).
  Staff then write the billing firm as the bilty's consignor.

  This service records the link in `invoice_bilty_links` (migration 028) and gives
  challan-wise views:
    • every bilty on a challan → billed / party-only / no-bill + the bills on it
    • bills used per challan, per billing firm
    • unbilled bilties to pick from when making a bill
    • advance bills (no bilty yet) + bilty suggestions by pvt marks
    • link history for each bill

Bill status of a bilty
  BILLED      — at least one active bill linked in the system
  BILL_CANCELLED — no active bill, but a bill was moved off it to another bilty
                (bilty lost / cancelled, bill reprinted on a new bilty — migration 029)
  PARTY_ONLY  — consignor/consignee are filled but no bill is linked
                (regular bilties, or a manual bilty billed before this feature)
  NO_BILL     — consignor empty and no bill linked  → needs a bill

Data notes
  • transit_details.bilty_id is set for regular bilties and NULL for manual ones;
    manual bilties are matched by gr_no in station_bilty_summary.
  • Manual gr_no can repeat (books reused) → the row closest before the challan date wins,
    and links always store station_bilty_summary.id, never only the GR.
  • invoice_master.bilty_id has an FK to bilty, so manual bilties live only in the link table.
"""
from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Optional

from services.supabase_client import get_supabase

CHUNK = 150

INV_COLS = (
    "id, invoice_no, invoice_date, tenant_id, seller_name, buyer_name, buyer_gstin, "
    "pvt_marks, gr_no, challan_no, total_amount, status, payment_status, is_advance, "
    "e_way_bill, created_at"
)
LINK_COLS = (
    "id, invoice_id, bilty_source, station_bilty_id, bilty_id, gr_no, challan_no, station, "
    "pvt_marks, filled_bilty_parties, link_type, remarks, is_active, linked_by, linked_at, "
    "unlinked_by, unlinked_at, unlink_reason, link_status, moved_to_link_id, moved_from_link_id, "
    "is_downloaded, first_downloaded_at, last_downloaded_at, last_downloaded_by, download_count"
)
SBS_COLS = (
    "id, gr_no, station, city_id, consignor, consignee, contents, no_of_packets, weight, "
    "payment_status, amount, pvt_marks, delivery_type, e_way_bill, created_at"
)
BILTY_COLS = (
    "id, gr_no, bilty_date, to_city_id, consignor_name, consignee_name, contain, no_of_pkg, "
    "wt, total, payment_mode, pvt_marks, delivery_type, e_way_bill, saving_option, is_active, created_at"
)


# ── small helpers ─────────────────────────────────────────────────────────────

def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _err(msg: str, code: int = 400, **extra) -> dict:
    return {"status": "error", "message": msg, "status_code": code, **extra}


def _chunks(seq, n=CHUNK):
    seq = list(seq)
    for i in range(0, len(seq), n):
        yield seq[i:i + n]


def _fetch_in(sb, table: str, cols: str, field: str, values, extra=None) -> list:
    out = []
    for part in _chunks({v for v in values if v}):
        q = sb.table(table).select(cols).in_(field, part)
        if extra:
            q = extra(q)
        out += q.execute().data or []
    return out


def _blank(v) -> bool:
    return not (v or "").strip() if isinstance(v, str) or v is None else False


def split_marks(pvt_marks: Optional[str]) -> tuple[str, Optional[int]]:
    """'RAJAN/3' → ('RAJAN', 3).  'T.T.G/ANEES' → ('T.T.G/ANEES', None)."""
    p = re.sub(r"\s+", " ", (pvt_marks or "").strip().upper())
    m = re.match(r"^(.*?)\s*/\s*(\d+)$", p)
    if m:
        return m.group(1).strip(), int(m.group(2))
    return p, None


def _party_key(name: Optional[str]) -> str:
    """First 3 letters/digits — 'KOMLEY ENT.P' and 'KOMALEY ENTERPRISES' both → 'KOM'."""
    return re.sub(r"[^A-Z0-9]", "", (name or "").upper())[:3]


def _dl(l: dict) -> dict:
    """Download fields of a link, for the bill entries on bilty rows."""
    return {"is_downloaded": bool(l.get("is_downloaded")), "download_count": l.get("download_count") or 0,
            "last_downloaded_at": l.get("last_downloaded_at")}


def _invoice_brief(inv: dict) -> dict:
    return {k: inv.get(k) for k in (
        "id", "invoice_no", "invoice_date", "tenant_id", "seller_name", "buyer_name",
        "pvt_marks", "total_amount", "status", "payment_status", "is_advance",
    )}


# ── resolve challans → bilties ────────────────────────────────────────────────

def _challan_rows(sb, challan_nos: list[str]) -> dict:
    rows = _fetch_in(
        sb, "challan_details",
        "id, challan_no, date, branch_id, truck_id, is_dispatched, dispatch_date, total_bilty_count, is_active, created_at",
        "challan_no", challan_nos,
    )
    best = {}
    for r in rows:  # same challan_no in two books → keep the latest active one
        cur = best.get(r["challan_no"])
        key = (bool(r.get("is_active")), r.get("created_at") or "")
        if not cur or key > (bool(cur.get("is_active")), cur.get("created_at") or ""):
            best[r["challan_no"]] = r
    return best


def _pick_sbs(cands: list[dict], ref_date: Optional[str]) -> Optional[dict]:
    """Same manual GR in several rows → latest row created on/before the reference date."""
    if not cands:
        return None
    if len(cands) == 1 or not ref_date:
        return max(cands, key=lambda r: r.get("created_at") or "")
    limit = (datetime.fromisoformat(ref_date[:10]) + timedelta(days=1)).date().isoformat()
    before = [r for r in cands if (r.get("created_at") or "")[:10] <= limit]
    pool = before or cands
    return max(pool, key=lambda r: r.get("created_at") or "") if before else min(pool, key=lambda r: r.get("created_at") or "")


def _city_maps(sb, city_ids) -> dict:
    rows = _fetch_in(sb, "cities", "id, city_code, city_name", "id", city_ids)
    return {r["id"]: r for r in rows}


def _active_links(sb, sbs_ids=(), bilty_ids=(), invoice_ids=()) -> list[dict]:
    act = lambda q: q.eq("is_active", True)
    links = []
    links += _fetch_in(sb, "invoice_bilty_links", LINK_COLS, "station_bilty_id", sbs_ids, act)
    links += _fetch_in(sb, "invoice_bilty_links", LINK_COLS, "bilty_id", bilty_ids, act)
    links += _fetch_in(sb, "invoice_bilty_links", LINK_COLS, "invoice_id", invoice_ids, act)
    seen, out = set(), []
    for l in links:
        if l["id"] not in seen:
            seen.add(l["id"])
            out.append(l)
    return out


def _moved_links(sb, sbs_ids=(), bilty_ids=()) -> list[dict]:
    """Links whose bill was moved off this bilty to another one (old bilty → BILL_CANCELLED)."""
    mv = lambda q: q.eq("link_status", "MOVED")
    links = _fetch_in(sb, "invoice_bilty_links", LINK_COLS, "station_bilty_id", sbs_ids, mv)
    links += _fetch_in(sb, "invoice_bilty_links", LINK_COLS, "bilty_id", bilty_ids, mv)
    return list({l["id"]: l for l in links}.values())


def _cancelled_bill_entries(sb, moved: list[dict], invoices: dict) -> dict:
    """{('sbs'|'bilty', id): [cancelled bill entries]} with where each bill went."""
    # follow the chain A → B → C … so an old bilty also shows where the bill is now
    new_links: dict = {}
    want = {l.get("moved_to_link_id") for l in moved}
    for _ in range(50):
        want = {i for i in want if i and i not in new_links}
        if not want:
            break
        got = _fetch_in(sb, "invoice_bilty_links", LINK_COLS, "id", want)
        new_links.update({l["id"]: l for l in got})
        want = {l.get("moved_to_link_id") for l in got}
    missing = {l["invoice_id"] for l in moved} - set(invoices)
    if missing:
        invoices = {**invoices, **{i["id"]: i for i in _fetch_in(sb, "invoice_master", INV_COLS, "id", missing)}}
    out: dict = {}
    for l in moved:
        inv = invoices.get(l["invoice_id"])
        if not inv:
            continue
        to = new_links.get(l.get("moved_to_link_id")) or {}
        cur, hops, seen = to, 1 if to else 0, set()
        while cur.get("link_status") == "MOVED" and cur.get("moved_to_link_id") in new_links and cur["id"] not in seen:
            seen.add(cur["id"])
            cur = new_links[cur["moved_to_link_id"]]
            hops += 1
        entry = {**_invoice_brief(inv), "link_id": l["id"], "linked_at": l["linked_at"],
                 "moved_at": l.get("unlinked_at"), "reason": l.get("unlink_reason"),
                 "moved_to_gr_no": to.get("gr_no"), "moved_to_challan_no": to.get("challan_no"),
                 "moved_to_station": to.get("station"),
                 # where the bill is now (after all later moves); null if it was later unlinked
                 "current_gr_no": cur.get("gr_no") if cur.get("is_active") else None,
                 "current_challan_no": cur.get("challan_no") if cur.get("is_active") else None,
                 "current_link_id": cur.get("id") if cur.get("is_active") else None,
                 "moves_after": hops}
        key = ("sbs", l["station_bilty_id"]) if l.get("station_bilty_id") else ("bilty", l["bilty_id"])
        out.setdefault(key, []).append(entry)
    return out


def _bill_status(u: dict) -> str:
    if u.get("bills"):
        return "BILLED"
    if u.get("cancelled_bills"):
        return "BILL_CANCELLED"
    return "PARTY_ONLY" if not _blank(u.get("consignor")) else "NO_BILL"


def _unify_sbs(r: dict, cities: dict) -> dict:
    city = cities.get(r.get("city_id")) or {}
    return {
        "source": "MANUAL",
        "station_bilty_id": r["id"],
        "bilty_id": None,
        "gr_no": r["gr_no"],
        "date": (r.get("created_at") or "")[:10],
        "station": r.get("station"),
        "station_name": city.get("city_name") or r.get("station"),
        "consignor": r.get("consignor"),
        "consignee": r.get("consignee"),
        "contents": r.get("contents"),
        "packages": r.get("no_of_packets"),
        "weight": r.get("weight"),
        "amount": r.get("amount"),
        "payment": r.get("payment_status"),
        "pvt_marks": r.get("pvt_marks"),
        "delivery_type": r.get("delivery_type"),
        "e_way_bill": r.get("e_way_bill"),
    }


def _unify_bilty(r: dict, cities: dict) -> dict:
    city = cities.get(r.get("to_city_id")) or {}
    return {
        "source": "REGULAR",
        "station_bilty_id": None,
        "bilty_id": r["id"],
        "gr_no": r["gr_no"],
        "date": r.get("bilty_date") or (r.get("created_at") or "")[:10],
        "station": city.get("city_code"),
        "station_name": city.get("city_name"),
        "consignor": r.get("consignor_name"),
        "consignee": r.get("consignee_name"),
        "contents": r.get("contain"),
        "packages": r.get("no_of_pkg"),
        "weight": r.get("wt"),
        "amount": r.get("total"),
        "payment": r.get("payment_mode"),
        "pvt_marks": r.get("pvt_marks"),
        "delivery_type": r.get("delivery_type"),
        "e_way_bill": r.get("e_way_bill"),
        "cancelled": (r.get("saving_option") or "").upper() == "CANCEL",
    }


def _resolve_challans(sb, challan_nos: list[str]) -> tuple[dict, dict[str, list[dict]]]:
    """Return (challan rows by no, unified bilties by challan_no) with bills attached."""
    challans = _challan_rows(sb, challan_nos)
    transit = _fetch_in(sb, "transit_details", "challan_no, gr_no, bilty_id", "challan_no", challan_nos)

    reg_ids = {t["bilty_id"] for t in transit if t.get("bilty_id")}
    manual_grs = {t["gr_no"] for t in transit if not t.get("bilty_id") and t.get("gr_no")}

    bilties = {r["id"]: r for r in _fetch_in(sb, "bilty", BILTY_COLS, "id", reg_ids)}
    sbs_by_gr: dict[str, list] = {}
    for r in _fetch_in(sb, "station_bilty_summary", SBS_COLS, "gr_no", manual_grs):
        sbs_by_gr.setdefault(r["gr_no"], []).append(r)

    chosen_sbs = {}
    for t in transit:
        if t.get("bilty_id"):
            continue
        ref = (challans.get(t["challan_no"]) or {}).get("date")
        pick = _pick_sbs(sbs_by_gr.get(t["gr_no"], []), ref)
        if pick:
            chosen_sbs[(t["challan_no"], t["gr_no"])] = pick

    cities = _city_maps(
        sb,
        {b.get("to_city_id") for b in bilties.values()} | {s.get("city_id") for s in chosen_sbs.values()},
    )

    sbs_ids = {s["id"] for s in chosen_sbs.values()}
    links = _active_links(sb, sbs_ids=sbs_ids, bilty_ids=reg_ids)
    invoices = {i["id"]: i for i in _fetch_in(sb, "invoice_master", INV_COLS, "id", {l["invoice_id"] for l in links})}
    cancelled = _cancelled_bill_entries(sb, _moved_links(sb, sbs_ids, reg_ids), invoices)
    by_sbs, by_bilty = {}, {}
    for l in links:
        inv = invoices.get(l["invoice_id"])
        if not inv:
            continue
        entry = {**_invoice_brief(inv), "link_id": l["id"], "linked_at": l["linked_at"], "link_type": l["link_type"],
                 **_dl(l)}
        if l.get("station_bilty_id"):
            by_sbs.setdefault(l["station_bilty_id"], []).append(entry)
        if l.get("bilty_id"):
            by_bilty.setdefault(l["bilty_id"], []).append(entry)

    out: dict[str, list] = {c: [] for c in challan_nos}
    for t in transit:
        if t.get("bilty_id"):
            b = bilties.get(t["bilty_id"])
            if not b:
                continue
            u = _unify_bilty(b, cities)
            u["bills"] = by_bilty.get(b["id"], [])
            u["cancelled_bills"] = cancelled.get(("bilty", b["id"]), [])
        else:
            s = chosen_sbs.get((t["challan_no"], t["gr_no"]))
            if not s:
                out[t["challan_no"]].append({
                    "source": "UNKNOWN", "gr_no": t["gr_no"], "bills": [], "cancelled_bills": [],
                    "bill_status": "NOT_FOUND", "challan_no": t["challan_no"],
                })
                continue
            u = _unify_sbs(s, cities)
            u["bills"] = by_sbs.get(s["id"], [])
            u["cancelled_bills"] = cancelled.get(("sbs", s["id"]), [])
        u["challan_no"] = t["challan_no"]
        u["bill_status"] = _bill_status(u)
        out[t["challan_no"]].append(u)

    for c in out:
        out[c].sort(key=lambda x: (x.get("source") != "MANUAL", str(x.get("gr_no"))))
    return challans, out


def _summarize(bilties: list[dict]) -> dict:
    live = [b for b in bilties if not b.get("cancelled")]
    bills, by_seller = {}, {}
    for b in live:
        for inv in b.get("bills", []):
            bills[inv["id"]] = inv
    for inv in bills.values():
        s = by_seller.setdefault(inv.get("seller_name") or "-", {"seller_name": inv.get("seller_name"), "bills": 0, "amount": 0.0})
        s["bills"] += 1
        s["amount"] = round(s["amount"] + float(inv.get("total_amount") or 0), 2)
    return {
        "total_bilties": len(live),
        "manual_bilties": sum(1 for b in live if b.get("source") == "MANUAL"),
        "regular_bilties": sum(1 for b in live if b.get("source") == "REGULAR"),
        "billed": sum(1 for b in live if b["bill_status"] == "BILLED"),
        "party_only": sum(1 for b in live if b["bill_status"] == "PARTY_ONLY"),
        "no_bill": sum(1 for b in live if b["bill_status"] == "NO_BILL"),
        "bill_cancelled": sum(1 for b in live if b["bill_status"] == "BILL_CANCELLED"),
        "bills_moved_out": sum(len(b.get("cancelled_bills") or []) for b in live),
        "not_found": sum(1 for b in live if b["bill_status"] == "NOT_FOUND"),
        "bills_used": len(bills),
        "bills_downloaded": sum(1 for b in live for i in b.get("bills", []) if i.get("is_downloaded")),
        "bills_not_downloaded": sum(1 for b in live for i in b.get("bills", []) if not i.get("is_downloaded")),
        "bills_amount": round(sum(float(i.get("total_amount") or 0) for i in bills.values()), 2),
        "by_seller": sorted(by_seller.values(), key=lambda x: -x["bills"]),
    }


# ── suggestions (pvt marks + packages + billing firm) ─────────────────────────

def _score(bilty_marks, bilty_pkgs, bilty_consignor, inv_marks, inv_seller) -> int:
    b_base, _ = split_marks(bilty_marks)
    i_base, i_pkgs = split_marks(inv_marks)
    if not b_base or b_base != i_base:
        return 0
    score = 50
    if i_pkgs is not None and bilty_pkgs is not None:
        if int(i_pkgs) == int(bilty_pkgs or 0):
            score += 30
        else:
            score -= 20
    if bilty_consignor and _party_key(bilty_consignor) == _party_key(inv_seller):
        score += 20
    return max(score, 1)


def _unlinked_invoices(sb, since: Optional[str] = None, tenant_id: Optional[str] = None) -> list[dict]:
    q = sb.table("invoice_master").select(INV_COLS).eq("is_active", True).neq("status", "CANCELLED")
    if since:
        q = q.gte("invoice_date", since)
    if tenant_id:
        q = q.eq("tenant_id", tenant_id)
    invs = q.order("invoice_date", desc=True).limit(1000).execute().data or []
    linked = {l["invoice_id"] for l in _active_links(sb, invoice_ids=[i["id"] for i in invs])}
    return [i for i in invs if i["id"] not in linked]


def _attach_suggestions(sb, bilties: list[dict], ref_date: Optional[str]):
    need = [b for b in bilties if b.get("bill_status") in ("NO_BILL", "PARTY_ONLY") and b.get("pvt_marks")]
    if not need:
        return
    since = None
    if ref_date:
        since = (datetime.fromisoformat(ref_date[:10]) - timedelta(days=30)).date().isoformat()
    invs = _unlinked_invoices(sb, since)
    for b in need:
        sug = []
        for i in invs:
            s = _score(b.get("pvt_marks"), b.get("packages"), b.get("consignor"), i.get("pvt_marks"), i.get("seller_name"))
            if s >= 50:
                sug.append({**_invoice_brief(i), "score": s})
        b["suggested_bills"] = sorted(sug, key=lambda x: -x["score"])[:5]


# ══════════════════════════════════════════════════════════════════════════════
# PUBLIC: challan views
# ══════════════════════════════════════════════════════════════════════════════

def _norm_challan(no) -> str:
    no = str(no or "").strip()
    return no.zfill(4) if no.isdigit() and len(no) < 4 else no


def get_challan_bill_view(challan_no: str, with_suggestions: bool = True) -> dict:
    """Every bilty on one challan with its bill status, bills and a summary."""
    try:
        sb = get_supabase()
        challan_no = _norm_challan(challan_no)
        challans, bilties = _resolve_challans(sb, [challan_no])
        ch = challans.get(challan_no)
        rows = bilties.get(challan_no, [])
        if not ch and not rows:
            return _err(f"Challan {challan_no} not found", 404)
        if with_suggestions:
            _attach_suggestions(sb, rows, (ch or {}).get("date"))
        return {
            "status": "success",
            "data": {
                "challan": ch or {"challan_no": challan_no},
                "summary": _summarize(rows),
                "bilties": rows,
            },
        }
    except Exception as e:
        return _err(str(e), 500)


def list_challans_bill_summary(
    from_date: Optional[str] = None,
    to_date: Optional[str] = None,
    branch_id: Optional[str] = None,
    limit: int = 30,
) -> dict:
    """One row per challan: total / billed / party-only / no-bill bilties and bills used."""
    try:
        sb = get_supabase()
        q = sb.table("challan_details").select("challan_no, date").eq("is_active", True)
        if from_date:
            q = q.gte("date", from_date)
        if to_date:
            q = q.lte("date", to_date)
        if branch_id:
            q = q.eq("branch_id", branch_id)
        rows = q.order("date", desc=True).order("challan_no", desc=True).limit(max(1, min(limit, 200))).execute().data or []
        nos = list(dict.fromkeys(r["challan_no"] for r in rows))
        if not nos:
            return {"status": "success", "data": []}
        challans, bilties = _resolve_challans(sb, nos)
        out = []
        for no in nos:
            s = _summarize(bilties.get(no, []))
            s.pop("by_seller", None)
            ch = challans.get(no) or {}
            out.append({
                "challan_no": no,
                "date": ch.get("date"),
                "is_dispatched": ch.get("is_dispatched"),
                "dispatch_date": ch.get("dispatch_date"),
                **s,
            })
        return {"status": "success", "data": out}
    except Exception as e:
        return _err(str(e), 500)


def list_unbilled_bilties(
    challan_no: Optional[str] = None,
    from_date: Optional[str] = None,
    to_date: Optional[str] = None,
    station: Optional[str] = None,
    search: Optional[str] = None,
    include_party_only: bool = False,
    limit: int = 300,
) -> dict:
    """
    Manual bilties that still need a bill — the list to pick from when making a bill.
    With challan_no: only that challan. Without: manual bilties created in the date range
    (default last 15 days), including ones not yet loaded on any challan (challan_no = null).
    """
    try:
        sb = get_supabase()
        wanted = {"NO_BILL"} | ({"PARTY_ONLY"} if include_party_only else set())

        if challan_no:
            challan_no = _norm_challan(challan_no)
            challans, bilties = _resolve_challans(sb, [challan_no])
            rows = [b for b in bilties.get(challan_no, []) if b["source"] == "MANUAL" and b["bill_status"] in wanted]
        else:
            if not from_date:
                from_date = (datetime.now(timezone.utc) - timedelta(days=15)).date().isoformat()
            q = sb.table("station_bilty_summary").select(SBS_COLS).gte("created_at", from_date)
            if to_date:
                q = q.lt("created_at", (datetime.fromisoformat(to_date[:10]) + timedelta(days=1)).date().isoformat())
            if station:
                q = q.eq("station", station.upper())
            if not include_party_only:
                q = q.or_("consignor.is.null,consignor.eq.")
            sbs = q.order("created_at", desc=True).limit(2000).execute().data or []
            ids = [s["id"] for s in sbs]
            linked = {l["station_bilty_id"] for l in _active_links(sb, sbs_ids=ids)}
            linked |= {l["station_bilty_id"] for l in _moved_links(sb, sbs_ids=ids)}  # bill moved off → BILL_CANCELLED
            sbs = [s for s in sbs if s["id"] not in linked]
            if not include_party_only:
                sbs = [s for s in sbs if _blank(s.get("consignor"))]
            cities = _city_maps(sb, {s.get("city_id") for s in sbs})
            transit = _fetch_in(sb, "transit_details", "challan_no, gr_no, bilty_id, created_at", "gr_no", {s["gr_no"] for s in sbs},
                                lambda q: q.is_("bilty_id", "null"))
            tr_by_gr: dict[str, list] = {}
            for t in sorted(transit, key=lambda t: t.get("created_at") or ""):
                tr_by_gr.setdefault(t["gr_no"], []).append(t)
            rows = []
            for s in sbs:
                u = _unify_sbs(s, cities)
                # GR books get reused → only a challan loaded on/after this bilty was made
                made = (s.get("created_at") or "")[:10]
                u["challan_no"] = next((t["challan_no"] for t in tr_by_gr.get(s["gr_no"], [])
                                        if (t.get("created_at") or "")[:10] >= made), None)
                u["bills"] = []
                u["cancelled_bills"] = []
                u["bill_status"] = "NO_BILL" if _blank(s.get("consignor")) else "PARTY_ONLY"
                rows.append(u)

        if search:
            k = search.strip().upper()
            rows = [r for r in rows if k in str(r.get("gr_no", "")).upper() or k in (r.get("pvt_marks") or "").upper()
                    or k in (r.get("station") or "").upper() or k in (r.get("station_name") or "").upper()]
        rows = rows[:limit]
        return {"status": "success", "count": len(rows), "data": rows}
    except Exception as e:
        return _err(str(e), 500)


def search_bilty_for_bill(gr_no: str) -> dict:
    """Find a bilty by GR (manual and regular) with its challan, bill status and bills."""
    try:
        sb = get_supabase()
        gr = (gr_no or "").strip()
        if not gr:
            return _err("gr_no is required")
        sbs = sb.table("station_bilty_summary").select(SBS_COLS).eq("gr_no", gr).execute().data or []
        reg = sb.table("bilty").select(BILTY_COLS).eq("gr_no", gr.upper()).eq("is_active", True).execute().data or []
        cities = _city_maps(sb, {s.get("city_id") for s in sbs} | {b.get("to_city_id") for b in reg})
        transit = (sb.table("transit_details").select("challan_no, gr_no, bilty_id, created_at")
                   .in_("gr_no", list({gr, gr.upper()})).order("created_at").execute().data or [])
        links = _active_links(sb, sbs_ids=[s["id"] for s in sbs], bilty_ids=[b["id"] for b in reg])
        invs = {i["id"]: i for i in _fetch_in(sb, "invoice_master", INV_COLS, "id", {l["invoice_id"] for l in links})}
        cancelled = _cancelled_bill_entries(
            sb, _moved_links(sb, [s["id"] for s in sbs], [b["id"] for b in reg]), invs)

        rows = []
        for s in sbs:
            u = _unify_sbs(s, cities)
            made = (s.get("created_at") or "")[:10]
            u["challan_no"] = next((t["challan_no"] for t in transit
                                    if not t.get("bilty_id") and (t.get("created_at") or "")[:10] >= made), None)
            u["bills"] = [{**_invoice_brief(invs[l["invoice_id"]]), "link_id": l["id"], **_dl(l)} for l in links
                          if l.get("station_bilty_id") == s["id"] and l["invoice_id"] in invs]
            u["cancelled_bills"] = cancelled.get(("sbs", s["id"]), [])
            rows.append(u)
        for b in reg:
            u = _unify_bilty(b, cities)
            u["challan_no"] = next((t["challan_no"] for t in transit if t.get("bilty_id") == b["id"]), None)
            u["bills"] = [{**_invoice_brief(invs[l["invoice_id"]]), "link_id": l["id"], **_dl(l)} for l in links
                          if l.get("bilty_id") == b["id"] and l["invoice_id"] in invs]
            u["cancelled_bills"] = cancelled.get(("bilty", b["id"]), [])
            rows.append(u)
        for u in rows:
            u["bill_status"] = _bill_status(u)
        rows.sort(key=lambda r: r.get("date") or "", reverse=True)
        return {"status": "success", "count": len(rows), "data": rows}
    except Exception as e:
        return _err(str(e), 500)


# ══════════════════════════════════════════════════════════════════════════════
# PUBLIC: advance bills + suggestions
# ══════════════════════════════════════════════════════════════════════════════

def list_pending_bills(
    tenant_id: Optional[str] = None,
    only_advance: bool = False,
    from_date: Optional[str] = None,
    with_suggestions: bool = True,
) -> dict:
    """Bills not linked to any bilty yet (advance bills, and older bills never linked)."""
    try:
        sb = get_supabase()
        invs = _unlinked_invoices(sb, from_date, tenant_id)
        if only_advance:
            invs = [i for i in invs if i.get("is_advance")]
        if with_suggestions and invs:
            since = min(i["invoice_date"] for i in invs if i.get("invoice_date")) if any(i.get("invoice_date") for i in invs) else None
            since = (datetime.fromisoformat(since) - timedelta(days=15)).date().isoformat() if since else None
            q = sb.table("station_bilty_summary").select(SBS_COLS)
            if since:
                q = q.gte("created_at", since)
            sbs = q.order("created_at", desc=True).limit(5000).execute().data or []
            ids = [s["id"] for s in sbs]
            linked = {l["station_bilty_id"] for l in _active_links(sb, sbs_ids=ids)}
            linked |= {l["station_bilty_id"] for l in _moved_links(sb, sbs_ids=ids)}  # lost / cancelled bilty
            sbs = [s for s in sbs if s["id"] not in linked]
            by_base: dict[str, list] = {}
            for s in sbs:
                by_base.setdefault(split_marks(s.get("pvt_marks"))[0], []).append(s)
            for i in invs:
                base, _ = split_marks(i.get("pvt_marks"))
                sug = []
                for s in by_base.get(base, []) if base else []:
                    sc = _score(s.get("pvt_marks"), s.get("no_of_packets"), s.get("consignor"), i.get("pvt_marks"), i.get("seller_name"))
                    if sc >= 50:
                        sug.append({"station_bilty_id": s["id"], "gr_no": s["gr_no"], "station": s.get("station"),
                                    "date": (s.get("created_at") or "")[:10], "pvt_marks": s.get("pvt_marks"),
                                    "packages": s.get("no_of_packets"), "consignor": s.get("consignor"),
                                    "consignee": s.get("consignee"), "score": sc})
                i["suggested_bilties"] = sorted(sug, key=lambda x: -x["score"])[:5]
        return {"status": "success", "count": len(invs), "data": invs}
    except Exception as e:
        return _err(str(e), 500)


def suggest_bilties(
    invoice_id: Optional[str] = None,
    pvt_marks: Optional[str] = None,
    seller_name: Optional[str] = None,
    days: int = 45,
) -> dict:
    """Ranked manual bilties for a bill, by pvt marks base + packages (+ billing firm)."""
    try:
        sb = get_supabase()
        if invoice_id:
            inv = sb.table("invoice_master").select(INV_COLS).eq("id", invoice_id).single().execute().data
            if not inv:
                return _err("Invoice not found", 404)
            pvt_marks = pvt_marks or inv.get("pvt_marks")
            seller_name = seller_name or inv.get("seller_name")
        base, _ = split_marks(pvt_marks)
        if not base:
            return {"status": "success", "count": 0, "data": []}
        since = (datetime.now(timezone.utc) - timedelta(days=days)).date().isoformat()
        sbs = (sb.table("station_bilty_summary").select(SBS_COLS).gte("created_at", since)
               .ilike("pvt_marks", f"{base}%").limit(500).execute().data or [])
        moved_off = {l["station_bilty_id"] for l in _moved_links(sb, sbs_ids=[s["id"] for s in sbs])}
        links = _active_links(sb, sbs_ids=[s["id"] for s in sbs])
        linked_to = {}
        for l in links:
            linked_to.setdefault(l["station_bilty_id"], []).append(l["invoice_id"])
        cities = _city_maps(sb, {s.get("city_id") for s in sbs})
        out = []
        for s in sbs:
            sc = _score(s.get("pvt_marks"), s.get("no_of_packets"), s.get("consignor"), pvt_marks, seller_name)
            if sc < 1:
                continue
            u = _unify_sbs(s, cities)
            u["score"] = sc
            u["already_billed"] = bool(linked_to.get(s["id"]))
            u["linked_invoice_ids"] = linked_to.get(s["id"], [])
            u["bill_cancelled"] = s["id"] in moved_off and not u["already_billed"]  # bilty lost / cancelled
            out.append(u)
        out.sort(key=lambda x: (x["already_billed"] or x["bill_cancelled"], -x["score"], x.get("date") or ""), reverse=False)
        return {"status": "success", "count": len(out), "data": out[:20]}
    except Exception as e:
        return _err(str(e), 500)


# ══════════════════════════════════════════════════════════════════════════════
# PUBLIC: link / unlink / history
# ══════════════════════════════════════════════════════════════════════════════

def _resolve_target(sb, ref: dict) -> tuple[Optional[dict], Optional[dict]]:
    """
    ref: { station_bilty_id } | { bilty_id } | { gr_no, source?: MANUAL|REGULAR, challan_no? }
    → (target, error)
    """
    sbs_id, bilty_id = ref.get("station_bilty_id"), ref.get("bilty_id")
    gr = str(ref.get("gr_no") or "").strip()
    source = (ref.get("source") or ref.get("bilty_source") or "").upper()

    if not sbs_id and not bilty_id and gr:
        if source != "REGULAR":
            cands = sb.table("station_bilty_summary").select(SBS_COLS).eq("gr_no", gr).execute().data or []
            if len(cands) > 1:
                ref_date = None
                if ref.get("challan_no"):
                    ch = _challan_rows(sb, [_norm_challan(ref["challan_no"])]).get(_norm_challan(ref["challan_no"]))
                    ref_date = (ch or {}).get("date")
                pick = _pick_sbs(cands, ref_date or datetime.now(timezone.utc).date().isoformat())
                sbs_id = pick["id"] if pick else None
            elif cands:
                sbs_id = cands[0]["id"]
        if not sbs_id and source != "MANUAL":
            reg = sb.table("bilty").select("id").eq("gr_no", gr.upper()).eq("is_active", True).limit(1).execute().data
            if reg:
                bilty_id = reg[0]["id"]
        if not sbs_id and not bilty_id:
            return None, _err(f"No bilty found with GR {gr}", 404)

    if sbs_id:
        s = sb.table("station_bilty_summary").select(SBS_COLS).eq("id", sbs_id).limit(1).execute().data
        if not s:
            return None, _err("Manual bilty not found", 404)
        s = s[0]
        challan = ref.get("challan_no")
        if not challan:
            t = (sb.table("transit_details").select("challan_no, created_at").eq("gr_no", s["gr_no"]).is_("bilty_id", "null")
                 .gte("created_at", (s.get("created_at") or "")[:10] or "2000-01-01")
                 .order("created_at").limit(1).execute().data)
            challan = t[0]["challan_no"] if t else None
        return {"source": "MANUAL", "row": s, "station_bilty_id": s["id"], "bilty_id": None,
                "gr_no": s["gr_no"], "station": s.get("station"), "pvt_marks": s.get("pvt_marks"),
                "consignor": s.get("consignor"), "consignee": s.get("consignee"),
                "challan_no": _norm_challan(challan) if challan else None}, None

    if bilty_id:
        b = sb.table("bilty").select(BILTY_COLS).eq("id", bilty_id).limit(1).execute().data
        if not b:
            return None, _err("Bilty not found", 404)
        b = b[0]
        if (b.get("saving_option") or "").upper() == "CANCEL" or b.get("is_active") is False:
            return None, _err(f"Bilty {b['gr_no']} is cancelled", 400)
        challan = ref.get("challan_no")
        if not challan:
            t = sb.table("transit_details").select("challan_no").eq("bilty_id", b["id"]).limit(1).execute().data
            challan = t[0]["challan_no"] if t else None
        city = _city_maps(sb, [b.get("to_city_id")]).get(b.get("to_city_id")) or {}
        return {"source": "REGULAR", "row": b, "station_bilty_id": None, "bilty_id": b["id"],
                "gr_no": b["gr_no"], "station": city.get("city_code"), "pvt_marks": b.get("pvt_marks"),
                "consignor": b.get("consignor_name"), "consignee": b.get("consignee_name"),
                "challan_no": _norm_challan(challan) if challan else None}, None

    return None, _err("Give station_bilty_id, bilty_id or gr_no")


def check_link(sb, invoice_id: Optional[str], ref: dict, force: bool = False) -> tuple[Optional[dict], Optional[dict]]:
    """Validate a link before writing. Returns (target, error). Used by create_invoice too."""
    target, err = _resolve_target(sb, ref)
    if err:
        return None, err
    existing = _active_links(
        sb,
        sbs_ids=[target["station_bilty_id"]] if target["station_bilty_id"] else (),
        bilty_ids=[target["bilty_id"]] if target["bilty_id"] else (),
    )
    if invoice_id and any(l["invoice_id"] == invoice_id for l in existing):
        return None, _err(f"This bill is already linked to bilty {target['gr_no']}", 409, already_linked=True)
    others = [l for l in existing if l["invoice_id"] != invoice_id]
    if others and not force:
        invs = _fetch_in(sb, "invoice_master", INV_COLS, "id", {l["invoice_id"] for l in others})
        return None, _err(
            f"Bilty {target['gr_no']} already has {len(invs)} bill(s): "
            + ", ".join(i["invoice_no"] for i in invs)
            + ". Send force=true to add this bill too.",
            409,
            existing_bills=[_invoice_brief(i) for i in invs],
        )
    target["existing_bills"] = len(others)
    return target, None


def apply_link(sb, invoice: dict, target: dict, linked_by: Optional[str] = None,
               fill_bilty_parties: bool = True, link_type: str = "DIRECT", remarks: Optional[str] = None) -> dict:
    """Write the link (assumes check_link passed)."""
    now = _now()
    filled = False
    if target["source"] == "MANUAL" and fill_bilty_parties:
        upd = {}
        if _blank(target.get("consignor")) and invoice.get("seller_name"):
            upd["consignor"] = invoice["seller_name"].strip()
        if _blank(target.get("consignee")) and invoice.get("buyer_name"):
            upd["consignee"] = invoice["buyer_name"].strip()
        if _blank(target["row"].get("e_way_bill")) and (invoice.get("e_way_bill") or "").strip():
            upd["e_way_bill"] = invoice["e_way_bill"].strip()
        if upd:
            upd["updated_at"] = now
            if linked_by:
                upd["updated_by"] = linked_by
            sb.table("station_bilty_summary").update(upd).eq("id", target["station_bilty_id"]).execute()
            filled = "consignor" in upd or "consignee" in upd

    link = {
        "invoice_id": invoice["id"],
        "bilty_source": target["source"],
        "station_bilty_id": target["station_bilty_id"],
        "bilty_id": target["bilty_id"],
        "gr_no": target["gr_no"],
        "challan_no": target.get("challan_no"),
        "station": target.get("station"),
        "pvt_marks": target.get("pvt_marks"),
        "filled_bilty_parties": filled,
        "link_type": link_type if link_type in ("DIRECT", "ADVANCE", "SUGGESTED") else "DIRECT",
        "remarks": remarks,
        "is_active": True,
        "linked_by": linked_by or None,
        "linked_at": now,
    }
    res = sb.table("invoice_bilty_links").insert(link).execute()

    # keep invoice_master.gr_no / challan_no filled (first link) so old filters keep working
    hdr = {}
    if _blank(invoice.get("gr_no")):
        hdr["gr_no"] = target["gr_no"]
    if _blank(invoice.get("challan_no")) and target.get("challan_no"):
        hdr["challan_no"] = target["challan_no"]
    if target["bilty_id"] and not invoice.get("bilty_id"):
        hdr["bilty_id"] = target["bilty_id"]
    if hdr:
        hdr["updated_at"] = now
        sb.table("invoice_master").update(hdr).eq("id", invoice["id"]).execute()

    return {**(res.data[0] if res.data else link), "bilty_parties_filled": filled}


def link_invoice_to_bilty(invoice_id: str, body: dict) -> dict:
    """
    body: station_bilty_id | bilty_id | gr_no (+ source, challan_no)
          linked_by, fill_bilty_parties (default true), force (default false),
          link_type (DIRECT|ADVANCE|SUGGESTED), remarks
    """
    try:
        sb = get_supabase()
        inv = sb.table("invoice_master").select(INV_COLS + ", bilty_id, is_active").eq("id", invoice_id).limit(1).execute().data
        if not inv or not inv[0].get("is_active"):
            return _err("Invoice not found", 404)
        inv = inv[0]
        if inv.get("status") == "CANCELLED":
            return _err("Cannot link a cancelled bill", 400)
        target, err = check_link(sb, invoice_id, body, bool(body.get("force")))
        if err:
            return err
        link_type = body.get("link_type") or ("ADVANCE" if inv.get("is_advance") else "DIRECT")
        link = apply_link(sb, inv, target, body.get("linked_by"), body.get("fill_bilty_parties", True), link_type, body.get("remarks"))
        return {"status": "success", "message": f"{inv['invoice_no']} linked to bilty {target['gr_no']}", "data": link}
    except Exception as e:
        return _err(str(e), 500)


def unlink_invoice_bilty(invoice_id: str, link_id: str, unlinked_by: Optional[str] = None,
                         reason: Optional[str] = None, sb=None) -> dict:
    try:
        sb = sb or get_supabase()
        l = sb.table("invoice_bilty_links").select(LINK_COLS).eq("id", link_id).eq("invoice_id", invoice_id).limit(1).execute().data
        if not l:
            return _err("Link not found", 404)
        l = l[0]
        if not l["is_active"]:
            return _err("Link is already removed", 400)
        now = _now()
        sb.table("invoice_bilty_links").update({
            "is_active": False, "link_status": "UNLINKED",
            "unlinked_at": now, "unlinked_by": unlinked_by or None, "unlink_reason": reason,
        }).eq("id", link_id).execute()

        cleared = _clear_filled_parties(sb, invoice_id, l, now)

        # re-point invoice_master.gr_no / challan_no to a remaining link, or clear
        rest = _active_links(sb, invoice_ids=[invoice_id])
        rest.sort(key=lambda x: x["linked_at"])
        sb.table("invoice_master").update({
            "gr_no": rest[0]["gr_no"] if rest else "",
            "challan_no": (rest[0]["challan_no"] or "") if rest else "",
            "bilty_id": next((r["bilty_id"] for r in rest if r.get("bilty_id")), None),
            "updated_at": now,
        }).eq("id", invoice_id).execute()

        return {"status": "success", "message": f"Bill unlinked from bilty {l['gr_no']}",
                "data": {"link_id": link_id, "gr_no": l["gr_no"], "bilty_parties_cleared": cleared}}
    except Exception as e:
        return _err(str(e), 500)


def _clear_filled_parties(sb, invoice_id: str, l: dict, now: str) -> bool:
    """Clear consignor/consignee the link filled on a manual bilty, if no other bill is on it."""
    cleared = False
    if l["filled_bilty_parties"] and l.get("station_bilty_id"):
            inv = sb.table("invoice_master").select("seller_name, buyer_name").eq("id", invoice_id).limit(1).execute().data
            s = sb.table("station_bilty_summary").select("consignor, consignee").eq("id", l["station_bilty_id"]).limit(1).execute().data
            still_linked = _active_links(sb, sbs_ids=[l["station_bilty_id"]])
            if inv and s and not still_linked:
                inv, s = inv[0], s[0]
                upd = {}
                if (s.get("consignor") or "").strip() == (inv.get("seller_name") or "").strip():
                    upd["consignor"] = None
                if (s.get("consignee") or "").strip() == (inv.get("buyer_name") or "").strip():
                    upd["consignee"] = None
                if upd:
                    upd["updated_at"] = now
                    sb.table("station_bilty_summary").update(upd).eq("id", l["station_bilty_id"]).execute()
                    cleared = True
    return cleared


def move_invoice_bilty(invoice_id: str, link_id: str, body: dict) -> dict:
    """
    Move a bill from one bilty to another — the old bilty got lost or cancelled but the bill
    (GST invoice) stays valid and is reprinted on a new bilty.

    body: new bilty — station_bilty_id | bilty_id | gr_no (+ source, challan_no)
          moved_by, reason (e.g. "bilty 9158 lost"), force (new bilty already has another bill),
          fill_bilty_parties (default true, on the new bilty),
          clear_old_bilty_parties (default false: the old bilty keeps its consignor/consignee as record)

    The old link is kept with link_status = MOVED → old bilty shows BILL_CANCELLED.
    """
    try:
        sb = get_supabase()
        inv = sb.table("invoice_master").select(INV_COLS + ", bilty_id, is_active").eq("id", invoice_id).limit(1).execute().data
        if not inv or not inv[0].get("is_active"):
            return _err("Invoice not found", 404)
        inv = inv[0]
        if inv.get("status") == "CANCELLED":
            return _err("Cannot move a cancelled bill", 400)

        old = sb.table("invoice_bilty_links").select(LINK_COLS).eq("id", link_id).eq("invoice_id", invoice_id).limit(1).execute().data
        if not old:
            return _err("Link not found", 404)
        old = old[0]
        if not old["is_active"]:
            return _err(f"This bill is no longer on bilty {old['gr_no']}", 400)

        target, err = check_link(sb, invoice_id, body, bool(body.get("force")))
        if err:
            return err
        if (target["station_bilty_id"] and target["station_bilty_id"] == old.get("station_bilty_id")) or \
           (target["bilty_id"] and target["bilty_id"] == old.get("bilty_id")):
            return _err("The new bilty is the same as the old one", 400)

        by = body.get("moved_by") or body.get("linked_by")
        reason = (body.get("reason") or "").strip() or f"moved to bilty {target['gr_no']}"
        new = apply_link(sb, inv, target, by, body.get("fill_bilty_parties", True),
                         old.get("link_type") or "DIRECT",
                         body.get("remarks") or f"moved from bilty {old['gr_no']}: {reason}")

        now = _now()
        sb.table("invoice_bilty_links").update({
            "is_active": False, "link_status": "MOVED", "moved_to_link_id": new.get("id"),
            "unlinked_at": now, "unlinked_by": by or None, "unlink_reason": reason,
        }).eq("id", link_id).execute()
        if new.get("id"):
            sb.table("invoice_bilty_links").update({"moved_from_link_id": link_id}).eq("id", new["id"]).execute()

        cleared = _clear_filled_parties(sb, invoice_id, old, now) if body.get("clear_old_bilty_parties") else False

        # the reprinted bill should carry the new GR / challan
        hdr = {"gr_no": target["gr_no"], "updated_at": now}
        if target.get("challan_no"):
            hdr["challan_no"] = target["challan_no"]
        elif old.get("challan_no") and (inv.get("challan_no") or "") == old["challan_no"]:
            hdr["challan_no"] = ""
        if target["bilty_id"]:
            hdr["bilty_id"] = target["bilty_id"]
        elif old.get("bilty_id") and inv.get("bilty_id") == old["bilty_id"]:
            hdr["bilty_id"] = None
        sb.table("invoice_master").update(hdr).eq("id", invoice_id).execute()

        return {
            "status": "success",
            "message": f"{inv['invoice_no']} moved from bilty {old['gr_no']} to bilty {target['gr_no']}",
            "data": {
                "old_link_id": link_id, "old_gr_no": old["gr_no"], "old_challan_no": old.get("challan_no"),
                "new_link": {**new, "moved_from_link_id": link_id},
                "old_bilty_parties_cleared": cleared,
            },
        }
    except Exception as e:
        return _err(str(e), 500)


def unlink_all_for_invoice(sb, invoice_id: str, by: Optional[str], reason: str) -> int:
    """Used when a bill is cancelled or deleted."""
    n = 0
    for l in _active_links(sb, invoice_ids=[invoice_id]):
        r = unlink_invoice_bilty(invoice_id, l["id"], by, reason, sb=sb)
        n += r.get("status") == "success"
    return n


def protect_link_fields(sb, invoice_id: str, body: dict) -> None:
    """
    The edit form sends gr_no / challan_no / bilty_id from the Transport card (often blank).
    If the bill has active links, don't let a blank value wipe what the link filled.
    """
    keys = [k for k in ("gr_no", "challan_no", "bilty_id") if k in body and _blank(body.get(k))]
    if keys and _active_links(sb, invoice_ids=[invoice_id]):
        for k in keys:
            body.pop(k, None)


def get_invoice_links(sb, invoice_id: str) -> list[dict]:
    return _active_links(sb, invoice_ids=[invoice_id])


def get_invoice_bilty_history(invoice_id: str) -> dict:
    """Timeline of a bill: created (advance?), each link / unlink, cancelled."""
    try:
        sb = get_supabase()
        inv = (sb.table("invoice_master")
               .select(INV_COLS + ", cancelled_at, cancelled_by, cancel_reason, created_by")
               .eq("id", invoice_id).limit(1).execute().data)
        if not inv:
            return _err("Invoice not found", 404)
        inv = inv[0]
        links = (sb.table("invoice_bilty_links").select(LINK_COLS).eq("invoice_id", invoice_id)
                 .order("linked_at").execute().data or [])

        users = {}
        uids = {inv.get("created_by"), inv.get("cancelled_by")} | {l.get("linked_by") for l in links} | {l.get("unlinked_by") for l in links}
        uids = {u for u in uids if u}
        if uids:
            try:
                for u in _fetch_in(sb, "users", "id, name, username", "id", uids):
                    users[u["id"]] = u.get("name") or u.get("username")
            except Exception:
                pass

        events = [{
            "at": inv["created_at"], "event": "CREATED_ADVANCE" if inv.get("is_advance") else "CREATED",
            "by": users.get(inv.get("created_by")), "detail": f"{inv['invoice_no']} · {inv.get('seller_name')} → {inv.get('buyer_name')} · ₹{inv.get('total_amount')}",
        }]
        for l in links:
            where = f"bilty {l['gr_no']}" + (f" · challan {l['challan_no']}" if l.get("challan_no") else "") + (f" · {l['station']}" if l.get("station") else "")
            events.append({"at": l["linked_at"], "event": "LINKED", "by": users.get(l.get("linked_by")),
                           "detail": where + (" · consignor/consignee filled on bilty" if l["filled_bilty_parties"] else ""),
                           "link_id": l["id"]})
            if l.get("unlinked_at"):
                moved = l.get("link_status") == "MOVED"
                to = next((x for x in links if x["id"] == l.get("moved_to_link_id")), None)
                events.append({"at": l["unlinked_at"], "event": "MOVED" if moved else "UNLINKED",
                               "by": users.get(l.get("unlinked_by")),
                               "detail": where + (f" → bilty {to['gr_no']}" if moved and to else "")
                                         + (" (bill cancelled on old bilty)" if moved else "")
                                         + (f" · {l['unlink_reason']}" if l.get("unlink_reason") else ""),
                               "link_id": l["id"]})
        if inv.get("cancelled_at"):
            events.append({"at": inv["cancelled_at"], "event": "CANCELLED", "by": users.get(inv.get("cancelled_by")),
                           "detail": inv.get("cancel_reason") or ""})
        events.sort(key=lambda e: e["at"] or "")
        return {
            "status": "success",
            "data": {
                "invoice": _invoice_brief(inv),
                "active_links": [l for l in links if l["is_active"]],
                "moved_links": [l for l in links if l.get("link_status") == "MOVED"],
                "all_links": links,
                "timeline": events,
            },
        }
    except Exception as e:
        return _err(str(e), 500)


# ══════════════════════════════════════════════════════════════════════════════
# PUBLIC: downloaded flag
# ══════════════════════════════════════════════════════════════════════════════

def mark_invoice_downloaded(invoice_id: str, body: dict) -> dict:
    """
    Mark the bill as downloaded (PDF downloaded / printed) on its bilty link(s).
    body: link_id (optional — default: every ACTIVE link of the bill),
          downloaded_by (user uuid), is_downloaded (default true; false = reset)
    Each true call adds 1 to download_count.
    """
    try:
        sb = get_supabase()
        flag = body.get("is_downloaded", True) is not False
        q = sb.table("invoice_bilty_links").select(LINK_COLS).eq("invoice_id", invoice_id)
        q = q.eq("id", body["link_id"]) if body.get("link_id") else q.eq("is_active", True)
        links = q.execute().data or []
        if not links:
            return _err("No bilty link found for this bill" if not body.get("link_id") else "Link not found", 404)
        now, by, out = _now(), body.get("downloaded_by") or None, []
        for l in links:
            if flag:
                upd = {"is_downloaded": True, "last_downloaded_at": now, "last_downloaded_by": by,
                       "download_count": (l.get("download_count") or 0) + 1}
                if not l.get("first_downloaded_at"):
                    upd["first_downloaded_at"] = now
            else:
                upd = {"is_downloaded": False}
            res = sb.table("invoice_bilty_links").update(upd).eq("id", l["id"]).execute()
            out.append(res.data[0] if res.data else {**l, **upd})
        return {"status": "success",
                "message": f"{len(out)} link(s) marked {'downloaded' if flag else 'not downloaded'}",
                "data": out}
    except Exception as e:
        return _err(str(e), 500)
