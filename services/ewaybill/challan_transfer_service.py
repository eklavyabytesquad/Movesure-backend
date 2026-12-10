"""
Challan-wise transfer of SS MOVESECURE e-way bills to S S TRANSPORT CORPORATION.

Given a challan no, finds every bilty loaded on it (transit_details) that belongs to
SS MOVESECURE LOGISTICS PVT LTD (bilty.company_id), skips cancelled bilties, collects
their e-way bill numbers and updates the transporter of each to S S Transport.
"""
import re
from concurrent.futures import ThreadPoolExecutor

from services.supabase_client import get_supabase
from services.ewaybill.transporter_update_with_pdf_service import update_transporter_and_get_pdf

SS_MOVESECURE_GSTIN = "09ABUCS5202J1ZV"
SS_TRANSPORT_GSTIN = "09COVPS5556J1ZT"
SS_TRANSPORT_NAME = "S S TRANSPORT CORPORATION"


def _ewb_numbers(raw: str | None) -> list[str]:
    """'4518-0331-0212, 4418 0331 2710' -> ['451803310212', '441803312710']"""
    return re.findall(r"\d{12}", re.sub(r"[\s\-]", "", raw or ""))


def find_challan_ss_movesecure_ewbs(challan_no: str) -> dict:
    sb = get_supabase()
    comp = (sb.table("companies").select("id").eq("gst_number", SS_MOVESECURE_GSTIN).limit(1).execute().data or [None])[0]
    if not comp:
        return {"status": "error", "message": f"Company {SS_MOVESECURE_GSTIN} not found", "status_code": 404}

    grs = [t["gr_no"] for t in sb.table("transit_details").select("gr_no").eq("challan_no", challan_no).execute().data or []]
    if not grs:
        return {"status": "error", "message": f"No bilties found on challan {challan_no}", "status_code": 404}

    rows = []
    for i in range(0, len(grs), 150):
        rows += (sb.table("bilty").select("gr_no, consignor_name, consignee_name, e_way_bill")
                 .in_("gr_no", grs[i:i + 150]).eq("company_id", comp["id"])
                 .eq("is_active", True).is_("deleted_at", "null").execute().data or [])

    items, no_ewb, cancelled, seen = [], [], [], set()
    for r in sorted(rows, key=lambda x: x["gr_no"]):
        if "CANCEL" in f"{r.get('consignor_name') or ''} {r.get('consignee_name') or ''}".upper():
            cancelled.append(r["gr_no"])
            continue
        ewbs = [e for e in _ewb_numbers(r.get("e_way_bill")) if e not in seen]
        if not ewbs:
            no_ewb.append(r["gr_no"])
        for e in ewbs:
            seen.add(e)
            items.append({"gr_no": r["gr_no"], "consignee": r.get("consignee_name"), "eway_bill_number": e})

    return {
        "status": "success",
        "challan_no": challan_no,
        "total_bilties_on_challan": len(grs),
        "ss_movesecure_bilties": len(rows),
        "items": items,
        "bilties_without_ewb": no_ewb,
        "cancelled_bilties_skipped": cancelled,
    }


def _transfer_one(item: dict, from_gstin: str) -> dict:
    try:
        r = update_transporter_and_get_pdf(user_gstin=from_gstin, eway_bill_number=item["eway_bill_number"],
                                           transporter_id=SS_TRANSPORT_GSTIN, transporter_name=SS_TRANSPORT_NAME)
    except Exception as e:  # never let one EWB break the batch
        r = {"status": "error", "message": str(e)}
    data = r.get("data") if isinstance(r.get("data"), dict) else {}
    return {**item, "status": r.get("status"), "message": r.get("message") or r.get("error"),
            "pdf_url": data.get("pdf_url") or r.get("pdf_url")}


def transfer_challan_ewbs_to_ss_transport(challan_no: str, from_gstin: str = SS_MOVESECURE_GSTIN,
                                          dry_run: bool = False) -> dict:
    challan_no = str(challan_no or "").strip()
    if not challan_no:
        return {"status": "error", "message": "challan_no is required", "status_code": 400}
    if challan_no.isdigit():
        challan_no = challan_no.zfill(4)  # "420" -> "0420"

    found = find_challan_ss_movesecure_ewbs(challan_no)
    if found.get("status") != "success":
        return found
    base = {k: v for k, v in found.items() if k != "items"}
    base.update({"from_gstin": from_gstin, "to_gstin": SS_TRANSPORT_GSTIN, "to_name": SS_TRANSPORT_NAME,
                 "eway_bills_found": len(found["items"])})

    if not found["items"]:
        return {**base, "status": "success", "message": "No SS Movesecure e-way bills on this challan", "results": []}
    if dry_run:
        return {**base, "status": "success", "dry_run": True,
                "message": f"{len(found['items'])} e-way bills would be transferred", "results": found["items"]}

    with ThreadPoolExecutor(max_workers=5) as ex:
        results = list(ex.map(lambda it: _transfer_one(it, from_gstin), found["items"]))

    ok = [r for r in results if r.get("status") == "success"]
    failed = [r for r in results if r.get("status") != "success"]
    return {
        **base,
        "status": "success" if not failed else ("partial" if ok else "error"),
        "message": f"{len(ok)}/{len(results)} e-way bills transferred to {SS_TRANSPORT_NAME}",
        "transferred": len(ok),
        "failed": len(failed),
        "results": results,
        "status_code": 200 if ok or not results else 400,
    }
