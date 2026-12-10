"""
Party Freight Bill Service
==========================
Builds a freight bill for one consignor (e.g. LINK LOCKS PVT. LTD., GSTIN 09AAACL5727E1ZL)
issued by one of our companies (default: SS MOVESECURE LOGISTICS PVT LTD, 09ABUCS5202J1ZV).

Freight rule (all configurable per call):
    charged_weight = max(actual_weight, min_weight)          # default min 20 kg
    freight        = charged_weight * rate_per_kg            # default Rs 5 / kg
    amount         = freight + bilty_charge                  # default Rs 50 / bilty
    subtotal       = sum(amount)
    pickup_labour  = total_actual_weight * pickup_labour_rate  # default Rs 0.15 / kg, deducted
    grand_total    = subtotal - pickup_labour

Source: active, non-deleted rows of the `bilty` table for that consignor GSTIN (or name),
booked under the issuing company, optionally within [from_date, to_date] (bilty_date).
Cancelled bilties (consignor/consignee text contains "CANCEL") are skipped.
"""
from __future__ import annotations

import io
import os
from datetime import date, datetime, timedelta, timezone

from reportlab.lib import colors
from reportlab.lib.enums import TA_RIGHT
from reportlab.lib.pagesizes import A4, landscape
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.platypus import Image, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

from services.supabase_client import get_supabase

DEFAULT_COMPANY_GSTIN = "09ABUCS5202J1ZV"   # SS MOVESECURE LOGISTICS PVT LTD
DEFAULT_RATE_PER_KG = 5.0
DEFAULT_MIN_WEIGHT = 20.0
DEFAULT_BILTY_CHARGE = 50.0
DEFAULT_PICKUP_LABOUR_RATE = 0.15   # Rs per kg of total actual weight, deducted at the end

_BASE = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_LOGO = os.path.join(_BASE, "assets", "ss-movesecure-logo-transparent.png")
_IST = timedelta(hours=5, minutes=30)

BLUE = colors.HexColor("#161A8A")
ORANGE = colors.HexColor("#F26522")
LIGHT = colors.HexColor("#EEF0FA")
GRID = colors.HexColor("#C5C9E0")
GREY = colors.HexColor("#555555")


# ── helpers ──────────────────────────────────────────────────────────────────
def _f(v) -> float:
    try:
        return float(v or 0)
    except (TypeError, ValueError):
        return 0.0


def _inr(x: float, decimals: int = 2) -> str:
    neg = x < 0
    s = f"{abs(x):.{decimals}f}"
    whole, _, frac = s.partition(".")
    if len(whole) > 3:
        head, tail = whole[:-3], whole[-3:]
        parts = []
        while len(head) > 2:
            parts.insert(0, head[-2:])
            head = head[:-2]
        if head:
            parts.insert(0, head)
        whole = ",".join(parts) + "," + tail
    return ("-" if neg else "") + whole + (("." + frac) if frac else "")


_ONES = ["", "One", "Two", "Three", "Four", "Five", "Six", "Seven", "Eight", "Nine", "Ten", "Eleven",
         "Twelve", "Thirteen", "Fourteen", "Fifteen", "Sixteen", "Seventeen", "Eighteen", "Nineteen"]
_TENS = ["", "", "Twenty", "Thirty", "Forty", "Fifty", "Sixty", "Seventy", "Eighty", "Ninety"]


def _two(n: int) -> str:
    return _ONES[n] if n < 20 else (_TENS[n // 10] + (" " + _ONES[n % 10] if n % 10 else ""))


def _three(n: int) -> str:
    h, r = divmod(n, 100)
    return ((_ONES[h] + " Hundred" + (" " if r else "")) if h else "") + (_two(r) if r else "")


def amount_in_words(x: float) -> str:
    n = int(round(x))
    if n == 0:
        return "Rupees Zero Only"
    out = []
    for div, name in ((10 ** 7, "Crore"), (10 ** 5, "Lakh"), (1000, "Thousand")):
        q, n = divmod(n, div)
        if q:
            out.append(f"{_three(q) if q < 1000 else amount_in_words(q)[7:-5]} {name}")
    if n:
        out.append(_three(n))
    return "Rupees " + " ".join(out) + " Only"


def _ist_date(ts: str | None) -> str:
    if not ts:
        return ""
    try:
        return (datetime.fromisoformat(ts) + _IST).date().isoformat()
    except ValueError:
        return ts[:10]


def _fmt_date(d: str | None) -> str:
    try:
        return date.fromisoformat((d or "")[:10]).strftime("%d/%m/%Y")
    except ValueError:
        return d or ""


# ── data ─────────────────────────────────────────────────────────────────────
def build_party_freight_bill(
    consignor_gst: str | None = None,
    consignor_name: str | None = None,
    from_date: str | None = None,
    to_date: str | None = None,
    company_gstin: str = DEFAULT_COMPANY_GSTIN,
    rate_per_kg: float = DEFAULT_RATE_PER_KG,
    min_weight: float = DEFAULT_MIN_WEIGHT,
    bilty_charge: float = DEFAULT_BILTY_CHARGE,
    bill_no: str | None = None,
    pickup_labour_rate: float = DEFAULT_PICKUP_LABOUR_RATE,
) -> dict:
    if not consignor_gst and not consignor_name:
        return {"status": "error", "message": "consignor_gst or consignor_name is required", "status_code": 400}
    if rate_per_kg < 0 or min_weight < 0 or bilty_charge < 0 or pickup_labour_rate < 0:
        return {"status": "error", "message": "rate_per_kg, min_weight, bilty_charge and pickup_labour_rate must be >= 0", "status_code": 400}

    sb = get_supabase()
    comp = (sb.table("companies").select("*").eq("gst_number", company_gstin.strip().upper()).limit(1).execute().data or [None])[0]
    if not comp:
        return {"status": "error", "message": f"No company with GSTIN {company_gstin}", "status_code": 404}

    cols = ("id, gr_no, bilty_date, consignor_name, consignor_gst, consignee_name, to_city_id, no_of_pkg, wt, "
            "payment_mode, invoice_no, invoice_value, e_way_bill, contain, pvt_marks, transport_name, pdf_bucket, bilty_image, remark, bill_book_id")
    rows, start = [], 0
    while True:
        q = (sb.table("bilty").select(cols).eq("is_active", True).is_("deleted_at", "null")
             .eq("company_id", comp["id"]))
        q = q.eq("consignor_gst", consignor_gst.strip().upper()) if consignor_gst else q.ilike("consignor_name", f"%{consignor_name.strip()}%")
        if from_date:
            q = q.gte("bilty_date", from_date)
        if to_date:
            q = q.lte("bilty_date", to_date)
        part = q.order("bilty_date").order("gr_no").range(start, start + 999).execute().data or []
        rows += part
        if len(part) < 1000:
            break
        start += 1000

    skipped = [r["gr_no"] for r in rows
               if "CANCEL" in f"{r.get('consignor_name') or ''} {r.get('consignee_name') or ''}".upper()]
    rows = [r for r in rows if r["gr_no"] not in skipped]

    # Only the issuing company's own series: GR number must start with its bill book's prefix
    # (e.g. SS Movesecure = "B"). Catches bilties of another company's series (e.g. SS Transport
    # "A" GRs) that were mis-tagged with this company / bill book.
    books = {b["id"]: (b.get("prefix") or "").strip().upper()
             for b in sb.table("bill_books").select("id, prefix").eq("company_id", comp["id"]).execute().data or []}
    company_prefixes = {p for p in books.values() if p}
    def _own_series(r: dict) -> bool:
        gr = (r.get("gr_no") or "").upper()
        pref = books.get(r.get("bill_book_id"))
        if pref:
            return gr.startswith(pref)
        return not company_prefixes or any(gr.startswith(p) for p in company_prefixes)
    other_series = [r["gr_no"] for r in rows if not _own_series(r)]
    rows = [r for r in rows if r["gr_no"] not in other_series]
    if not rows:
        return {"status": "error", "message": "No bilties found for this consignor / period", "status_code": 404,
                "skipped_cancelled": skipped, "skipped_other_series": other_series}

    city_ids = list({r["to_city_id"] for r in rows if r.get("to_city_id")})
    cities = {}
    for i in range(0, len(city_ids), 100):
        for c in sb.table("cities").select("id, city_name, city_code").in_("id", city_ids[i:i + 100]).execute().data or []:
            cities[c["id"]] = c

    # dispatch: GR -> challan (transit_details) -> challan_details.dispatch_date / truck
    grs = [r["gr_no"] for r in rows]
    gr_challan = {}
    for i in range(0, len(grs), 150):
        for t in sb.table("transit_details").select("gr_no, challan_no").in_("gr_no", grs[i:i + 150]).execute().data or []:
            gr_challan[t["gr_no"]] = t["challan_no"]
    ch_nos = list(set(gr_challan.values()))
    challans = {}
    for i in range(0, len(ch_nos), 150):
        for c in (sb.table("challan_details").select("challan_no, dispatch_date, is_dispatched, truck_id")
                  .in_("challan_no", ch_nos[i:i + 150]).execute().data or []):
            challans[c["challan_no"]] = c
    truck_ids = list({c["truck_id"] for c in challans.values() if c.get("truck_id")})
    trucks = {}
    if truck_ids:
        for t in sb.table("trucks").select("id, truck_number").in_("id", truck_ids).execute().data or []:
            trucks[t["id"]] = t["truck_number"]

    # crossing proof: bilty_wise_kaat.pohonch_no / bilty_number (transport's bilty no) / crossing_challan_no
    kaat = {}
    for i in range(0, len(grs), 150):
        for k in (sb.table("bilty_wise_kaat").select("gr_no, pohonch_no, bilty_number, crossing_challan_no")
                  .in_("gr_no", grs[i:i + 150]).execute().data or []):
            kaat[k["gr_no"]] = k

    def _crossing_proof(k: dict) -> str:
        parts = []
        if (k.get("pohonch_no") or "").strip():
            parts.append(k["pohonch_no"].strip())
        if (k.get("bilty_number") or "").strip():
            parts.append(f"Bilty {k['bilty_number'].strip()}")
        if (k.get("crossing_challan_no") or "").strip():
            parts.append(f"CC {k['crossing_challan_no'].strip()}")
        return " / ".join(parts)

    items, t_pkg, t_wt, t_cwt, t_frt, t_bc = [], 0, 0.0, 0.0, 0.0, 0.0
    for idx, r in enumerate(rows, 1):
        wt = _f(r.get("wt"))
        cwt = max(wt, min_weight)
        freight = round(cwt * rate_per_kg, 2)
        amount = round(freight + bilty_charge, 2)
        c = cities.get(r.get("to_city_id")) or {}
        ch = challans.get(gr_challan.get(r["gr_no"], ""), {})
        items.append({
            "s_no": idx, "gr_no": r["gr_no"], "bilty_date": r["bilty_date"],
            "consignee": r.get("consignee_name") or "", "destination": c.get("city_name") or "",
            "destination_code": c.get("city_code") or "", "packages": int(r.get("no_of_pkg") or 0),
            "actual_weight": wt, "charged_weight": cwt, "freight": freight, "bilty_charge": bilty_charge,
            "amount": amount, "invoice_no": r.get("invoice_no") or "", "e_way_bill": r.get("e_way_bill") or "",
            "payment_mode": r.get("payment_mode") or "",
            "transport_name": r.get("transport_name") or "",
            "bilty_pdf_url": r.get("pdf_bucket") or "",
            "crossing_proof": _crossing_proof(kaat.get(r["gr_no"], {})),
            "crossing_bilty_url": r.get("bilty_image") or "",
            "remark": (r.get("remark") or "").strip(),
            "challan_no": gr_challan.get(r["gr_no"], ""),
            "dispatch_date": _ist_date(ch.get("dispatch_date")) if ch.get("is_dispatched") else "",
            "truck_no": trucks.get(ch.get("truck_id"), "") if ch.get("is_dispatched") else "",
        })
        t_pkg += items[-1]["packages"]; t_wt += wt; t_cwt += cwt; t_frt += freight; t_bc += bilty_charge

    subtotal = round(t_frt + t_bc, 2)
    pickup_labour = round(t_wt * pickup_labour_rate, 2)
    total = round(subtotal - pickup_labour, 2)
    first, last = rows[0]["bilty_date"], rows[-1]["bilty_date"]
    party = rows[0]
    today = (datetime.now(timezone.utc) + _IST).date()
    return {
        "status": "success",
        "bill": {
            "bill_no": bill_no or f"{comp.get('short_code') or 'BILL'}/{(party.get('consignor_gst') or 'PARTY')[2:7]}/{today:%y%m%d}",
            "bill_date": today.isoformat(),
            "period_from": from_date or first, "period_to": to_date or last,
            "company": {k: comp.get(k) for k in ("company_name", "gst_number", "pan", "address", "city", "state",
                                                 "pincode", "mobile_number", "alternate_number", "email", "website",
                                                 "bank_account_number", "bank_ifsc_code")},
            "party": {"name": party.get("consignor_name"), "gstin": party.get("consignor_gst")},
            "rule": {"rate_per_kg": rate_per_kg, "min_weight": min_weight, "bilty_charge": bilty_charge,
                     "pickup_labour_rate": pickup_labour_rate,
                     "formula": "max(weight, min_weight) x rate_per_kg + bilty_charge; grand total = subtotal - total_weight x pickup_labour_rate"},
            "totals": {"bilties": len(items), "packages": t_pkg, "actual_weight": round(t_wt, 2),
                       "charged_weight": round(t_cwt, 2), "freight": round(t_frt, 2),
                       "bilty_charges": round(t_bc, 2), "subtotal": subtotal,
                       "pickup_labour": pickup_labour, "grand_total": total, "total_amount": total,
                       "amount_in_words": amount_in_words(total)},
            "skipped_cancelled": skipped,
            "skipped_other_series": other_series,
            "items": items,
        },
    }


# ── PDF ──────────────────────────────────────────────────────────────────────
def _bill_to_box(party: dict, lbl, val, title: str = "BILL TO") -> Table:
    box = Table([[Paragraph(title, lbl)],
                 [Paragraph(f"<b>{party.get('name') or ''}</b><br/>GSTIN: {party.get('gstin') or ''}", val)]],
                colWidths=[277 * mm])
    box.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, -1), LIGHT), ("BOX", (0, 0), (-1, -1), 0.5, GRID),
                             ("TOPPADDING", (0, 0), (-1, -1), 4), ("BOTTOMPADDING", (0, 0), (-1, -1), 5)]))
    return box


def render_party_freight_bill_pdf(bill: dict) -> bytes:
    comp, party, T, rule = bill["company"], bill["party"], bill["totals"], bill["rule"]
    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=landscape(A4), leftMargin=10 * mm, rightMargin=10 * mm,
                            topMargin=9 * mm, bottomMargin=12 * mm,
                            title=f"Freight Bill {bill['bill_no']}", author=comp.get("company_name") or "")
    st = lambda name, **kw: ParagraphStyle(name, fontName=kw.pop("font", "Helvetica"), **kw)
    h_co = st("co", font="Helvetica-Bold", fontSize=17, leading=20, textColor=BLUE)
    small = st("sm", fontSize=8, leading=10, textColor=GREY)
    lbl = st("lbl", font="Helvetica-Bold", fontSize=8.5, leading=11, textColor=BLUE)
    val = st("val", fontSize=9, leading=11.5)
    cell = st("cell", fontSize=7.4, leading=8.8)
    right = st("r", fontSize=9, leading=12, alignment=TA_RIGHT)

    co_name = (comp.get("company_name") or "").replace("LOGSITICS", "LOGISTICS")
    addr = ", ".join(x for x in [comp.get("address"), comp.get("state"), comp.get("pincode")] if x)
    contact = "  |  ".join(x for x in [comp.get("mobile_number"), comp.get("alternate_number"), comp.get("email"),
                                         (comp.get("website") or "").replace("https://", "").rstrip("/")] if x)
    left = [Paragraph(co_name, h_co), Paragraph(addr, small), Paragraph(contact, small),
            Paragraph(f"GSTIN: <b>{comp.get('gst_number') or ''}</b>" + (f"  |  PAN: {comp['pan']}" if comp.get("pan") else ""), small)]
    logo = Image(_LOGO, width=26 * mm, height=26 * mm, kind="proportional") if os.path.exists(_LOGO) else ""
    title = [Paragraph("<b>FREIGHT BILL</b>", st("t", font="Helvetica-Bold", fontSize=15, leading=18, textColor=ORANGE, alignment=TA_RIGHT)),
             Paragraph(f"Bill No: <b>{bill['bill_no']}</b>", right),
             Paragraph(f"Bill Date: <b>{_fmt_date(bill['bill_date'])}</b>", right),
             Paragraph(f"Period: {_fmt_date(bill['period_from'])} to {_fmt_date(bill['period_to'])}", right)]
    head = Table([[logo, left, title]], colWidths=[30 * mm, 150 * mm, 97 * mm])
    head.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "MIDDLE"), ("LINEBELOW", (0, 0), (-1, 0), 1.6, ORANGE),
                              ("BOTTOMPADDING", (0, 0), (-1, -1), 6)]))

    billto = _bill_to_box(party, lbl, val)

    hdr = ["S.No", "GR No", "Invoice No", "Date", "Consignee", "Destination", "Pkgs", "Actual\nWt (kg)",
           "Charged\nWt (kg)", "Freight\n(Rs)", "Bilty\nChrg (Rs)", "Amount\n(Rs)", "E-Way Bill"]
    data = [hdr]
    for it in bill["items"]:
        data.append([it["s_no"], it["gr_no"], Paragraph(str(it["invoice_no"]), cell), _fmt_date(it["bilty_date"]),
                     Paragraph(it["consignee"], cell), Paragraph(it["destination"], cell), it["packages"],
                     f"{it['actual_weight']:g}", f"{it['charged_weight']:g}", _inr(it["freight"]),
                     _inr(it["bilty_charge"]), _inr(it["amount"]), Paragraph(str(it["e_way_bill"]), cell)])
    data.append(["", "TOTAL", "", "", f"{T['bilties']} bilties", "", T["packages"], f"{T['actual_weight']:g}",
                 f"{T['charged_weight']:g}", _inr(T["freight"]), _inr(T["bilty_charges"]), _inr(T["total_amount"]), ""])
    widths = [10, 17, 22, 18, 48, 30, 11, 16, 17, 20, 18, 21, 29]
    tbl = Table(data, colWidths=[w * mm for w in widths], repeatRows=1)
    style = [("FONT", (0, 0), (-1, 0), "Helvetica-Bold", 7.4), ("BACKGROUND", (0, 0), (-1, 0), BLUE),
             ("TEXTCOLOR", (0, 0), (-1, 0), colors.white), ("FONT", (0, 1), (-1, -1), "Helvetica", 7.4),
             ("FONT", (0, -1), (-1, -1), "Helvetica-Bold", 8), ("BACKGROUND", (0, -1), (-1, -1), LIGHT),
             ("ALIGN", (6, 0), (11, -1), "RIGHT"), ("ALIGN", (0, 0), (0, -1), "CENTER"),
             ("VALIGN", (0, 0), (-1, -1), "MIDDLE"), ("GRID", (0, 0), (-1, -1), 0.35, GRID),
             ("TOPPADDING", (0, 0), (-1, -1), 2.2), ("BOTTOMPADDING", (0, 0), (-1, -1), 2.2)]
    for i in range(2, len(data) - 1, 2):
        style.append(("BACKGROUND", (0, i), (-1, i), colors.HexColor("#F8F9FD")))
    tbl.setStyle(TableStyle(style))

    summ = Table([["Total Freight", f"Rs {_inr(T['freight'])}"],
                  [f"Bilty Charges ({T['bilties']} x Rs {rule['bilty_charge']:g})", f"Rs {_inr(T['bilty_charges'])}"],
                  ["Total", f"Rs {_inr(T['subtotal'])}"],
                  [f"Less: Pick Up Labour Cost ({T['actual_weight']:g} kg x Rs {rule['pickup_labour_rate']:g})",
                   f"- Rs {_inr(T['pickup_labour'])}"],
                  ["GRAND TOTAL", f"Rs {_inr(T['grand_total'])}"]], colWidths=[72 * mm, 38 * mm])
    summ.setStyle(TableStyle([("FONT", (0, 0), (-1, -1), "Helvetica", 9), ("ALIGN", (1, 0), (1, -1), "RIGHT"),
                              ("FONT", (0, -1), (-1, -1), "Helvetica-Bold", 10.5), ("TEXTCOLOR", (0, -1), (-1, -1), colors.white),
                              ("BACKGROUND", (0, -1), (-1, -1), ORANGE), ("BOX", (0, 0), (-1, -1), 0.5, GRID),
                              ("LINEBELOW", (0, 0), (-1, -2), 0.3, GRID), ("FONT", (0, 2), (-1, 2), "Helvetica-Bold", 9),
                              ("TEXTCOLOR", (0, 3), (-1, 3), colors.HexColor("#B42318")), ("TOPPADDING", (0, 0), (-1, -1), 4),
                              ("BOTTOMPADDING", (0, 0), (-1, -1), 4)]))
    words = Paragraph(f"<b>Amount in words:</b> {T['amount_in_words']}", val)
    bank = ""
    if comp.get("bank_account_number"):
        bank = f"<br/><b>Bank:</b> A/c {comp['bank_account_number']}  IFSC {comp.get('bank_ifsc_code') or ''}"
    terms = Paragraph("Please verify the bill and raise any query within 7 days." + bank, small)
    sign = Paragraph(f"For <b>{co_name}</b><br/><br/><br/>Authorised Signatory", st("sg", fontSize=9, leading=12, alignment=TA_RIGHT))
    foot = Table([[[words, Spacer(1, 3 * mm), terms], summ], ["", sign]], colWidths=[167 * mm, 110 * mm])
    foot.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "TOP"), ("TOPPADDING", (0, 1), (-1, 1), 8)]))

    def _page(cv, d):
        cv.setFont("Helvetica", 7)
        cv.setFillColor(colors.grey)
        cv.drawString(10 * mm, 6 * mm, f"{co_name}  |  Freight Bill {bill['bill_no']}  |  {party.get('name') or ''}")
        cv.drawRightString(landscape(A4)[0] - 10 * mm, 6 * mm, f"Page {d.page}")

    doc.build([head, Spacer(1, 4 * mm), billto, Spacer(1, 4 * mm), tbl, Spacer(1, 5 * mm), foot],
              onFirstPage=_page, onLaterPages=_page)
    return buf.getvalue()


def generate_party_freight_bill_pdf(**kwargs) -> tuple[bytes | None, dict]:
    res = build_party_freight_bill(**kwargs)
    if res.get("status") != "success":
        return None, res
    return render_party_freight_bill_pdf(res["bill"]), res


TS_FONT = 8.0   # tracking-sheet table font size
TS_PAD = 1.4    # tracking-sheet row padding (top & bottom)


# ── Tracking sheet PDF (same bilties, with dispatch / transport / bilty-PDF QR) ──
def _qr_flowable(url: str, size_mm: float = 15):
    import qrcode
    qr = qrcode.QRCode(border=1, box_size=6, error_correction=qrcode.constants.ERROR_CORRECT_L)
    qr.add_data(url)
    qr.make(fit=True)
    img = qr.make_image(fill_color="#161A8A", back_color="white").convert("RGB")
    b = io.BytesIO()
    img.save(b, format="PNG")
    b.seek(0)
    return Image(b, width=size_mm * mm, height=size_mm * mm)


def render_party_tracking_sheet_pdf(bill: dict) -> bytes:
    comp, party, T = bill["company"], bill["party"], bill["totals"]
    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=landscape(A4), leftMargin=10 * mm, rightMargin=10 * mm,
                            topMargin=9 * mm, bottomMargin=12 * mm,
                            title=f"Tracking Sheet {party.get('name') or ''}", author=comp.get("company_name") or "")
    st = lambda name, **kw: ParagraphStyle(name, fontName=kw.pop("font", "Helvetica"), **kw)
    h_co = st("co", font="Helvetica-Bold", fontSize=17, leading=20, textColor=BLUE)
    small = st("sm", fontSize=8, leading=10, textColor=GREY)
    lbl = st("lbl", font="Helvetica-Bold", fontSize=8.5, leading=11, textColor=BLUE)
    val = st("val", fontSize=9, leading=11.5)
    cell = st("cell", fontSize=TS_FONT, leading=TS_FONT + 1.6)
    red = st("red", fontSize=TS_FONT, leading=TS_FONT + 1.6, textColor=colors.HexColor("#B42318"))
    tiny = st("tiny", fontSize=6, leading=7, textColor=GREY, alignment=1)
    right = st("r", fontSize=9, leading=12, alignment=TA_RIGHT)

    co_name = (comp.get("company_name") or "").replace("LOGSITICS", "LOGISTICS")
    addr = ", ".join(x for x in [comp.get("address"), comp.get("state"), comp.get("pincode")] if x)
    contact = "  |  ".join(x for x in [comp.get("mobile_number"), comp.get("alternate_number"), comp.get("email"),
                                         (comp.get("website") or "").replace("https://", "").rstrip("/")] if x)
    left = [Paragraph(co_name, h_co), Paragraph(addr, small), Paragraph(contact, small),
            Paragraph(f"GSTIN: <b>{comp.get('gst_number') or ''}</b>", small)]
    logo = Image(_LOGO, width=26 * mm, height=26 * mm, kind="proportional") if os.path.exists(_LOGO) else ""
    dispatched = sum(1 for it in bill["items"] if it.get("dispatch_date"))
    with_proof = sum(1 for it in bill["items"] if it.get("crossing_proof"))
    title = [Paragraph("<b>TRACKING SHEET</b>", st("t", font="Helvetica-Bold", fontSize=15, leading=18, textColor=ORANGE, alignment=TA_RIGHT)),
             Paragraph(f"Ref: <b>{bill['bill_no']}</b>", right),
             Paragraph(f"Date: <b>{_fmt_date(bill['bill_date'])}</b>", right),
             Paragraph(f"Period: {_fmt_date(bill['period_from'])} to {_fmt_date(bill['period_to'])}", right)]
    head = Table([[logo, left, title]], colWidths=[30 * mm, 150 * mm, 97 * mm])
    head.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "MIDDLE"), ("LINEBELOW", (0, 0), (-1, 0), 1.6, ORANGE),
                              ("BOTTOMPADDING", (0, 0), (-1, -1), 6)]))
    party_box = _bill_to_box(party, lbl, val, title="CONSIGNOR")

    stats = Table([["Bilties", "Packages", "Weight", "Dispatched", "Not yet dispatched", "Crossing proof"],
                   [str(T["bilties"]), str(T["packages"]), f"{T['actual_weight']:g} kg", str(dispatched),
                    str(T["bilties"] - dispatched), f"{with_proof} of {T['bilties']}"]],
                  colWidths=[277 / 6 * mm] * 6)
    stats.setStyle(TableStyle([("FONT", (0, 0), (-1, 0), "Helvetica", 8), ("TEXTCOLOR", (0, 0), (-1, 0), GREY),
                               ("FONT", (0, 1), (-1, 1), "Helvetica-Bold", 11), ("TEXTCOLOR", (0, 1), (-1, 1), BLUE),
                               ("ALIGN", (0, 0), (-1, -1), "CENTER"), ("BACKGROUND", (0, 0), (-1, -1), LIGHT),
                               ("BOX", (0, 0), (-1, -1), 0.5, GRID), ("INNERGRID", (0, 0), (-1, -1), 2, colors.white),
                               ("TOPPADDING", (0, 0), (-1, -1), 3), ("BOTTOMPADDING", (0, 0), (-1, -1), 4)]))

    hdr = ["S.No", "GR No", "Bilty\nDate", "Consignee", "Destination", "Transport", "Pkgs", "Wt\n(kg)",
           "Challan", "Dispatch\nDate", "Truck No", "Crossing\nProof No", "Remark"]
    data = [hdr]
    for it in bill["items"]:
        proof = Paragraph(it["crossing_proof"], cell) if it.get("crossing_proof") else Paragraph("Pending", red)
        disp = _fmt_date(it["dispatch_date"]) if it.get("dispatch_date") else Paragraph("Pending", red)
        data.append([it["s_no"], it["gr_no"], _fmt_date(it["bilty_date"]), Paragraph(it["consignee"], cell),
                     Paragraph(it["destination"], cell), Paragraph(it.get("transport_name") or "-", cell),
                     it["packages"], f"{it['actual_weight']:g}", it.get("challan_no") or "-", disp,
                     Paragraph(it.get("truck_no") or "-", cell), proof, Paragraph(it.get("remark") or "", cell)])
    widths = [8, 14, 18, 40, 24, 34, 9, 11, 12, 18, 25, 22, 42]
    tbl = Table(data, colWidths=[w * mm for w in widths], repeatRows=1)
    style = [("FONT", (0, 0), (-1, 0), "Helvetica-Bold", TS_FONT), ("BACKGROUND", (0, 0), (-1, 0), BLUE),
             ("TEXTCOLOR", (0, 0), (-1, 0), colors.white), ("FONT", (0, 1), (-1, -1), "Helvetica", TS_FONT),
             ("ALIGN", (6, 0), (7, -1), "RIGHT"), ("ALIGN", (0, 0), (0, -1), "CENTER"),
             ("VALIGN", (0, 0), (-1, -1), "MIDDLE"), ("GRID", (0, 0), (-1, -1), 0.35, GRID),
             ("TOPPADDING", (0, 0), (-1, -1), TS_PAD), ("BOTTOMPADDING", (0, 0), (-1, -1), TS_PAD)]
    for i in range(2, len(data), 2):
        style.append(("BACKGROUND", (0, i), (-1, i), colors.HexColor("#F8F9FD")))
    tbl.setStyle(TableStyle(style))

    def _page(cv, d):
        cv.setFont("Helvetica", 7)
        cv.setFillColor(colors.grey)
        cv.drawString(10 * mm, 6 * mm, f"{co_name}  |  Tracking Sheet  |  {party.get('name') or ''}")
        cv.drawRightString(landscape(A4)[0] - 10 * mm, 6 * mm, f"Page {d.page}")

    doc.build([head, Spacer(1, 4 * mm), party_box, Spacer(1, 3 * mm), stats, Spacer(1, 4 * mm), tbl],
              onFirstPage=_page, onLaterPages=_page)
    return buf.getvalue()


def generate_party_tracking_sheet_pdf(**kwargs) -> tuple[bytes | None, dict]:
    res = build_party_freight_bill(**kwargs)
    if res.get("status") != "success":
        return None, res
    return render_party_tracking_sheet_pdf(res["bill"]), res
