"""
TRANSPORT PF COLLECTION
=========================
Add a transporter, raise their PF bill, collect payment FROM them, give
payment TO them (an advance or settling something outside a bill), click
their name to see everything about them at once.

All transporters live under one shared "Transporters" group (auto-created
under Sundry Debtors the first time it's needed).
"""
from services.supabase_client import get_supabase
from services.ledger.ledger_service import create_ledger, get_ledger, get_ledger_balance, get_ledger_statement
from services.ledger.bill_reference_service import list_bills
from services.ledger.voucher_service import save_party_voucher
from services.ledger.ledger_helpers import (
    resolve_payment_ledger, get_or_create_named_ledger, get_or_create_group,
    today_ist, month_name_from_date,
)

TRANSPORTERS_GROUP_NAME = "Transporters"
SUNDRY_DEBTORS_GROUP_NAME = "Sundry Debtors"
PF_INCOME_LEDGER_NAME = "PF Income"
DIRECT_INCOMES_GROUP_NAME = "Direct Incomes"
TRANSPORT_CHARGES_EXPENSE_LEDGER_NAME = "Transport Charges"
DIRECT_EXPENSES_GROUP_NAME = "Direct Expenses"


def _transporters_group_id() -> str | None:
    return get_or_create_group(TRANSPORTERS_GROUP_NAME, SUNDRY_DEBTORS_GROUP_NAME, "asset")


def list_transporters(branch_id: str | None = None) -> dict:
    """Every transporter ledger, each with its live balance already
    attached — enough to render the whole list page in one call. Omit
    branch_id for the owner's "all branches" view (each row then also
    carries branch_id/branch_name so you can tell them apart)."""
    group_id = _transporters_group_id()
    if not group_id:
        return {"status": "error", "message": "Could not resolve the Transporters group", "status_code": 500}

    sb = get_supabase()
    q = (
        sb.table("ledgers")
        .select("id, name, branch_id, gstin, phone, is_active")
        .eq("group_id", group_id)
        .eq("is_active", True)
        .order("name")
    )
    if branch_id:
        q = q.eq("branch_id", branch_id)
    rows = q.execute().data or []

    if not branch_id and rows:
        from services.branch_service import get_branch_name_map
        branch_map = get_branch_name_map([r["branch_id"] for r in rows])
        for r in rows:
            r["branch_name"] = branch_map.get(r["branch_id"])

    out = []
    for r in rows:
        bal = get_ledger_balance(r["id"])["data"]
        out.append({**r, "balance": bal["balance"], "balance_type": bal["balance_type"]})
    return {"status": "success", "data": out}


def create_transporter(data: dict) -> dict:
    """data = { branch_id, name, gstin?, phone?, address?, opening_balance?, opening_balance_type?, created_by }"""
    branch_id = data.get("branch_id")
    name = (data.get("name") or "").strip()
    created_by = data.get("created_by")
    if not branch_id or not name or not created_by:
        return {"status": "error", "message": "branch_id, name and created_by are required", "status_code": 400}

    group_id = _transporters_group_id()
    if not group_id:
        return {"status": "error", "message": "Could not resolve the Transporters group", "status_code": 500}

    return create_ledger({
        "branch_id": branch_id,
        "name": name,
        "group_id": group_id,
        "gstin": data.get("gstin"),
        "phone": data.get("phone"),
        "address": data.get("address"),
        "opening_balance": data.get("opening_balance", 0),
        "opening_balance_type": data.get("opening_balance_type", "dr"),
        "is_bill_wise": True,
        "created_by": created_by,
    })


def get_transporter_detail(ledger_id: str) -> dict:
    """Everything needed for the 'click a transporter to see their ledger'
    page, in one call: the ledger record, its balance, every bill (paid
    and unpaid), and its full transaction statement (every receipt/payment)."""
    ledger_res = get_ledger(ledger_id)
    if ledger_res["status"] != "success":
        return ledger_res

    balance = get_ledger_balance(ledger_id)["data"]
    bills = list_bills(ledger_id)["data"]
    statement = get_ledger_statement(ledger_id)["data"]

    return {
        "status": "success",
        "data": {
            "ledger": ledger_res["data"],
            "balance": balance,
            "bills": bills,
            "statement": statement["entries"],
        },
    }


def raise_pf_bill(ledger_id: str, data: dict, voucher_id: str | None = None) -> dict:
    """
    Pass voucher_id to EDIT an existing 'pf_bill' entry in place (same body as create).

    data = { branch_id, amount, reference_no, date?, due_date?,
              bill_month?, bill_year?, narration?, created_by }

    `date` is the day the bill itself is dated (used for both the voucher
    and the bill reference's reference_date) — defaults to today (IST) if
    omitted, exactly like every other ledger entry.

    `bill_month`/`bill_year` are the billing PERIOD this bill is for
    (e.g. "JANUARY" / 2026) — independent of `date`, since a January bill
    is sometimes raised in early February. Auto-derived from `date` if you
    don't pass them explicitly. Stored on the bill's `metadata` so
    GET /api/ledger/transporters/summary can total bills up by month.

    Creates: Dr this transporter (a new bill)  /  Cr this branch's 'PF Income' ledger.
    """
    branch_id = data.get("branch_id")
    amount = data.get("amount")
    reference_no = data.get("reference_no")
    created_by = data.get("created_by")
    if not branch_id or not amount or not reference_no or not created_by:
        return {"status": "error", "message": "branch_id, amount, reference_no and created_by are required", "status_code": 400}

    pf_income = get_or_create_named_ledger(branch_id, PF_INCOME_LEDGER_NAME, DIRECT_INCOMES_GROUP_NAME, created_by)
    if pf_income["status"] != "success":
        return pf_income

    bill_date = data.get("date") or today_ist()
    bill_month = (data.get("bill_month") or month_name_from_date(bill_date))
    bill_month = str(bill_month).strip().upper()
    bill_year = data.get("bill_year") or int(bill_date[:4])

    return save_party_voucher({
        "branch_id": branch_id,
        "voucher_type": "sales",
        "voucher_date": bill_date,
        "narration": data.get("narration") or f"PF settlement bill {reference_no} ({bill_month} {bill_year})",
        "created_by": created_by,
        "entries": [
            {"ledger_id": ledger_id, "entry_type": "dr", "amount": amount,
             "bill_allocation_type": "new_ref",
             "new_bill": {
                 "reference_no": reference_no,
                 "reference_date": bill_date,
                 "due_date": data.get("due_date"),
                 "metadata": {"bill_month": bill_month, "bill_year": bill_year},
             }},
            {"ledger_id": pf_income["data"]["id"], "entry_type": "cr", "amount": amount},
        ],
    }, ledger_id, "pf_bill", data, voucher_id)


def raise_payable_bill(ledger_id: str, data: dict, voucher_id: str | None = None) -> dict:
    """
    Pass voucher_id to EDIT an existing 'payable_bill' entry in place (same body as create).

    The reverse of raise_pf_bill — for when THIS transporter has billed
    YOU (e.g. they carried freight for you and invoiced it), so you now
    owe them, tracked as its own bill on the SAME transporter ledger —
    you do not need a second ledger for this. A ledger's balance is just
    a running total; "they owe you" (dr) and "you owe them" (cr) are the
    two sides of the exact same account, not two different accounts.

    data = { branch_id, amount, reference_no, date?, due_date?, narration?, created_by }

    Creates: Dr this branch's 'Transport Charges' expense ledger  /
             Cr this transporter (a new bill, entry_type='cr').

    Settle it later with POST .../give — pass this bill's id as
    bill_reference_id so the payment is tracked against this specific
    bill instead of landing as an untracked on-account advance.
    """
    branch_id = data.get("branch_id")
    amount = data.get("amount")
    reference_no = data.get("reference_no")
    created_by = data.get("created_by")
    if not branch_id or not amount or not reference_no or not created_by:
        return {"status": "error", "message": "branch_id, amount, reference_no and created_by are required", "status_code": 400}

    transport_charges = get_or_create_named_ledger(branch_id, TRANSPORT_CHARGES_EXPENSE_LEDGER_NAME, DIRECT_EXPENSES_GROUP_NAME, created_by)
    if transport_charges["status"] != "success":
        return transport_charges

    bill_date = data.get("date") or today_ist()

    return save_party_voucher({
        "branch_id": branch_id,
        "voucher_type": "purchase",
        "voucher_date": bill_date,
        "narration": data.get("narration") or f"Bill received from transporter {reference_no}",
        "created_by": created_by,
        "entries": [
            {"ledger_id": transport_charges["data"]["id"], "entry_type": "dr", "amount": amount},
            {"ledger_id": ledger_id, "entry_type": "cr", "amount": amount,
             "bill_allocation_type": "new_ref",
             "new_bill": {
                 "reference_no": reference_no,
                 "reference_date": bill_date,
                 "due_date": data.get("due_date"),
             }},
        ],
    }, ledger_id, "payable_bill", data, voucher_id)


def get_transporters_summary(
    branch_id: str | None = None,
    bill_month: str | None = None,
    bill_year: int | None = None,
    from_date: str | None = None,
    to_date: str | None = None,
) -> dict:
    """
    'How much does each transporter owe me' — every transporter under the
    Transporters group, its live balance (always the true current amount,
    unaffected by any filter below), PLUS how much was billed to them in a
    given period, with a grand total across everyone.

    Period filter — pass either:
      bill_month ('JANUARY') + bill_year (2026)   — matches bills tagged
                                                      with that period
      from_date + to_date (YYYY-MM-DD)            — matches bills whose
                                                      reference_date falls
                                                      in the range
    Omit both to skip period filtering (billed_in_period/outstanding_in_period
    are then null for every row).
    """
    group_id = _transporters_group_id()
    if not group_id:
        return {"status": "error", "message": "Could not resolve the Transporters group", "status_code": 500}

    sb = get_supabase()
    q = (
        sb.table("ledgers")
        .select("id, name, branch_id, gstin, phone")
        .eq("group_id", group_id)
        .eq("is_active", True)
        .order("name")
    )
    if branch_id:
        q = q.eq("branch_id", branch_id)
    ledgers = q.execute().data or []

    if not branch_id and ledgers:
        from services.branch_service import get_branch_name_map
        branch_map = get_branch_name_map([l["branch_id"] for l in ledgers])
        for l in ledgers:
            l["branch_name"] = branch_map.get(l["branch_id"])

    bill_month_norm = bill_month.strip().upper() if bill_month else None
    use_period_filter = bool(bill_month_norm and bill_year) or bool(from_date or to_date)

    rows = []
    total_they_owe_you = 0.0
    total_you_owe_them = 0.0
    total_billed_in_period = 0.0
    total_outstanding_in_period = 0.0

    for ledger in ledgers:
        bal = get_ledger_balance(ledger["id"])["data"]
        if bal["balance_type"] == "dr":
            total_they_owe_you += bal["balance"]
        else:
            total_you_owe_them += bal["balance"]

        row = {**ledger, "balance": bal["balance"], "balance_type": bal["balance_type"]}

        if use_period_filter:
            bq = (
                sb.table("ledger_bill_references")
                .select("bill_amount, balance_amount, reference_date, metadata")
                .eq("ledger_id", ledger["id"])
                .eq("entry_type", "dr")
            )
            if bill_month_norm and bill_year:
                bq = bq.eq("metadata->>bill_month", bill_month_norm).eq("metadata->>bill_year", str(bill_year))
            if from_date:
                bq = bq.gte("reference_date", from_date)
            if to_date:
                bq = bq.lte("reference_date", to_date)
            bills = bq.execute().data or []

            billed_in_period = round(sum(float(b["bill_amount"]) for b in bills), 2)
            outstanding_in_period = round(sum(float(b["balance_amount"]) for b in bills), 2)
            row["bills_in_period"] = len(bills)
            row["billed_in_period"] = billed_in_period
            row["outstanding_in_period"] = outstanding_in_period
            total_billed_in_period += billed_in_period
            total_outstanding_in_period += outstanding_in_period
        else:
            row["bills_in_period"] = None
            row["billed_in_period"] = None
            row["outstanding_in_period"] = None

        rows.append(row)

    return {
        "status": "success",
        "data": {
            "transporters": rows,
            "totals": {
                "transporter_count": len(rows),
                "total_they_owe_you": round(total_they_owe_you, 2),
                "total_you_owe_them": round(total_you_owe_them, 2),
                "net": round(total_they_owe_you - total_you_owe_them, 2),
                "total_dr": round(total_they_owe_you, 2),   # Dr balances (they owe us)
                "total_cr": round(total_you_owe_them, 2),   # Cr balances (we owe them)
                "total_billed_in_period": round(total_billed_in_period, 2) if use_period_filter else None,
                "total_outstanding_in_period": round(total_outstanding_in_period, 2) if use_period_filter else None,
            },
            "period": {
                "bill_month": bill_month_norm,
                "bill_year": bill_year,
                "from_date": from_date,
                "to_date": to_date,
            } if use_period_filter else None,
        },
    }


def collect_payment(ledger_id: str, data: dict, voucher_id: str | None = None) -> dict:
    """
    Pass voucher_id to EDIT an existing 'collect' entry in place (same body as create).

    Money COLLECTED FROM this transporter.
    data = { branch_id, amount, payment_mode: 'cash'|'bank', bank_ledger_id?,
              bill_reference_id? (omit for an on-account collection not
              tied to one specific bill), date?, narration?, created_by }
    Creates: Dr <resolved Cash/Bank>  /  Cr this transporter.
    """
    branch_id = data.get("branch_id")
    amount = data.get("amount")
    payment_mode = data.get("payment_mode")
    created_by = data.get("created_by")
    if not branch_id or not amount or payment_mode not in ("cash", "bank") or not created_by:
        return {"status": "error", "message": "branch_id, amount, payment_mode ('cash'/'bank') and created_by are required", "status_code": 400}

    resolved = resolve_payment_ledger(branch_id, payment_mode, data.get("bank_ledger_id"), data.get("cash_ledger_id"))
    if resolved["status"] != "success":
        return resolved

    bill_reference_id = data.get("bill_reference_id")
    transporter_entry = {"ledger_id": ledger_id, "entry_type": "cr", "amount": amount}
    if bill_reference_id:
        transporter_entry["bill_allocation_type"] = "agst_ref"
        transporter_entry["bill_reference_id"] = bill_reference_id
    else:
        transporter_entry["bill_allocation_type"] = "on_account"

    return save_party_voucher({
        "branch_id": branch_id,
        "voucher_type": "receipt",
        "voucher_date": data.get("date") or today_ist(),
        "narration": data.get("narration") or f"Payment collected ({payment_mode})",
        "created_by": created_by,
        "entries": [
            {"ledger_id": resolved["data"]["id"], "entry_type": "dr", "amount": amount},
            transporter_entry,
        ],
    }, ledger_id, "collect", data, voucher_id)


def give_payment(ledger_id: str, data: dict, voucher_id: str | None = None) -> dict:
    """
    Pass voucher_id to EDIT an existing 'give' entry in place (same body as create).

    Money GIVEN TO this transporter — either a plain advance, or settling
    a payable bill raised via raise_payable_bill (pass its bill_reference_id
    to track this payment against that specific bill instead of an
    untracked on-account advance).
    data = { branch_id, amount, payment_mode: 'cash'|'bank', bank_ledger_id?,
              bill_reference_id? (omit for a plain advance), date?, narration?, created_by }
    Creates: Dr this transporter (advance, or against the given bill)  /
             Cr <resolved Cash/Bank>.
    """
    branch_id = data.get("branch_id")
    amount = data.get("amount")
    payment_mode = data.get("payment_mode")
    created_by = data.get("created_by")
    if not branch_id or not amount or payment_mode not in ("cash", "bank") or not created_by:
        return {"status": "error", "message": "branch_id, amount, payment_mode ('cash'/'bank') and created_by are required", "status_code": 400}

    resolved = resolve_payment_ledger(branch_id, payment_mode, data.get("bank_ledger_id"), data.get("cash_ledger_id"))
    if resolved["status"] != "success":
        return resolved

    bill_reference_id = data.get("bill_reference_id")
    transporter_entry = {"ledger_id": ledger_id, "entry_type": "dr", "amount": amount}
    if bill_reference_id:
        transporter_entry["bill_allocation_type"] = "agst_ref"
        transporter_entry["bill_reference_id"] = bill_reference_id
    else:
        transporter_entry["bill_allocation_type"] = "advance"

    return save_party_voucher({
        "branch_id": branch_id,
        "voucher_type": "payment",
        "voucher_date": data.get("date") or today_ist(),
        "narration": data.get("narration") or f"Payment given ({payment_mode})",
        "created_by": created_by,
        "entries": [
            transporter_entry,
            {"ledger_id": resolved["data"]["id"], "entry_type": "cr", "amount": amount},
        ],
    }, ledger_id, "give", data, voucher_id)
