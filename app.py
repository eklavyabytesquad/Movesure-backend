"""
FastAPI Backend for E-Way Bill Management & Bilty Operations
"""
import re
import logging
import sys
import time

# ── Logging setup (stdout so Coolify / Docker captures it) ──────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
# Silence noisy third-party loggers
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
logging.getLogger("uvicorn.access").setLevel(logging.WARNING)  # we log ourselves

log = logging.getLogger("movesure")

from fastapi import FastAPI, Request, Query, Path, UploadFile, File, Form
from fastapi.responses import JSONResponse, Response
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, List
from contextlib import asynccontextmanager
from datetime import datetime
import asyncio
from concurrent.futures import ThreadPoolExecutor

# Import service modules
from auth.auth_service import get_jwt_token, load_jwt_token
from services.ewaybill.ewaybill_service import get_ewaybill_details
from services.ewaybill.bulk_ewaybill_service import get_challan_ewaybills_bulk
from services.consignor.consignor_bilty_service import get_consignor_bilties
from services.consignor.public_tracking_service import (
    get_public_consignor_bilties, raise_complaint, list_public_complaints,
)
from services.catalog.station_catalog_service import generate_station_catalog_pdf, SAMPLE_CONSIGNOR as CATALOG_SAMPLE_CONSIGNOR
from services.catalog.custom_station_list_service import generate_custom_station_list_pdf, available_states as station_list_states
from services.catalog.rate_list_service import generate_rate_list_pdf, SAMPLE_CONSIGNOR
from services.bilty.party_freight_bill_service import (
    build_party_freight_bill, generate_party_freight_bill_pdf, generate_party_tracking_sheet_pdf,
    DEFAULT_COMPANY_GSTIN as PARTY_BILL_COMPANY_GSTIN, DEFAULT_RATE_PER_KG as PARTY_BILL_RATE,
    DEFAULT_MIN_WEIGHT as PARTY_BILL_MIN_WT, DEFAULT_BILTY_CHARGE as PARTY_BILL_BILTY_CHRG,
    DEFAULT_PICKUP_LABOUR_RATE as PARTY_BILL_PICKUP_RATE,
)
from services.catalog.tracking_card_service import generate_tracking_card_pdf, SAMPLE_GSTIN, SAMPLE_CONSIGNOR as TRACKING_SAMPLE_CONSIGNOR
from services.catalog.tracking_qr_service import generate_tracking_qr, find_consignor, tracking_url, ConsignorNotFound
from services.ewaybill.consolidated_ewaybill_service import create_consolidated_ewaybill
from services.ewaybill.transporter_id_service import update_transporter_id
from services.ewaybill.transporter_update_with_pdf_service import update_transporter_and_get_pdf
from services.ewaybill.challan_transfer_service import transfer_challan_ewbs_to_ss_transport
from services.ewaybill.extend_ewaybill_service import extend_ewaybill_validity
from services.ewaybill.distance_service import get_distance
from services.ewaybill.gstin_details_service import get_gstin_details
from services.ewaybill.transporter_details_service import get_transporter_details
from services.ewaybill.generate_ewaybill_service import generate_ewaybill, generate_delivery_challan_ewaybill
from services.bilty.reference_data_service import get_reference_data
from services.bilty.bilty_save_service import save_bilty, get_bilty_with_cities
from services.bilty.payment_tracking_service import (
    save_bilty_payment, save_station_bilty_payment,
    get_bilty_payment_details, get_station_bilty_payment_details
)
from services.bilty.consignor_rates_service import get_consignor_rates, get_default_rates, get_all_rates, calculate_dd_charge
from services.bilty.consignee_rates_service import (
    get_consignee_rates,
    get_default_rates as get_consignee_default_rates,
    get_all_rates as get_all_consignee_rates,
    calculate_dd_charge as calculate_consignee_dd_charge,
)
from services.bilty.company_kaat_report_service import get_company_kaat_report
from services.bilty.bulk_rate_service import bulk_set_rate, list_stations_for_owner
from services.bilty.gr_reservation_service import (
    get_next_available_grs, reserve_gr, release_reservation,
    complete_reservation, extend_reservation, get_branch_gr_status,
    release_all_user_reservations, fix_gr_sequence, cleanup_expired_reservations,
    validate_bill_book,
)
from services.bilty.master_data_service import (
    list_records, get_record, create_record, update_record, delete_record,
    bulk_update, bulk_create, bulk_delete, get_directory,
)
from services.bilty.city_state_service import assign_state_to_city, bulk_assign_state_to_cities
from services.bilty.transport_pending_service import get_all_transport_pending_bilties
from services.bilty.transport_pending_grouped_service import get_grouped_transport_pending_bilties
from services.bilty.transport_bilty_report_service import get_transport_bilty_report
from services.kaat.kaat_update_service import bulk_update_kaat_rate, bulk_update_kaat_by_gr_nos, update_single_gr_kaat, update_gr_kaat, get_gr_kaat
from services.hub.hub_challan_service import get_hub_challan, get_hub_masters, kaat_map as hub_kaat_map, pohonch_map as hub_pohonch_map, pod_gr_nos as hub_pod_gr_nos
from services.kaat.kaat_bill_report_service import get_kaat_bill_report
from services.kaat.kaat_rate_master_service import (
    list_hub_rates, get_hub_rate, create_hub_rate, update_hub_rate,
    delete_hub_rate, apply_hub_rate_to_bilties,
)
from services.bilty.transit_bilty_upload_service import upload_transit_bilty_image, get_transit_bilty_image
from services.bilty.station_bilty_meta_service import (
    get_station_bilty_meta, lookup_station_bilty, find_by_small_gr, update_station_bilty_meta,
    add_small_bilty, update_small_bilty, remove_small_bilty,
)
from services.bilty.print_details_service import get_print_details
from services.bilty.permanent_details_service import (
    list_print_templates, list_permanent_details, get_permanent_detail,
    create_permanent_detail, update_permanent_detail, delete_permanent_detail,
    list_bill_book_templates, set_bill_book_template,
)
from services.bilty.bilty_group_service import (
    list_bilty_groups, get_bilty_group, create_bilty_group, update_bilty_group,
    delete_bilty_group, list_group_bilties,
)
from services.challan.challan_book_service import (
    list_challan_books, get_challan_book, create_challan_book, update_challan_book,
)
from services.challan.challan_service import (
    list_challans, get_challan, create_challan, update_challan,
    dispatch_challan, undispatch_challan, mark_hub_received, delete_challan,
    undo_hub_received, update_challan_dates,
    get_challan_init,
)
from services.challan.transit_service import (
    get_available_bilties, get_transit_bilties, add_to_transit,
    remove_from_transit, bulk_remove_from_transit,
    bulk_update_delivery_status, get_challan_stats,
    list_delivery_status, mark_delivered, unmark_delivered,
)
from services.challan.truck_trip_service import (
    list_trips, get_trip, create_trip, update_trip, delete_trip,
    dispatch_trip, receive_trip, link_challans, unlink_challan,
    create_trip_with_challans, add_challan_to_trip, get_trip_init,
)
from services.staff_service import list_staff, get_staff_member, create_staff, update_staff, deactivate_staff
from services.truck_service import list_trucks, get_truck
from services.crossing_bill.crossing_bill_service import (
    get_unbilled_pohonch, create_crossing_bill, add_transaction,
    update_bill, list_crossing_bills, get_crossing_bill,
    remove_pohonch_from_bill, cancel_crossing_bill, recalculate_crossing_bill,
    delete_crossing_bill,
)
from services.crossing_bill.nil_bilty_service import (
    find_nil_bilties, create_nil_catchup_pohonch, get_transport_challan_report,
)
from services.crossing_bill.bilty_crossing_bill_service import (
    create_bilty_crossing_bill, get_bilty_crossing_bill, list_bilty_crossing_bills,
    update_bilty_crossing_bill, delete_bilty_crossing_bill,
    search_transporters, preview_gr, update_gr_kaat_pf, search_grs,
)
from services.pohonch.pohonch_service import (
    list_pohonch, get_pohonch, get_pohonch_by_number,
    update_pohonch, sign_pohonch, unsign_pohonch, delete_pohonch,
)
from services.pohonch.pohonch_create_service import create_pohonch_from_gr_items
from services.pohonch.pohonch_edit_service import (
    edit_pohonch, update_gr_fields, recalculate_pohonch, bulk_recalculate_pohonch,
)
from services.branch_service import list_branches
from services.ledger.group_service import (
    list_groups, list_groups_tree, get_group, create_group, update_group, set_group_status,
)
from services.ledger.ledger_service import (
    list_ledgers, get_ledger, create_ledger, update_ledger, set_ledger_status,
    get_ledger_balance, get_ledger_statement, merge_ledgers,
)
from services.ledger.bill_reference_service import list_bills, get_bill, create_bill, update_bill
from services.ledger.voucher_service import (
    list_vouchers, get_voucher, create_voucher, cancel_voucher,
    update_voucher, post_ledger_entry, prepare_party_edit, bulk_cancel_vouchers,
)
from services.ledger.challan_lookup_service import search_challans, get_challan
from services.ledger.challan_accounts_service import list_challan_accounts, get_challan_account
from services.ledger.hub_status_service import (
    get_challan_hub, set_hub_status, complete_challan, reopen_challan, list_godown, bilty_hub_history,
)
from services.ledger.audit_log_service import list_audit_log
from services.ledger.quick_entry_service import (
    record_income, record_expense, record_delivery_income, record_delivery_expense,
)
from services.ledger.transporter_service import (
    list_transporters, create_transporter, get_transporter_detail, raise_pf_bill,
    raise_payable_bill,
    collect_payment as collect_transporter_payment, give_payment as give_transporter_payment,
    get_transporters_summary,
)
from services.ledger.truck_bhada_service import (
    list_drivers, create_driver, get_driver_detail, add_trip_bhada, pay_driver,
)
from services.ledger.labour_kharcha_service import (
    list_labour, create_labour, get_labour_detail, add_labour_expense, pay_labour,
)
from services.ledger.cash_manager_service import get_cash_manager, add_cash_expense, list_cash_ledgers
from services.ledger.transport_ledger_service import (
    list_received_challans, get_challan_bilties, list_unassigned, transport_options,
    create_transport_ledger, update_transport_ledger, list_transport_ledgers, get_transport_ledger,
    list_transport_ledger_bilties, assign_bilties, auto_assign_challan, unassign_bilty,
    refresh_transport_ledger, merge_transport_ledgers, set_bilty_kaat, bilty_changed,
)
from services.ledger.party_ledger_service import (
    create_party_ledger, update_party_profile, list_party_ledgers, get_party_ledger,
    list_ledger_bilties, add_bilties, remove_bilty, sync_party_ledger, on_bilty_saved, bill_bilties,
    collect_from_party, search_bilties, search_parties, name_variants,
)
from services.ledger.delivery_service import get_delivery_income, get_delivery_expense, get_delivery_summary
from services.ledger.bank_service import list_banks, set_default_bank
from services.ledger.overview_service import get_ledger_overview
from services.invoices.tenant_service import (
    list_tenants, get_tenant, create_tenant, update_tenant, delete_tenant,
)
from services.invoices.inventory_service import (
    list_inventory, get_inventory_item, create_inventory_item,
    update_inventory_item, delete_inventory_item,
)
from services.invoices.receiver_service import (
    list_receivers, get_receiver, create_receiver, update_receiver, delete_receiver,
)
from services.invoices.series_service import (
    list_series, create_series, update_series, delete_series,
)
from services.invoices.invoice_service import (
    create_invoice, list_invoices, get_invoice,
    update_invoice, edit_invoice, cancel_invoice, delete_invoice, update_line_items,
)
from services.invoices.payment_service import (
    add_payment, list_payments, delete_payment,
)
from services.invoices.bilty_link_service import (
    get_challan_bill_view, list_challans_bill_summary, list_unbilled_bilties,
    search_bilty_for_bill, list_pending_bills, suggest_bilties,
    link_invoice_to_bilty, unlink_invoice_bilty, get_invoice_bilty_history,
    move_invoice_bilty, mark_invoice_downloaded,
)
from services.analytics.party_analytics_service import get_party_analytics


@asynccontextmanager
async def lifespan(app):
    # Startup
    log.info("=" * 70)
    log.info("STARTING E-WAY BILL API SERVER (FastAPI)")
    log.info("=" * 70)
    token = load_jwt_token()
    if token:
        log.info("JWT Token loaded successfully")
    else:
        log.warning("Getting new JWT token...")
        token = get_jwt_token()
        if token:
            log.info("JWT Token obtained successfully")
        else:
            log.error("Failed to get JWT token. Server may not work properly.")
    log.info("Server running at: http://localhost:5000")
    log.info("Available Endpoints:")
    for ep in [
        "GET  /api/health",
        "GET  /api/ewaybill?eway_bill_number=XXX&gstin=YYY",
        "POST /api/consolidated-ewaybill",
        "POST /api/transporter-update",
        "POST /api/transporter-update-with-pdf (2 API calls)",
        "POST /api/extend-ewaybill",
        "GET  /api/distance?fromPincode=XXX&toPincode=YYY",
        "GET  /api/gstin-details?userGstin=XXX&gstin=YYY",
        "GET  /api/transporter-details?userGstin=XXX&gstin=YYY",
        "POST /api/generate-ewaybill",
        "POST /api/refresh-token",
        "GET  /api/bilty/reference-data?branch_id=XXX&user_id=YYY",
        "POST /api/bilty/save",
        "GET  /api/bilty/{bilty_id}",
        "POST /api/bilty/payment/save",
        "GET  /api/bilty/payment/{bilty_id}",
        "POST /api/station-bilty/payment/save",
        "GET  /api/station-bilty/payment/{gr_no}",
        "GET  /api/bilty/rates/consignor/{consignor_id}",
        "GET  /api/bilty/rates/default?branch_id=XXX",
        "GET  /api/bilty/rates/all?consignor_id=XXX&branch_id=YYY",
    ]:
        log.info("  - %s", ep)
    log.info("Token auto-refresh enabled - Server will run continuously!")
    log.info("=" * 70)
    yield
    # Shutdown — clean up both thread pools
    from services.thread_pool import shared_pool
    _executor.shutdown(wait=False)
    shared_pool.shutdown(wait=False)


app = FastAPI(title="Movesure Backend", lifespan=lifespan)

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ── Comprehensive Request/Response Logging Middleware ──────────────
@app.middleware("http")
async def log_requests_responses(request: Request, call_next):
    import json

    request_id = f"{datetime.now().isoformat()}"

    # Log request details
    request_body = b""
    if request.method in ["POST", "PUT", "PATCH"]:
        request_body = await request.body()
        request._body = request_body

    log.info(f"\n{'='*80}")
    log.info(f"[REQUEST #{request_id}] {request.method} {request.url.path}")

    if request.query_params:
        log.info(f"  Query Params: {dict(request.query_params)}")

    if request_body:
        try:
            body_dict = json.loads(request_body)
            log.info(f"  Body: {json.dumps(body_dict, indent=2)}")
        except:
            log.info(f"  Body: {request_body.decode('utf-8', errors='ignore')}")

    # Call the endpoint and measure time
    start_time = time.time()
    response = await call_next(request)
    elapsed_time = time.time() - start_time

    log.info(f"[RESPONSE #{request_id}] Status: {response.status_code} | Time: {elapsed_time:.3f}s")
    log.info(f"{'='*80}\n")

    return response


# Thread pool for running blocking service calls without blocking the event loop
# Sized to handle concurrent requests — services reuse this pool instead of creating their own
_executor = ThreadPoolExecutor(max_workers=20)

# Semaphore limits concurrent blocking tasks — returns 503 immediately instead of hanging
_semaphore = asyncio.Semaphore(16)


async def _run(func, *args):
    """Run a blocking function in the thread pool.
    Queues if all slots busy; raises _OverloadError if wait exceeds 30 s."""
    async def _inner():
        async with _semaphore:
            loop = asyncio.get_event_loop()
            return await loop.run_in_executor(_executor, func, *args)
    try:
        return await asyncio.wait_for(_inner(), timeout=30)
    except asyncio.TimeoutError:
        raise _OverloadError()


class _OverloadError(Exception):
    """Raised when server is at capacity."""
    pass


@app.middleware("http")
async def access_log(request: Request, call_next):
    """Log every request with method, path, status code, and duration."""
    start = time.perf_counter()
    response = None
    try:
        response = await call_next(request)
        return response
    except _OverloadError:
        log.warning("SERVER OVERLOADED - %s %s", request.method, request.url.path)
        return JSONResponse(
            content={"status": "error", "message": "Server busy, please retry in a moment"},
            status_code=503,
            headers={"Retry-After": "2"},
        )
    finally:
        duration_ms = (time.perf_counter() - start) * 1000
        status = response.status_code if response else 500
        log_fn = log.warning if status >= 400 else log.info
        log_fn("%s %s -> %d (%.1fms)", request.method, request.url.path, status, duration_ms)


def _response(result: dict) -> JSONResponse:
    """Convert a service result dict to a JSONResponse."""
    if result.get("status") == "success":
        return JSONResponse(content=result, status_code=200)
    return JSONResponse(content=result, status_code=result.get("status_code", 500))


# ── Middleware: JWT token validation for e-way bill endpoints ──

SKIP_AUTH_PATHS = {"/api/health", "/api/refresh-token", "/docs", "/openapi.json", "/redoc"}


@app.middleware("http")
async def ensure_valid_token(request: Request, call_next):
    path = request.url.path
    if (path in SKIP_AUTH_PATHS
            or path.startswith("/api/bilty")
            or path.startswith("/api/station-bilty")
            or path.startswith("/api/catalog")
            or path.startswith("/api/consignor")
            or path.startswith("/api/challan")
            or path.startswith("/api/truck-trips")
            or path.startswith("/api/staff")
            or path.startswith("/api/trucks")
            or path.startswith("/api/crossing-bill")
            or path.startswith("/api/invoice")
            or path.startswith("/api/analytics")):
        return await call_next(request)

    log.info("Token check: %s %s", request.method, path)
    token = load_jwt_token()
    if not token:
        log.warning("Token missing, attempting refresh...")
        token = get_jwt_token()
        if not token:
            log.error("Failed to obtain valid JWT token for %s %s", request.method, path)
            return JSONResponse(
                content={"status": "error", "message": "Authentication failed. Unable to obtain valid JWT token."},
                status_code=503,
            )
        log.info("JWT token refreshed successfully")
    else:
        log.debug("JWT token valid")

    return await call_next(request)


# ============================================================
# E-WAY BILL ENDPOINTS (unchanged paths & behaviour)
# ============================================================


@app.get("/api/ewaybill")
async def get_ewaybill(eway_bill_number: str = Query(None), gstin: str = Query(None)):
    try:
        if not eway_bill_number or not gstin:
            return JSONResponse(
                content={"status": "error", "message": "Missing required parameters: eway_bill_number and gstin"},
                status_code=400,
            )
        result = await _run(get_ewaybill_details, eway_bill_number, gstin)
        return _response(result)
    except Exception as e:
        log.exception("Error in get_ewaybill: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/catalog/station-list/options")
async def station_list_options():
    """Default states + major cities, and every state with its city count (for the picker)."""
    try:
        return _response(await _run(station_list_states))
    except Exception as e:
        log.exception("Error in station_list_options: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/catalog/station-list")
async def station_list_pdf(request: Request):
    """Branded station list PDF.
    Body: { company_name, logo (pasted image as data URL / base64), states?, major_cities?,
            major_cities_position? ("bottom" default | "top"), title?, show_watermark? }
    Returns application/pdf."""
    try:
        data = await request.json()
        pdf = await _run(generate_custom_station_list_pdf, data or {})
        name = re.sub(r"[^A-Za-z0-9]+", "_", (data.get("company_name") or "station_list")).strip("_").lower()
        return Response(content=pdf, media_type="application/pdf",
                        headers={"Content-Disposition": f'inline; filename="station_list_{name}.pdf"'})
    except ValueError as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=400)
    except Exception as e:
        log.exception("Error in station_list_pdf: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/catalog/station-catalog")
async def get_station_catalog_pdf(consignor_name: str = Query(CATALOG_SAMPLE_CONSIGNOR)):
    """Generates the S S Transport station catalog PDF (live city data) on demand, addressed to a customer."""
    try:
        pdf_bytes = await _run(generate_station_catalog_pdf, consignor_name)
        return Response(
            content=pdf_bytes,
            media_type="application/pdf",
            headers={"Content-Disposition": 'inline; filename="station_catalog_v2.pdf"'},
        )
    except Exception as e:
        log.exception("Error in get_station_catalog_pdf: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/catalog/tracking-card")
async def get_tracking_card_pdf(gstin: str = Query(SAMPLE_GSTIN), consignor_name: str = Query(TRACKING_SAMPLE_CONSIGNOR)):
    """One-page tracking QR card for a consignor — links to /tracking/<gstin>."""
    try:
        pdf_bytes = await _run(generate_tracking_card_pdf, gstin, consignor_name)
        return Response(
            content=pdf_bytes,
            media_type="application/pdf",
            headers={"Content-Disposition": 'inline; filename="tracking_card.pdf"'},
        )
    except Exception as e:
        log.exception("Error in get_tracking_card_pdf: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/catalog/tracking-qr")
async def get_tracking_qr(
    gstin: str = Query(None), consignor_id: str = Query(None), name: str = Query(None),
    style: str = Query("card"), format: str = Query("png"), size: int = Query(1000),
    download: bool = Query(False),
):
    """Tracking QR image for a consignor (links to ssmovesecure.com/tracking/<GSTIN>).
    Find the consignor by gstin, consignor_id or name. style=card|plain, format=png|svg."""
    try:
        data, media, c = await _run(generate_tracking_qr, gstin, consignor_id, name, style, format, size)
        ext = "svg" if media == "image/svg+xml" else "png"
        fname = "tracking_qr_%s.%s" % (re.sub(r"[^A-Za-z0-9]+", "_", c["company_name"]).strip("_").lower(), ext)
        return Response(content=data, media_type=media, headers={
            "Content-Disposition": '%s; filename="%s"' % ("attachment" if download else "inline", fname),
            "X-Tracking-Url": c["tracking_url"], "Cache-Control": "public, max-age=3600"})
    except ConsignorNotFound as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=404)
    except ValueError as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=400)
    except Exception as e:
        log.exception("Error in get_tracking_qr: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/catalog/tracking-qr/info")
async def get_tracking_qr_info(gstin: str = Query(None), consignor_id: str = Query(None), name: str = Query(None)):
    """JSON: the consignor, its tracking link and ready-made image URLs (for a preview + download button)."""
    try:
        c = await _run(find_consignor, gstin, consignor_id, name)
        img = "/api/catalog/tracking-qr?gstin=" + c["gst_num"]
        return _response({"status": "success", "data": {
            **c, "tracking_url": tracking_url(c["gst_num"]),
            "card_png": img, "plain_png": img + "&style=plain", "svg": img + "&format=svg",
            "download_png": img + "&download=true"}})
    except ConsignorNotFound as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=404)
    except ValueError as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=400)
    except Exception as e:
        log.exception("Error in get_tracking_qr_info: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


def _party_bill_kwargs(consignor_gst, consignor_name, from_date, to_date, company_gstin,
                       rate_per_kg, min_weight, bilty_charge, bill_no, pickup_labour_rate=PARTY_BILL_PICKUP_RATE):
    return dict(pickup_labour_rate=pickup_labour_rate, consignor_gst=consignor_gst, consignor_name=consignor_name, from_date=from_date,
                to_date=to_date, company_gstin=company_gstin, rate_per_kg=rate_per_kg,
                min_weight=min_weight, bilty_charge=bilty_charge, bill_no=bill_no)


@app.get("/api/bilty/party-freight-bill")
async def party_freight_bill_json(
    consignor_gst: str = Query(None), consignor_name: str = Query(None),
    from_date: str = Query(None), to_date: str = Query(None),
    company_gstin: str = Query(PARTY_BILL_COMPANY_GSTIN),
    rate_per_kg: float = Query(PARTY_BILL_RATE), min_weight: float = Query(PARTY_BILL_MIN_WT),
    bilty_charge: float = Query(PARTY_BILL_BILTY_CHRG), bill_no: str = Query(None),
    pickup_labour_rate: float = Query(PARTY_BILL_PICKUP_RATE),
):
    """Freight bill for one consignor: max(wt, min_weight) x rate_per_kg + bilty_charge per bilty (JSON)."""
    try:
        kw = _party_bill_kwargs(consignor_gst, consignor_name, from_date, to_date, company_gstin,
                                rate_per_kg, min_weight, bilty_charge, bill_no, pickup_labour_rate)
        result = await _run(lambda: build_party_freight_bill(**kw))
        return _response(result)
    except Exception as e:
        log.exception("Error in party_freight_bill_json: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/bilty/party-freight-bill/pdf")
async def party_freight_bill_pdf(
    consignor_gst: str = Query(None), consignor_name: str = Query(None),
    from_date: str = Query(None), to_date: str = Query(None),
    company_gstin: str = Query(PARTY_BILL_COMPANY_GSTIN),
    rate_per_kg: float = Query(PARTY_BILL_RATE), min_weight: float = Query(PARTY_BILL_MIN_WT),
    bilty_charge: float = Query(PARTY_BILL_BILTY_CHRG), bill_no: str = Query(None),
    pickup_labour_rate: float = Query(PARTY_BILL_PICKUP_RATE),
):
    """Same bill as /api/bilty/party-freight-bill, rendered as a PDF."""
    try:
        kw = _party_bill_kwargs(consignor_gst, consignor_name, from_date, to_date, company_gstin,
                                rate_per_kg, min_weight, bilty_charge, bill_no, pickup_labour_rate)
        pdf, res = await _run(lambda: generate_party_freight_bill_pdf(**kw))
        if pdf is None:
            return _response(res)
        fname = res["bill"]["bill_no"].replace("/", "-") + ".pdf"
        return Response(content=pdf, media_type="application/pdf",
                        headers={"Content-Disposition": f'inline; filename="{fname}"'})
    except Exception as e:
        log.exception("Error in party_freight_bill_pdf: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/bilty/party-tracking-sheet/pdf")
async def party_tracking_sheet_pdf(
    consignor_gst: str = Query(None), consignor_name: str = Query(None),
    from_date: str = Query(None), to_date: str = Query(None),
    company_gstin: str = Query(PARTY_BILL_COMPANY_GSTIN), bill_no: str = Query(None),
):
    """Tracking sheet for the same bilties as the party freight bill: dispatch date, transport,
    challan, truck and a QR to each bilty PDF (when one exists)."""
    try:
        kw = _party_bill_kwargs(consignor_gst, consignor_name, from_date, to_date, company_gstin,
                                PARTY_BILL_RATE, PARTY_BILL_MIN_WT, PARTY_BILL_BILTY_CHRG, bill_no)
        pdf, res = await _run(lambda: generate_party_tracking_sheet_pdf(**kw))
        if pdf is None:
            return _response(res)
        fname = "tracking-" + res["bill"]["bill_no"].replace("/", "-") + ".pdf"
        return Response(content=pdf, media_type="application/pdf",
                        headers={"Content-Disposition": f'inline; filename="{fname}"'})
    except Exception as e:
        log.exception("Error in party_tracking_sheet_pdf: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/catalog/rate-list")
async def get_rate_list_pdf(consignor_name: str = Query(SAMPLE_CONSIGNOR)):
    """Professional per-consignor freight rate list PDF, from S S Transport Corporation."""
    try:
        pdf_bytes = await _run(generate_rate_list_pdf, consignor_name, None)
        return Response(
            content=pdf_bytes,
            media_type="application/pdf",
            headers={"Content-Disposition": 'inline; filename="rate_list.pdf"'},
        )
    except Exception as e:
        log.exception("Error in get_rate_list_pdf: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/consignor/bilties")
async def get_consignor_bilties_endpoint(
    consignor_gst: str = Query(...),
    from_date: str = Query(None),
    to_date: str = Query(None),
    page: int = Query(1),
    page_size: int = Query(20),
    gr_no: str = Query(None),
):
    """
    PUBLIC tracking (/tracking/<gstin>): the consignor's bilties with only customer-facing
    details — route, packages, freight, invoice, e-way bill validity, tracking status,
    vehicle, bilty PDF and complaints. No kaat / pf / charges / pohonch / driver data.
    """
    try:
        result = await _run(get_public_consignor_bilties, consignor_gst, from_date, to_date, page, page_size, gr_no)
        return _response(result)
    except Exception as e:
        log.exception("Error in get_consignor_bilties_endpoint: %s", e)
        return JSONResponse(content={"status": "error", "message": "Something went wrong, please try again"}, status_code=500)


@app.get("/api/consignor/bilties/360")
async def get_consignor_bilties_360_endpoint(
    consignor_gst: str = Query(...),
    consignor_name: str = Query(None),
    from_date: str = Query(None),
    to_date: str = Query(None),
    page: int = Query(1),
    page_size: int = Query(50),
):
    """
    STAFF view: every bilty for a consignor with dispatch status, e-way bill validity,
    Part-B history, truck/driver, and bilty-wise-kaat (kaat / pf / pohonch / crossing).
    Not for the public tracking page.
    """
    try:
        result = await _run(get_consignor_bilties, consignor_gst, consignor_name, from_date, to_date, page, page_size)
        return _response(result)
    except Exception as e:
        log.exception("Error in get_consignor_bilties_360_endpoint: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.post("/api/consignor/complaints")
async def consignor_raise_complaint(request: Request):
    """PUBLIC: { consignor_gst, gr_no, category, message, name?, phone } -> ticket number."""
    try:
        return _response(await _run(raise_complaint, await request.json()))
    except Exception as e:
        log.exception("Error in consignor_raise_complaint: %s", e)
        return JSONResponse(content={"status": "error", "message": "Could not register the complaint, please try again"}, status_code=500)


@app.get("/api/consignor/complaints")
async def consignor_list_complaints(consignor_gst: str = Query(...), gr_no: str = Query(None)):
    """PUBLIC: this consignor's complaints with status and the office's reply."""
    try:
        return _response(await _run(list_public_complaints, consignor_gst, gr_no))
    except Exception as e:
        log.exception("Error in consignor_list_complaints: %s", e)
        return JSONResponse(content={"status": "error", "message": "Something went wrong, please try again"}, status_code=500)


@app.get("/api/ewaybill/challan-bulk")
async def get_ewaybill_challan_bulk(challan_no: str = Query(None)):
    """
    Every EWB on a challan, read from our own validation cache
    (ewb_validations) — no live Masters India/NIC call — for
    printing/consolidating the whole challan's e-way bills into a single
    PDF instead of one-at-a-time. Run "Validate All" on the challan first
    if any EWBs come back "not_validated".
    """
    try:
        if not challan_no:
            return JSONResponse(
                content={"status": "error", "message": "Missing required parameter: challan_no"},
                status_code=400,
            )
        result = await _run(get_challan_ewaybills_bulk, challan_no)
        return _response(result)
    except Exception as e:
        log.exception("Error in get_ewaybill_challan_bulk: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.post("/api/consolidated-ewaybill")
async def consolidated_ewaybill_endpoint(request: Request):
    try:
        data = await request.json()
        if not data:
            return JSONResponse(content={"status": "error", "message": "No data provided"}, status_code=400)
        result = await _run(create_consolidated_ewaybill, data)
        return _response(result)
    except Exception as e:
        log.exception("Error in consolidated_ewaybill: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.post("/api/refresh-token")
async def refresh_token():
    try:
        token = get_jwt_token()
        if token:
            return JSONResponse(
                content={"status": "success", "message": "JWT token refreshed successfully", "token": token},
                status_code=200,
            )
        return JSONResponse(content={"status": "error", "message": "Failed to refresh JWT token"}, status_code=500)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Error: {str(e)}"}, status_code=500)


@app.post("/api/transporter-update")
async def transporter_update(request: Request):
    try:
        data = await request.json()
        if not data:
            return JSONResponse(content={"status": "error", "message": "No data provided"}, status_code=400)

        required_fields = ['user_gstin', 'eway_bill_number', 'transporter_id', 'transporter_name']
        missing_fields = [f for f in required_fields if f not in data]
        if missing_fields:
            return JSONResponse(
                content={"status": "error", "message": f"Missing required fields: {', '.join(missing_fields)}"},
                status_code=400,
            )

        result = await _run(
            lambda: update_transporter_id(
                user_gstin=data['user_gstin'],
                eway_bill_number=data['eway_bill_number'],
                transporter_id=data['transporter_id'],
                transporter_name=data['transporter_name'],
            )
        )
        return _response(result)
    except Exception as e:
        log.exception("Error in transporter_update: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.post("/api/transporter-update-with-pdf")
async def transporter_update_with_pdf(request: Request):
    try:
        data = await request.json()
        if not data:
            return JSONResponse(content={"status": "error", "message": "No data provided"}, status_code=400)

        required_fields = ['user_gstin', 'eway_bill_number', 'transporter_id', 'transporter_name']
        missing_fields = [f for f in required_fields if f not in data]
        if missing_fields:
            return JSONResponse(
                content={"status": "error", "message": f"Missing required fields: {', '.join(missing_fields)}"},
                status_code=400,
            )

        result = await _run(
            lambda: update_transporter_and_get_pdf(
                user_gstin=data['user_gstin'],
                eway_bill_number=data['eway_bill_number'],
                transporter_id=data['transporter_id'],
                transporter_name=data['transporter_name'],
            )
        )
        return _response(result)
    except Exception as e:
        log.exception("Error in transporter_update_with_pdf: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


SS_MOVESECURE_GSTIN = "09ABUCS5202J1ZV"
SS_TRANSPORT_GSTIN = "09COVPS5556J1ZT"
SS_TRANSPORT_NAME = "S S TRANSPORT CORPORATION"


@app.post("/api/ewaybill/transfer-to-ss-transport")
async def transfer_to_ss_transport(request: Request):
    """
    Transfer e-way bill(s) from SS MOVESECURE LOGISTICS (current transporter)
    to S S TRANSPORT CORPORATION (09COVPS5556J1ZT).

    Body: {"eway_bill_number": "481804467363"}
       or {"eway_bill_numbers": ["481804467363", ...]}
    Optional: "from_gstin" (default 09ABUCS5202J1ZV — the GSTIN that is
    currently the transporter and makes the update).
    """
    try:
        data = await request.json()
        if not data:
            return JSONResponse(content={"status": "error", "message": "No data provided"}, status_code=400)

        raw = data.get("eway_bill_numbers") or [data.get("eway_bill_number")]
        numbers = [re.sub(r"\D", "", str(n)) for n in raw if n]
        numbers = [n for n in numbers if n]
        if not numbers:
            return JSONResponse(
                content={"status": "error", "message": "Provide eway_bill_number or eway_bill_numbers"},
                status_code=400,
            )
        bad = [n for n in numbers if len(n) != 12]
        if bad:
            return JSONResponse(
                content={"status": "error", "message": f"E-way bill number must be 12 digits: {', '.join(bad)}"},
                status_code=400,
            )
        from_gstin = str(data.get("from_gstin") or SS_MOVESECURE_GSTIN).strip().upper()

        results = []
        for n in numbers:
            r = await _run(
                lambda n=n: update_transporter_and_get_pdf(
                    user_gstin=from_gstin,
                    eway_bill_number=n,
                    transporter_id=SS_TRANSPORT_GSTIN,
                    transporter_name=SS_TRANSPORT_NAME,
                )
            )
            r = dict(r)
            r["eway_bill_number"] = n
            results.append(r)

        if len(results) == 1:
            single = results[0]
            single.update({"from_gstin": from_gstin, "to_gstin": SS_TRANSPORT_GSTIN, "to_name": SS_TRANSPORT_NAME})
            return _response(single)

        ok = sum(1 for r in results if r.get("status") == "success")
        return JSONResponse(
            content={
                "status": "success" if ok == len(results) else ("partial" if ok else "error"),
                "message": f"{ok}/{len(results)} e-way bills transferred to {SS_TRANSPORT_NAME}",
                "from_gstin": from_gstin,
                "to_gstin": SS_TRANSPORT_GSTIN,
                "results": results,
            },
            status_code=200 if ok else 400,
        )
    except Exception as e:
        log.exception("Error in transfer_to_ss_transport: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.api_route("/api/ewaybill/transfer-challan-to-ss-transport", methods=["GET", "POST"])
async def transfer_challan_to_ss_transport(request: Request):
    """
    Transfer every SS MOVESECURE e-way bill on a challan to S S TRANSPORT CORPORATION.

    POST body: {"challan_no": "0420"}   (optional: "dry_run": true, "from_gstin")
    GET:       /api/ewaybill/transfer-challan-to-ss-transport?challan_no=0420&dry_run=true
    Picks bilties on the challan (transit_details) whose company is SS Movesecure,
    skips cancelled bilties, and updates the transporter of each e-way bill.
    """
    try:
        data = dict(request.query_params)
        if request.method == "POST":
            try:
                data.update(await request.json() or {})
            except Exception:
                pass
        dry = str(data.get("dry_run", "")).lower() in ("1", "true", "yes")
        from_gstin = str(data.get("from_gstin") or SS_MOVESECURE_GSTIN).strip().upper()
        # no 30 s cap here: a full challan can hold 50+ e-way bills
        result = await asyncio.to_thread(transfer_challan_ewbs_to_ss_transport,
                                         data.get("challan_no"), from_gstin, dry)
        code = result.pop("status_code", 200 if result.get("status") in ("success", "partial") else 500)
        return JSONResponse(content=result, status_code=code)
    except Exception as e:
        log.exception("Error in transfer_challan_to_ss_transport: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.post("/api/extend-ewaybill")
async def extend_ewaybill(request: Request):
    try:
        data = await request.json()
        if not data:
            return JSONResponse(content={"status": "error", "message": "No data provided"}, status_code=400)
        result = await _run(extend_ewaybill_validity, data)
        return _response(result)
    except Exception as e:
        log.exception("Error in extend_ewaybill: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/distance")
async def distance(fromPincode: str = Query(None), toPincode: str = Query(None)):
    try:
        if not fromPincode or not toPincode:
            return JSONResponse(
                content={"status": "error", "message": "Missing required query parameters: fromPincode and toPincode"},
                status_code=400,
            )
        result = await _run(get_distance, fromPincode, toPincode)
        return _response(result)
    except Exception as e:
        log.exception("Error in distance: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/gstin-details")
async def gstin_details(userGstin: str = Query(None), gstin: str = Query(None)):
    try:
        if not userGstin or not gstin:
            return JSONResponse(
                content={"status": "error", "message": "Missing required query parameters: userGstin and gstin"},
                status_code=400,
            )
        result = await _run(get_gstin_details, userGstin, gstin)
        return _response(result)
    except Exception as e:
        log.exception("Error in gstin_details: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/transporter-details")
async def transporter_details(userGstin: str = Query(None), gstin: str = Query(None)):
    try:
        if not userGstin or not gstin:
            return JSONResponse(
                content={"status": "error", "message": "Missing required query parameters: userGstin and gstin"},
                status_code=400,
            )
        result = await _run(get_transporter_details, userGstin, gstin)
        return _response(result)
    except Exception as e:
        log.exception("Error in transporter_details: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.post("/api/generate-ewaybill")
async def generate_ewaybill_endpoint(request: Request):
    try:
        data = await request.json()
        if not data:
            return JSONResponse(content={"status": "error", "message": "No data provided"}, status_code=400)
        result = await _run(generate_ewaybill, data)
        return _response(result)
    except Exception as e:
        log.exception("Error in generate_ewaybill: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.post("/api/generate-delivery-challan")
async def generate_delivery_challan_endpoint(request: Request):
    """
    Generate a Delivery Challan EWB with pre-set defaults:
      document_type        = Delivery Challan
      sub_supply_type      = Others
      sub_supply_description = auto-generated from document_number

    Caller only needs to supply parties, amounts, items, and transport fields.
    """
    try:
        data = await request.json()
        if not data:
            return JSONResponse(content={"status": "error", "message": "No data provided"}, status_code=400)
        result = await _run(generate_delivery_challan_ewaybill, data)
        return _response(result)
    except Exception as e:
        log.exception("Error in generate_delivery_challan: %s", e)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


# ============================================================
# BILTY ENDPOINTS - Server-side validated bilty operations
# ============================================================


@app.post("/api/bilty/whatsapp/{gr_no}")
async def bilty_send_whatsapp(request: Request, gr_no: str = Path(...), wait: bool = Query(False)):
    """Send the 'first booking' WhatsApp for a saved bilty, built server-side (no 422s).
    Body (optional): { "numbers": ["98xxxxxxxx", ...] } to send to specific numbers instead.
    Default: answers at once and sends in the background — the provider takes 2-5 s per call
    and the print modal must not wait for it. ?wait=true waits and returns the provider result."""
    try:
        data = {}
        try:
            data = await request.json()
        except Exception:
            pass
        from services.bilty.bilty_notification_service import send_booking_message_for_gr
        from services.thread_pool import shared_pool
        numbers = (data or {}).get("numbers")
        if not wait:
            def _bg():
                res = send_booking_message_for_gr(gr_no, numbers)
                if res.get("status") != "success":
                    log.warning("WhatsApp resend for %s failed: %s", gr_no, res.get("message"))
            shared_pool.submit(_bg)
            return JSONResponse(content={"status": "success", "queued": True, "gr_no": gr_no,
                                         "message": "WhatsApp is being sent in the background"}, status_code=202)
        return _response(await _run(send_booking_message_for_gr, gr_no, numbers))
    except Exception as e:
        log.exception("Error in bilty_send_whatsapp: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/bilty/reference-data")
async def bilty_reference_data(branch_id: str = Query(None), user_id: str = Query(None)):
    try:
        if not branch_id or not user_id:
            return JSONResponse(
                content={"status": "error", "message": "Missing required parameters: branch_id and user_id"},
                status_code=400,
            )
        result = await _run(get_reference_data, branch_id, user_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.post("/api/bilty/save")
async def bilty_save(request: Request):
    try:
        data = await request.json()
        if not data:
            return JSONResponse(content={"status": "error", "message": "No data provided"}, status_code=400)
        result = await _run(save_bilty, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


# ============================================================
# RATE ENDPOINTS - Consignor profile rates & default rates
# ============================================================


@app.get("/api/bilty/rates/consignor/{consignor_id}")
async def consignor_rates(consignor_id: str = Path(...)):
    """Fetch all active rate profiles for a consignor (from consignor_bilty_profile)."""
    try:
        result = await _run(get_consignor_rates, consignor_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/bilty/rates/default")
async def default_rates(branch_id: str = Query(...)):
    """Fetch default city-wise rates for a branch (from rates table)."""
    try:
        result = await _run(get_default_rates, branch_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/bilty/rates/all")
async def all_rates(consignor_id: str = Query(...), branch_id: str = Query(...)):
    """Fetch both consignor-specific and default rates in parallel."""
    try:
        result = await _run(get_all_rates, consignor_id, branch_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/bilty/calculate/dd")
async def bilty_calculate_dd(
    consignor_id: str = Query(..., description="Consignor UUID"),
    destination_city_id: str = Query(..., description="Destination city UUID (destination_station_id)"),
    weight: float = Query(..., description="Gross weight in kg"),
    no_of_pkg: int = Query(..., description="Number of packages (nag)"),
):
    """
    Calculate door-delivery charge from the consignor bilty profile.

    Logic:
      1. Look up active consignor_bilty_profile row for consignor + destination city.
      2. If dd_charge_per_kg > 0  →  dd = dd_charge_per_kg × weight
         elif dd_charge_per_nag > 0 →  dd = dd_charge_per_nag × no_of_pkg
         else                        →  dd = 0
      3. Apply minimum of 150:  dd_charge = max(dd, 150)

    Returns dd_charge, raw_calculated, basis, per-unit rates, and profile_id.
    """
    try:
        result = await _run(calculate_dd_charge, consignor_id, destination_city_id, weight, no_of_pkg)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


# ============================================================
# RATE ENDPOINTS - Consignee profile rates & default rates
# ============================================================


@app.get("/api/bilty/rates/consignee/{consignee_id}")
async def consignee_rates(consignee_id: str = Path(...)):
    """Fetch all active rate profiles for a consignee (from consignee_bilty_profile)."""
    try:
        result = await _run(get_consignee_rates, consignee_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/bilty/rates/default/consignee")
async def default_rates_consignee(branch_id: str = Query(...)):
    """Fetch default city-wise rates for a branch (from rates table)."""
    try:
        result = await _run(get_consignee_default_rates, branch_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/bilty/rates/all/consignee")
async def all_rates_consignee(consignee_id: str = Query(...), branch_id: str = Query(...)):
    """Fetch both consignee-specific and default rates in parallel."""
    try:
        result = await _run(get_all_consignee_rates, consignee_id, branch_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


# ============================================================
# COMPANY KAAT REPORT - Public GR + kaat + dispatch + receiving report
# ============================================================


@app.get("/api/bilty/company-kaat-report")
async def company_kaat_report(
    company: str = Query("RGT", description="Consignor/consignee name filter, e.g. 'RGT' matches 'RGT Logistics'"),
    search: str = Query(None, description="Extra free-text filter over gr_no, consignor, consignee, pvt_marks, contents"),
    from_date: str = Query(None, description="bilty_date/created_at >= this date (YYYY-MM-DD)"),
    to_date: str = Query(None, description="bilty_date/created_at <= this date (YYYY-MM-DD)"),
    page: int = Query(1),
    page_size: int = Query(50),
):
    """
    Public, unauthenticated report: every GR (regular bilty + manual
    station bilty) whose consignor/consignee name contains `company`,
    enriched with kaat details, dispatch date (from challan), and
    receiving/delivery details (POD + transit). Supports free-text
    search and pagination so any external site can query it directly.
    """
    try:
        result = await _run(get_company_kaat_report, company, search, from_date, to_date, page, page_size)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/bilty/calculate/dd/consignee")
async def bilty_calculate_dd_consignee(
    consignee_id: str = Query(..., description="Consignee UUID"),
    destination_city_id: str = Query(..., description="Destination city UUID (destination_station_id)"),
    weight: float = Query(..., description="Gross weight in kg"),
    no_of_pkg: int = Query(..., description="Number of packages (nag)"),
):
    """
    Calculate door-delivery charge from the consignee bilty profile.

    Logic:
      1. Look up active consignee_bilty_profile row for consignee + destination city.
      2. If dd_charge_per_kg > 0  →  dd = dd_charge_per_kg × weight
         elif dd_charge_per_nag > 0 →  dd = dd_charge_per_nag × no_of_pkg
         else                        →  dd = 0
      3. Apply minimum of 150:  dd_charge = max(dd, 150)

    Returns dd_charge, raw_calculated, basis, per-unit rates, and profile_id.
    """
    try:
        result = await _run(calculate_consignee_dd_charge, consignee_id, destination_city_id, weight, no_of_pkg)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


# ============================================================
# BULK RATE ENDPOINTS - Set one rate for a consignor/consignee
# across every station in one call (with optional exclusions)
# ============================================================


@app.get("/api/bilty/rates/consignor/{consignor_id}/stations")
async def consignor_rate_stations(consignor_id: str = Path(...)):
    """Every station + whether this consignor already has a rate profile for it."""
    try:
        result = await _run(list_stations_for_owner, "consignor_bilty_profile", "consignor_id", consignor_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/bilty/rates/consignee/{consignee_id}/stations")
async def consignee_rate_stations(consignee_id: str = Path(...)):
    """Every station + whether this consignee already has a rate profile for it."""
    try:
        result = await _run(list_stations_for_owner, "consignee_bilty_profile", "consignee_id", consignee_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.post("/api/bilty/rates/consignor/bulk-set")
async def consignor_rate_bulk_set(request: Request):
    """
    Set ONE rate for a consignor across a set of stations.

    Body:
      consignor_id (required), rate (required), rate_unit ('PER_KG'|'PER_NAG', default 'PER_NAG'),
      scope ('all'|'worked_with', default 'all') — 'all' = every station in
        the system (the original behavior); 'worked_with' = ONLY stations
        this consignor has actual shipment history to (matched by GSTIN,
        falling back to name) — use this for "set my rate for the stations
        I actually ship to" instead of manufacturing a rate row for every
        station whether or not this consignor has ever used it,
      exclude_city_ids (list of uuid, optional), exclude_city_names (list of str, optional),
      created_by (uuid, optional), plus any bulk-appliable field (default_payment_mode,
      labour_rate, labour_unit, dd_charge_per_kg, dd_charge_per_nag, local_charge_per_nag,
      bilty_charge, transport_name, transport_gst, is_active, ...).

    Updates the existing profile row for a station if one exists, otherwise creates it.
    """
    try:
        body = await request.json()
        consignor_id = body.get("consignor_id")
        rate = body.get("rate")
        rate_unit = body.get("rate_unit", "PER_NAG")
        scope = body.get("scope", "all")
        exclude_city_ids = body.get("exclude_city_ids")
        exclude_city_names = body.get("exclude_city_names")
        created_by = body.get("created_by")
        extra_fields = {
            k: v for k, v in body.items()
            if k not in ("consignor_id", "rate", "rate_unit", "scope", "exclude_city_ids", "exclude_city_names", "created_by")
        }
        result = await _run(
            bulk_set_rate, "consignor_bilty_profile", "consignor_id", consignor_id,
            rate, rate_unit, exclude_city_ids, exclude_city_names, extra_fields, created_by, scope,
        )
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.post("/api/bilty/rates/consignee/bulk-set")
async def consignee_rate_bulk_set(request: Request):
    """Same as /api/bilty/rates/consignor/bulk-set but for a consignee
    (body uses consignee_id). Same scope ('all'|'worked_with') support."""
    try:
        body = await request.json()
        consignee_id = body.get("consignee_id")
        rate = body.get("rate")
        rate_unit = body.get("rate_unit", "PER_NAG")
        scope = body.get("scope", "all")
        exclude_city_ids = body.get("exclude_city_ids")
        exclude_city_names = body.get("exclude_city_names")
        created_by = body.get("created_by")
        extra_fields = {
            k: v for k, v in body.items()
            if k not in ("consignee_id", "rate", "rate_unit", "scope", "exclude_city_ids", "exclude_city_names", "created_by")
        }
        result = await _run(
            bulk_set_rate, "consignee_bilty_profile", "consignee_id", consignee_id,
            rate, rate_unit, exclude_city_ids, exclude_city_names, extra_fields, created_by, scope,
        )
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


# ============================================================
# GR RESERVATION ENDPOINTS - Atomic GR number management
# ============================================================


@app.get("/api/bilty/gr/next-available")
async def gr_next_available(
    bill_book_id: str = Query(...),
    branch_id: str = Query(...),
    count: int = Query(5),
):
    """Get next N available GR numbers (skips reserved + used)."""
    try:
        result = await _run(get_next_available_grs, bill_book_id, branch_id, count)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/bilty/gr/reserve")
async def gr_reserve(request: Request):
    """Reserve the next available GR or a specific GR number."""
    try:
        data = await request.json()
        for f in ["bill_book_id", "branch_id", "user_id", "user_name"]:
            if not data.get(f):
                return JSONResponse(content={"status": "error", "message": f"Missing field: {f}"}, status_code=400)
        result = await _run(
            reserve_gr,
            data["bill_book_id"], data["branch_id"],
            data["user_id"], data["user_name"],
            data.get("gr_number"),  # optional — specific number
        )
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/bilty/gr/release/{reservation_id}")
async def gr_release(request: Request, reservation_id: str = Path(...)):
    """Release a reservation (user no longer needs it)."""
    try:
        data = await request.json()
        if not data.get("user_id"):
            return JSONResponse(content={"status": "error", "message": "Missing user_id"}, status_code=400)
        result = await _run(release_reservation, reservation_id, data["user_id"])
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/bilty/gr/complete/{reservation_id}")
async def gr_complete(request: Request, reservation_id: str = Path(...)):
    """Complete a reservation after bilty save — marks used + advances current_number."""
    try:
        data = await request.json()
        if not data.get("user_id"):
            return JSONResponse(content={"status": "error", "message": "Missing user_id"}, status_code=400)
        result = await _run(complete_reservation, reservation_id, data["user_id"])
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/bilty/gr/extend/{reservation_id}")
async def gr_extend(request: Request, reservation_id: str = Path(...)):
    """Heartbeat — extend reservation TTL by 30 more minutes."""
    try:
        data = await request.json()
        if not data.get("user_id"):
            return JSONResponse(content={"status": "error", "message": "Missing user_id"}, status_code=400)
        result = await _run(extend_reservation, reservation_id, data["user_id"])
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/bilty/gr/status/{branch_id}")
async def gr_status(branch_id: str = Path(...), bill_book_id: str = Query(None)):
    """Live status: all active reservations + recent bilties for a branch."""
    try:
        result = await _run(get_branch_gr_status, branch_id, bill_book_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/bilty/gr/release-all")
async def gr_release_all(request: Request):
    """Release ALL reservations for a user in a branch (logout / page close)."""
    try:
        data = await request.json()
        for f in ["user_id", "branch_id"]:
            if not data.get(f):
                return JSONResponse(content={"status": "error", "message": f"Missing field: {f}"}, status_code=400)
        result = await _run(release_all_user_reservations, data["user_id"], data["branch_id"])
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/bilty/gr/fix-sequence")
async def gr_fix_sequence(request: Request):
    """Fix bill book current_number — auto-detect or manually set."""
    try:
        data = await request.json()
        if not data.get("bill_book_id"):
            return JSONResponse(content={"status": "error", "message": "Missing bill_book_id"}, status_code=400)
        result = await _run(fix_gr_sequence, data["bill_book_id"], data.get("correct_number"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/bilty/gr/cleanup")
async def gr_cleanup(request: Request):
    """Expire stale reservations. Can be called periodically or on-demand."""
    try:
        data = await request.json() if await request.body() else {}
        result = await _run(cleanup_expired_reservations, data.get("branch_id"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/bilty/gr/validate/{bill_book_id}")
async def gr_validate_bill_book(bill_book_id: str = Path(...)):
    """Validate & auto-correct bill book current_number. Call on every bill book load/edit."""
    try:
        result = await _run(validate_bill_book, bill_book_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ============================================================
# MASTER DATA CRUD — cities, transports, consignors, consignees, rates
# ============================================================


@app.get("/api/bilty/master/{entity}")
async def master_list(
    entity: str = Path(...),
    page: int = Query(1),
    page_size: int = Query(40),
    search: str = Query(None),
    branch_id: str = Query(None),
    city_id: str = Query(None),
    consignor_id: str = Query(None),
):
    """Paginated list. 40 rows/page. Pass search for text filter."""
    try:
        filters = {}
        if branch_id:
            filters["branch_id"] = branch_id
        if city_id:
            filters["city_id"] = city_id
        if consignor_id:
            filters["consignor_id"] = consignor_id
        result = await _run(list_records, entity, page, page_size, search, filters if filters else None)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/bilty/master/{entity}/{record_id}")
async def master_get(entity: str = Path(...), record_id: str = Path(...)):
    """Get a single record by ID."""
    try:
        result = await _run(get_record, entity, record_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/bilty/master/{entity}")
async def master_create(request: Request, entity: str = Path(...)):
    """Create a single record."""
    try:
        data = await request.json()
        user_id = data.pop("user_id", None)
        result = await _run(create_record, entity, data, user_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/bilty/master/{entity}/{record_id}")
async def master_update(request: Request, entity: str = Path(...), record_id: str = Path(...)):
    """Update a single record."""
    try:
        data = await request.json()
        user_id = data.pop("user_id", None)
        result = await _run(update_record, entity, record_id, data, user_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/bilty/master/{entity}/{record_id}")
async def master_delete(entity: str = Path(...), record_id: str = Path(...)):
    """Delete a single record."""
    try:
        result = await _run(delete_record, entity, record_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/bilty/master/{entity}/bulk-create")
async def master_bulk_create(request: Request, entity: str = Path(...)):
    """Create multiple records at once."""
    try:
        data = await request.json()
        user_id = data.get("user_id")
        records = data.get("records", [])
        if not records:
            return JSONResponse(content={"status": "error", "message": "records array is required"}, status_code=400)
        result = await _run(bulk_create, entity, records, user_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/bilty/master/{entity}/bulk-update")
async def master_bulk_update(request: Request, entity: str = Path(...)):
    """Update multiple records. Each item must have 'id' + fields to change."""
    try:
        data = await request.json()
        user_id = data.get("user_id")
        updates = data.get("updates", [])
        if not updates:
            return JSONResponse(content={"status": "error", "message": "updates array is required"}, status_code=400)
        result = await _run(bulk_update, entity, updates, user_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/bilty/master/{entity}/bulk-delete")
async def master_bulk_delete(request: Request, entity: str = Path(...)):
    """Delete multiple records by IDs."""
    try:
        data = await request.json()
        ids = data.get("ids", [])
        if not ids:
            return JSONResponse(content={"status": "error", "message": "ids array is required"}, status_code=400)
        result = await _run(bulk_delete, entity, ids)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/directory/lookup")
async def directory_lookup(search: str = Query(None), limit: int = Query(200)):
    """
    One fast, unpaginated call for dropdown/autocomplete pickers — cities,
    transports (with their city), and transport phone numbers. Pass
    `search` to filter all three by the same text (city name, transport
    name, or mobile number) instead of returning everything.
    """
    try:
        result = await _run(get_directory, search, limit)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ============================================================
# CITY-STATE MANAGEMENT
# ============================================================

@app.put("/api/master/cities/{city_id}/assign-state")
async def city_assign_state(request: Request, city_id: str = Path(...)):
    """Assign a state to a single city by state_id."""
    try:
        data = await request.json()
        state_id = data.get("state_id")
        user_id = data.get("user_id")
        if not state_id:
            return JSONResponse(content={"status": "error", "message": "state_id is required"}, status_code=400)
        result = await _run(assign_state_to_city, city_id, state_id, user_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/master/cities/bulk-assign-state")
async def city_bulk_assign_state(request: Request):
    """Bulk assign states to cities. Body: { user_id, updates: [{city_id, state_id}] }"""
    try:
        data = await request.json()
        updates = data.get("updates", [])
        user_id = data.get("user_id")
        if not updates:
            return JSONResponse(content={"status": "error", "message": "updates array is required"}, status_code=400)
        result = await _run(bulk_assign_state_to_cities, updates, user_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ============================================================
# CHALLAN & TRANSIT MANAGEMENT
# ============================================================


# ── Challan Books ─────────────────────────────────────────────

@app.get("/api/challan/books")
async def challan_books_list(
    branch_id: str = Query(None),
    active_only: bool = Query(False),
    page: int = Query(1),
    page_size: int = Query(40),
):
    try:
        result = await _run(list_challan_books, branch_id, active_only, page, page_size)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/challan/books/{book_id}")
async def challan_book_get(book_id: str = Path(...)):
    try:
        result = await _run(get_challan_book, book_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/challan/books")
async def challan_book_create(request: Request):
    try:
        data = await request.json()
        result = await _run(create_challan_book, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/challan/books/{book_id}")
async def challan_book_update(request: Request, book_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(update_challan_book, book_id, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Challans ──────────────────────────────────────────────────

@app.get("/api/challan/init")
async def challan_init(
    branch_id: str = Query(...),
):
    try:
        result = await _run(get_challan_init, branch_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/challan/list")
async def challans_list(
    branch_id: str = Query(None),
    is_dispatched: bool = Query(None),
    page: int = Query(1),
    page_size: int = Query(40),
    search: str = Query(None),
):
    try:
        result = await _run(list_challans, branch_id, is_dispatched, page, page_size, search)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/challan/create")
async def challan_create(request: Request):
    try:
        data = await request.json()
        result = await _run(create_challan, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Transit (bilty ↔ challan assignments) ─────────────────────

@app.get("/api/challan/transit/available")
async def transit_available(
    page: int = Query(1),
    page_size: int = Query(50),
    search: str = Query(None),
    payment_mode: str = Query(None),
    city_id: str = Query(None),
    source: str = Query(None),
    branch_id: str = Query(None),
):
    try:
        result = await _run(get_available_bilties, page, page_size, search, payment_mode, city_id, source, branch_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/challan/transit/bilties/{challan_no}")
async def transit_bilties(
    challan_no: str = Path(...),
    page: int = Query(1),
    page_size: int = Query(10000),
    search: str = Query(None),
):
    try:
        result = await _run(get_transit_bilties, challan_no, page, page_size, search)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/challan/transit/stats/{challan_no}")
async def transit_stats(challan_no: str = Path(...)):
    try:
        result = await _run(get_challan_stats, challan_no)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/challan/transit/add")
async def transit_add(request: Request):
    try:
        data = await request.json()
        result = await _run(add_to_transit, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/challan/transit/remove/{transit_id}")
async def transit_remove(transit_id: str = Path(...)):
    try:
        result = await _run(remove_from_transit, transit_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/challan/transit/bulk-remove")
async def transit_bulk_remove(request: Request):
    try:
        data = await request.json()
        result = await _run(bulk_remove_from_transit, data.get("transit_ids", []), data.get("challan_id"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/challan/transit/delivery-status")
async def transit_delivery_status(request: Request):
    try:
        data = await request.json()
        result = await _run(bulk_update_delivery_status, data.get("updates", []), data.get("user_id"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/challan/transit/delivery")
async def transit_delivery_list(
    branch_id: str = Query(None),
    is_delivered: bool = Query(None, description="Omit for all, false for pending, true for delivered"),
    search: str = Query(None, description="Matches gr_no or challan_no"),
    station_name: str = Query(None, description="e.g. 'KANPUR' or 'KNP' — filters to bilties actually DESTINED there, not just routed through branch_id's hub"),
    exclude_series: str = Query("B", description="Comma-separated challan_no prefixes to drop entirely — defaults to 'B' (hidden by default); pass '' to see everything"),
    page: int = Query(1),
    page_size: int = Query(50),
):
    """Delivery Management page — list transit rows filtered by delivery
    status. Pass is_delivered=false for the 'needs action' view.

    branch_id alone filters by which HUB a bilty transits through — NOT
    its actual destination (a bilty routed through Kanpur can still be
    headed to Banaras for onward forwarding). Add station_name to also
    require the bilty's real destination city match — that's what a
    "KNP Delivery" screen actually wants. Add exclude_series to drop an
    entire challan series (e.g. B-series) regardless of source table."""
    try:
        result = await _run(list_delivery_status, branch_id, is_delivered, search, station_name, exclude_series, page, page_size)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/challan/transit/{transit_id}/deliver")
async def transit_mark_delivered(request: Request, transit_id: str = Path(...)):
    """Mark ONE transit row delivered — the inline action button on the
    Delivery Management page. Body (optional): { user_id, remarks }."""
    try:
        data = await request.json() if await request.body() else {}
        result = await _run(mark_delivered, transit_id, data.get("user_id"), data.get("remarks"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/challan/transit/{transit_id}/undeliver")
async def transit_mark_undelivered(request: Request, transit_id: str = Path(...)):
    """Revert a row marked delivered by mistake. Body (optional): { user_id, remarks }."""
    try:
        data = await request.json() if await request.body() else {}
        result = await _run(unmark_delivered, transit_id, data.get("user_id"), data.get("remarks"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Truck Trips  (static routes FIRST, then /{trip_id} dynamic routes) ───────

@app.get("/api/truck-trips/init")
async def truck_trip_init(branch_id: str = Query(None)):
    """Modal page-load: trucks + staff + unlinked challans in one call."""
    try:
        result = await _run(get_trip_init, branch_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/truck-trips/create-with-challans")
async def truck_trip_create_with_challans(request: Request):
    """Atomic: create a trip and link challans in a single request."""
    try:
        data = await request.json()
        result = await _run(create_trip_with_challans, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/truck-trips")
async def truck_trips_list(
    branch_id: str = Query(None),
    truck_id:  str = Query(None),
    status:    str = Query(None),
    page:      int = Query(1),
    page_size: int = Query(40),
    search:    str = Query(None),
):
    try:
        result = await _run(list_trips, branch_id, truck_id, status, page, page_size, search)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/truck-trips")
async def truck_trip_create(request: Request):
    try:
        data = await request.json()
        result = await _run(create_trip, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/truck-trips/{trip_id}")
async def truck_trip_get(trip_id: str = Path(...)):
    try:
        result = await _run(get_trip, trip_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/truck-trips/{trip_id}")
async def truck_trip_update(request: Request, trip_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(update_trip, trip_id, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/truck-trips/{trip_id}")
async def truck_trip_delete(trip_id: str = Path(...)):
    try:
        result = await _run(delete_trip, trip_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/truck-trips/{trip_id}/dispatch")
async def truck_trip_dispatch(request: Request, trip_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(dispatch_trip, trip_id, data.get("user_id"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/truck-trips/{trip_id}/receive")
async def truck_trip_receive(request: Request, trip_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(receive_trip, trip_id, data.get("user_id"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/truck-trips/{trip_id}/link-challans")
async def truck_trip_link_challans(request: Request, trip_id: str = Path(...)):
    try:
        data = await request.json()
        challan_ids = data.get("challan_ids", [])
        result = await _run(link_challans, trip_id, challan_ids, data.get("user_id"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/truck-trips/{trip_id}/unlink-challan/{challan_id}")
async def truck_trip_unlink_challan(trip_id: str = Path(...), challan_id: str = Path(...)):
    try:
        result = await _run(unlink_challan, trip_id, challan_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/truck-trips/{trip_id}/add-challan/{challan_id}")
async def truck_trip_add_single_challan(
    request: Request,
    trip_id: str = Path(...),
    challan_id: str = Path(...),
):
    """Add one specific challan to an existing trip."""
    try:
        data = {}
        try:
            data = await request.json()
        except Exception:
            pass
        result = await _run(add_challan_to_trip, trip_id, challan_id, data.get("user_id"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Staff ─────────────────────────────────────────────────────────────────────

@app.get("/api/staff")
async def staff_list(
    post:        str  = Query(None),
    active_only: bool = Query(True),
    search:      str  = Query(None),
    page:        int  = Query(1),
    page_size:   int  = Query(100),
):
    try:
        result = await _run(list_staff, post, active_only, search, page, page_size)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/staff/{staff_id}")
async def staff_get(staff_id: str = Path(...)):
    try:
        result = await _run(get_staff_member, staff_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/staff")
async def staff_create(request: Request):
    try:
        data = await request.json()
        result = await _run(create_staff, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/staff/{staff_id}")
async def staff_update(request: Request, staff_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(update_staff, staff_id, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/staff/{staff_id}")
async def staff_deactivate(staff_id: str = Path(...)):
    try:
        result = await _run(deactivate_staff, staff_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Trucks ────────────────────────────────────────────────────────────────────

@app.get("/api/trucks")
async def trucks_list(
    active_only:    bool = Query(True),
    available_only: bool = Query(False),
    search:         str  = Query(None),
    page:           int  = Query(1),
    page_size:      int  = Query(100),
):
    try:
        result = await _run(list_trucks, active_only, available_only, search, page, page_size)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/trucks/{truck_id}")
async def truck_get(truck_id: str = Path(...)):
    try:
        result = await _run(get_truck, truck_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Crossing Bill (static routes first, then /{bill_id}) ─────────────────────

@app.get("/api/crossing-bill/pohonch")
async def crossing_bill_pohonch(
    transport_gstin: str = Query(None),
    transport_name:  str = Query(None),
    transport_id:    str = Query(None),
    from_date:       str = Query(None),
    to_date:         str = Query(None),
):
    """Return unbilled pohonch eligible for a new crossing bill."""
    try:
        result = await _run(get_unbilled_pohonch, transport_gstin, transport_name, transport_id, from_date, to_date)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/crossing-bill/nil-bilties")
async def crossing_bill_nil_bilties(
    transport_gstin: str = Query(...),
    from_date:       str = Query(...),
    to_date:         str = Query(...),
    station_name:    str = Query(None),
):
    """
    Bilties for a transport DISPATCHED in [from_date, to_date] (judged by the
    carrying challan's dispatch_date, not bilty_date) that have NO pohonch
    (crossing-challan) proof yet — the "NILL" bucket. Also reports bilties
    that already have an unbilled or already-billed pohonch in that window.
    """
    try:
        result = await _run(find_nil_bilties, transport_gstin, from_date, to_date, station_name)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/crossing-bill/transport-challan-report")
async def crossing_bill_transport_challan_report(
    transport_gstin: str = Query(...),
    from_date:       str = Query(...),
    to_date:         str = Query(...),
):
    """
    Full audit view: every challan dispatched for this transport in
    [from_date, to_date] (1-day transit-lag rule applied), and every bilty
    on those challans across ALL destination stations — with station name,
    bilty_wise_kaat.pohonch_no, dispatch/arrival date, and whether real
    pohonch (crossing-challan) proof exists for each one. Grouped by
    challan_no. Read-only — no station filter, no create action.
    """
    try:
        result = await _run(get_transport_challan_report, transport_gstin, from_date, to_date)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/crossing-bill/nil-bilties")
async def crossing_bill_nil_bilties_create(request: Request):
    """
    Create ONE catch-up pohonch (transport's own normal prefix + existing
    series, e.g. KBF0103 — never a "NILL-..." pohonch number) for every
    bilty in the no_pohonch bucket, then tag each covered GR's
    bilty_wise_kaat.pohonch_no with a "NILL-<MON>-<PREFIX>" marker
    (e.g. "NILL-AUG-KBF") for audit purposes.
    Body: { transport_gstin, from_date, to_date, station_name?, created_by? }
    """
    try:
        data = await request.json()
        result = await _run(
            create_nil_catchup_pohonch,
            data.get("transport_gstin"),
            data.get("from_date"),
            data.get("to_date"),
            data.get("station_name"),
            data.get("created_by"),
        )
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/crossing-bill")
async def crossing_bill_list(
    transport_gstin: str = Query(None),
    transport_id:    str = Query(None),
    status:          str = Query(None),
    bill_month:      int = Query(None),
    bill_year:       int = Query(None),
    page:            int = Query(1),
    page_size:       int = Query(40),
):
    try:
        result = await _run(list_crossing_bills, transport_gstin, transport_id, status, bill_month, bill_year, page, page_size)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/crossing-bill")
async def crossing_bill_create(request: Request):
    """Create a crossing bill from selected pohonch numbers."""
    try:
        data = await request.json()
        result = await _run(create_crossing_bill, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/crossing-bill/{bill_id}")
async def crossing_bill_get(bill_id: str = Path(...)):
    try:
        result = await _run(get_crossing_bill, bill_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/crossing-bill/{bill_id}")
async def crossing_bill_update(request: Request, bill_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(update_bill, bill_id, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/crossing-bill/{bill_id}/transaction")
async def crossing_bill_add_transaction(request: Request, bill_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(add_transaction, bill_id, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/crossing-bill/{bill_id}/remove-pohonch/{pohonch_number}")
async def crossing_bill_remove_pohonch(
    request: Request,
    bill_id: str = Path(...),
    pohonch_number: str = Path(...),
):
    try:
        data = {}
        try:
            data = await request.json()
        except Exception:
            pass
        result = await _run(remove_pohonch_from_bill, bill_id, pohonch_number, data.get("updated_by"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/crossing-bill/{bill_id}/cancel")
async def crossing_bill_cancel(request: Request, bill_id: str = Path(...)):
    try:
        data = {}
        try:
            data = await request.json()
        except Exception:
            pass
        result = await _run(cancel_crossing_bill, bill_id, data.get("updated_by"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/crossing-bill/{bill_id}")
async def crossing_bill_delete(bill_id: str = Path(...)):
    """
    Permanently delete a crossing bill.
    Unlinks all pohonch (they become billable again), then hard-deletes the row.
    Not allowed on paid bills.
    """
    try:
        result = await _run(delete_crossing_bill, bill_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/crossing-bill/{bill_id}/recalculate")
async def crossing_bill_recalculate(request: Request, bill_id: str = Path(...)):
    """
    Re-fetch live totals from the pohonch table for every pohonch in this bill,
    rebuild the pohonch_data snapshot, and recompute all bill totals + balances.
    Preserves existing transactions and paid amounts.
    Body (optional): { "updated_by": "user-uuid" }
    """
    try:
        data = {}
        try:
            data = await request.json()
        except Exception:
            pass
        result = await _run(recalculate_crossing_bill, bill_id, data.get("updated_by"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ============================================================
# BILTY CROSSING BILL — bill built directly from bilties, no pohonch
# required (crossing proof = bilty_wise_kaat.bilty_number + photo URL)
# ============================================================

@app.post("/api/bilty-crossing-bill")
async def bilty_crossing_bill_create(request: Request):
    """
    Body: { transport_name, transport_gstin?, bill_month (1-12), bill_year,
             gr_nos: [...], created_by? }
    Pulls crossing proof (bilty_number) + kaat/pf from bilty_wise_kaat,
    and amount/consignor/destination/photo URL from bilty or
    station_bilty_summary, for every gr_no — no pohonch involved.
    """
    try:
        data = await request.json()
        result = await _run(create_bilty_crossing_bill, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/bilty-crossing-bill")
async def bilty_crossing_bill_list(
    transport_gstin: str = Query(None),
    bill_month: int = Query(None),
    bill_year: int = Query(None),
    is_active: bool = Query(True),
    page: int = Query(1),
    page_size: int = Query(40),
):
    try:
        result = await _run(list_bilty_crossing_bills, transport_gstin, bill_month, bill_year, is_active, page, page_size)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/bilty-crossing-bill/search-transporters")
async def bilty_crossing_bill_search_transporters(q: str = Query(..., min_length=2), limit: int = Query(20)):
    """Transporter search box — autocomplete by name or GSTIN, deduped to
    one row per real transporter. Registered BEFORE /{bill_id} on purpose,
    same reason as every other literal-vs-{id} route in this file."""
    try:
        result = await _run(search_transporters, q, limit)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/bilty-crossing-bill/search-gr")
async def bilty_crossing_bill_search_gr(q: str = Query(..., min_length=1), transport_gstin: str = Query(None),
                                        limit: int = Query(20)):
    """GR suggestions while typing (partial match, best first). Registered BEFORE /{bill_id}."""
    try:
        return _response(await _run(search_grs, q, transport_gstin, limit))
    except Exception as e:
        log.exception("Error in bilty_crossing_bill_search_gr: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/bilty-crossing-bill/gr-preview/{gr_no}")
async def bilty_crossing_bill_gr_preview(gr_no: str = Path(...)):
    """GR search box — returns the exact shape that will end up in the
    bill's metadata if this GR is added, so the preview is never a lie."""
    try:
        result = await _run(preview_gr, gr_no)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/bilty-crossing-bill/{bill_id}")
async def bilty_crossing_bill_get(bill_id: str = Path(...)):
    try:
        result = await _run(get_bilty_crossing_bill, bill_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/bilty-crossing-bill/{bill_id}")
async def bilty_crossing_bill_update(request: Request, bill_id: str = Path(...)):
    """Save pdf_url (after uploading the bill PDF) or correct transport_name/transport_gstin.
    Body: { pdf_url?, transport_name?, transport_gstin?, updated_by? }"""
    try:
        data = await request.json()
        result = await _run(update_bilty_crossing_bill, bill_id, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/bilty-crossing-bill/{bill_id}/gr/{gr_no}")
async def bilty_crossing_bill_update_gr(request: Request, bill_id: str = Path(...), gr_no: str = Path(...)):
    """Edit one GR on this bill: rate_type, kaat_rate, rate_per_kg / rate_per_pkg, bilty_chrg,
    labour_chrg / labour_per_pkg, ewb_chrg, other_chrg, kaat_dd, kaat, pf, updated_by.
    Updates bilty_wise_kaat AND this bill's metadata, then recomputes the bill totals."""
    try:
        data = await request.json()
        result = await _run(update_gr_kaat_pf, bill_id, gr_no, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/bilty-crossing-bill/{bill_id}")
async def bilty_crossing_bill_delete(bill_id: str = Path(...), updated_by: str = Query(None)):
    try:
        result = await _run(delete_bilty_crossing_bill, bill_id, updated_by)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Challan by ID (catch-all — must be AFTER all /api/challan/... routes) ──

@app.get("/api/challan/{challan_id}")
async def challan_get(challan_id: str = Path(...)):
    try:
        result = await _run(get_challan, challan_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/challan/{challan_id}")
async def challan_update(request: Request, challan_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(update_challan, challan_id, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/challan/{challan_id}/dispatch")
async def challan_dispatch(request: Request, challan_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(dispatch_challan, challan_id, data.get("user_id"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/challan/{challan_id}/undispatch")
async def challan_undispatch(challan_id: str = Path(...)):
    try:
        result = await _run(undispatch_challan, challan_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/challan/{challan_id}/hub-received")
async def challan_hub_received(request: Request, challan_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(mark_hub_received, challan_id, data.get("user_id"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/challan/{challan_id}/undo-hub-received")
async def challan_undo_hub_received(request: Request, challan_id: str = Path(...)):
    """Reverse 'received at hub' (back to dispatched). Blocked (409) while its bilties are in a transport ledger."""
    try:
        data = await request.json() if await request.body() else {}
        return _response(await _run(undo_hub_received, challan_id, data.get("user_id")))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.patch("/api/challan/{challan_id}/dates")
async def challan_update_dates(request: Request, challan_id: str = Path(...)):
    """Edit dispatch_date and/or received_at_hub_timing. Body: { dispatch_date?, received_at_hub_timing?, user_id? }"""
    try:
        data = await request.json() if await request.body() else {}
        return _response(await _run(update_challan_dates, challan_id, data))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/challan/{challan_id}")
async def challan_delete(challan_id: str = Path(...)):
    try:
        result = await _run(delete_challan, challan_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ============================================================
# GROUPED TRANSPORT PENDING BILTIES (by GSTIN, date range)
# ============================================================
from services.bilty.transport_pending_grouped_service import get_grouped_transport_pending_bilties

@app.post("/api/bilty/transport-pending-grouped")
async def transport_pending_grouped(request: Request):
    """
    Returns all bilties (across ALL transports, grouped by GSTIN) that are missing pohonch_no OR
    bilty_number in bilty_wise_kaat, for challans dispatched between given dates.
    Body: { "dispatch_date_from": "YYYY-MM-DD", "dispatch_date_to": "YYYY-MM-DD" }
    """
    try:
        data = await request.json()
        dispatch_date_from = data.get("dispatch_date_from")
        dispatch_date_to = data.get("dispatch_date_to")
        if not dispatch_date_from or not dispatch_date_to:
            return JSONResponse(content={"status": "error", "message": "dispatch_date_from and dispatch_date_to required"}, status_code=400)
        result = await _run(get_grouped_transport_pending_bilties, dispatch_date_from, dispatch_date_to)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ============================================================
# TRANSPORT PENDING BILTIES
# ============================================================


@app.get("/api/bilty/transport-pending")
async def transport_pending_bilties():
    """
    Returns all bilties (across ALL transports) that are missing pohonch_no OR
    bilty_number in bilty_wise_kaat.
    Grouped: transport → challan → serial-ordered bilties.
    """
    try:
        result = await _run(get_all_transport_pending_bilties)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ============================================================
# TRANSPORT BILTY REPORT  (must be BEFORE the {bilty_id} catch-all)
# ============================================================


@app.get("/api/bilty/transport-report")
async def transport_bilty_report(
    transport_gstin: str = Query(None, description="Transport GSTIN (exact match, preferred)"),
    transport_name:  str = Query(None, description="Transport name (partial match, fallback)"),
    from_date: str = Query(..., description="Start date inclusive  YYYY-MM-DD"),
    to_date:   str = Query(..., description="End date inclusive    YYYY-MM-DD"),
):
    """
    Fetch all bilties for a transport in a date range, merged from both
    `bilty` (type=regular) and `station_bilty_summary` (type=manual) tables.

    Response structure:
    {
      "with_pohonch": {
        "<pohonch_number>": {
          "regular": [ ...bilties from bilty table... ],
          "manual":  [ ...bilties from station_bilty_summary... ]
        }
      },
      "no_pohonch": {
        "<challan_no>": [ ...bilties... ],
        "UNKNOWN":      [ ...bilties with no challan... ]
      }
    }

    Each bilty includes: challan_no, challan_dispatch_date, pohonch_number,
    has_crossing_challan, crossing_challans, kaat fields.

    At least one of `transport_gstin` or `transport_name` is required.
    """
    if not transport_gstin and not transport_name:
        return JSONResponse(
            content={"status": "error", "message": "transport_gstin or transport_name is required"},
            status_code=400,
        )
    try:
        log.info(f"[TRANSPORT REPORT] Fetching bilties for transport_gstin={transport_gstin}, transport_name={transport_name}, from={from_date}, to={to_date}")
        result = await _run(
            get_transport_bilty_report,
            transport_gstin, transport_name, from_date, to_date,
        )
        import json
        # Log summary
        summary = result.get("summary", {})
        log.info(f"[TRANSPORT REPORT] Total bilties found: {summary.get('total')}, with_pohonch: {summary.get('with_pohonch')}, without_pohonch: {summary.get('without_pohonch')}")

        # Log sample bilty with content field
        sample_bilty = None
        with_p = result.get("with_pohonch", {})
        if with_p:
            for pohonch, groups in with_p.items():
                if groups.get("regular"):
                    sample_bilty = groups["regular"][0]
                    break

        if sample_bilty:
            log.info(f"[TRANSPORT REPORT] Sample bilty with content: gr_no={sample_bilty.get('gr_no')}, content={sample_bilty.get('contain')}, kaat={sample_bilty.get('kaat')}, payment_mode={sample_bilty.get('payment_mode')}")

        return _response(result)
    except Exception as e:
        log.exception("Error in transport_bilty_report: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ============================================================
# KAAT UPDATE ENDPOINTS
# ============================================================

class BulkKaatUpdateRequest(BaseModel):
    transport_gstin: str
    from_date: str
    to_date: str
    station_name: str
    new_kaat_rate: float
    new_kaat_dd: Optional[float] = None


class SingleGrKaatUpdateRequest(BaseModel):
    rate_type: Optional[str] = None        # 'per_kg' | 'per_pkg'
    kaat_rate: Optional[float] = None      # rate for rate_type (alone = per kg, as before)
    rate_per_kg: Optional[float] = None
    rate_per_pkg: Optional[float] = None
    bilty_chrg: Optional[float] = None
    labour_chrg: Optional[float] = None
    labour_per_pkg: Optional[float] = None  # labour_chrg = packages x this
    ewb_chrg: Optional[float] = None
    other_chrg: Optional[float] = None
    kaat_dd: Optional[float] = None
    kaat: Optional[float] = None           # typed kaat, wins over the formula
    pf: Optional[float] = None             # typed pf, wins
    updated_by: Optional[str] = None


@app.post("/api/kaat/bulk-update")
async def kaat_bulk_update(body: BulkKaatUpdateRequest):
    """
    Bulk update kaat_rate (and optionally kaat_dd) for all bilties of a
    transport in a date range filtered by destination station.

    Body:
      transport_gstin  — exact GSTIN
      from_date        — YYYY-MM-DD (inclusive)
      to_date          — YYYY-MM-DD (inclusive)
      station_name     — partial city name, e.g. "SULTANPUR", "PRATAPGARH"
      new_kaat_rate    — new rate (kaat = weight * new_kaat_rate)
      new_kaat_dd      — optional, updates dd_chrg on each bilty
    """
    try:
        result = await _run(
            bulk_update_kaat_rate,
            body.transport_gstin, body.from_date, body.to_date,
            body.station_name, body.new_kaat_rate, body.new_kaat_dd,
        )
        return _response(result)
    except Exception as e:
        log.exception("Error in kaat_bulk_update: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


class BulkKaatUpdateByGrRequest(BaseModel):
    gr_nos: list[str]
    new_kaat_rate: float
    new_kaat_dd: Optional[float] = None


@app.post("/api/kaat/bulk-update-by-grs")
async def kaat_bulk_update_by_grs(body: BulkKaatUpdateByGrRequest):
    """
    Bulk update kaat for an explicit list of GR numbers.

    Body:
      gr_nos        — list of GR numbers to update (bilty or station type)
      new_kaat_rate — new rate; kaat = weight * new_kaat_rate
      new_kaat_dd   — optional; updates dd_chrg on each bilty

    For each GR, weight/total are fetched from bilty or station_bilty_summary.
    kaat = weight * new_kaat_rate
    pf   = total - kaat - dd
    Both bilty_wise_kaat and pohonch.bilty_metadata are updated.
    """
    try:
        result = await _run(
            bulk_update_kaat_by_gr_nos,
            body.gr_nos, body.new_kaat_rate, body.new_kaat_dd,
        )
        return _response(result)
    except Exception as e:
        log.exception("Error in kaat_bulk_update_by_grs: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


class KaatBillReportRequest(BaseModel):
    transport_gstin: str
    from_date: str
    to_date: str


@app.post("/api/kaat/bill-report")
async def kaat_bill_report(body: KaatBillReportRequest):
    """
    Generate kaat bill data for a transport over a date range.

    Body:
      transport_gstin  — exact GSTIN of the transport company
      from_date        — YYYY-MM-DD (inclusive)
      to_date          — YYYY-MM-DD (inclusive)

    Returns per-bilty: gr_no, pohonch nos, destination, payment_mode,
    delivery_type, pkgs, pvt_marks, weight, kaat_rate, dd, kaat,
    to_pay (null for paid), total (null for paid), pf ('PAID' for paid).
    Plus summary totals.
    """
    try:
        result = await _run(
            get_kaat_bill_report,
            body.transport_gstin, body.from_date, body.to_date,
        )
        return _response(result)
    except Exception as e:
        log.exception("Error in kaat_bill_report: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/kaat/gr/{gr_no}")
async def kaat_single_gr_get(gr_no: str = Path(..., description="GR number")):
    """Current kaat breakdown for one GR: rate type, rates, bilty / labour / ewb / other charge,
    dd, kaat, pf, weight, packages, freight total. Use it to prefill the kaat edit modal."""
    try:
        return _response(await _run(get_gr_kaat, gr_no))
    except Exception as e:
        log.exception("Error in kaat_single_gr_get: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.patch("/api/kaat/gr/{gr_no}")
async def kaat_single_gr_update(gr_no: str = Path(..., description="GR number to update"), body: SingleGrKaatUpdateRequest = None):
    """
    Edit kaat for one GR. All fields optional, at least one required:
      rate_type ('per_kg' | 'per_pkg'), kaat_rate, rate_per_kg, rate_per_pkg,
      bilty_chrg, labour_chrg, labour_per_pkg, ewb_chrg, other_chrg, kaat_dd,
      kaat (typed, wins over the formula), pf (typed, wins), updated_by.
    kaat = (weight x rate_per_kg | packages x rate_per_pkg) + bilty + labour + ewb + other
    pf   = total - kaat - dd   (paid bilty: -kaat)
    """
    if body is None:
        return JSONResponse(content={"status": "error", "message": "Request body is required"}, status_code=400)
    try:
        data = body.model_dump() if hasattr(body, "model_dump") else body.dict()
        result = await _run(update_gr_kaat, gr_no, data)
        return _response(result)
    except Exception as e:
        log.exception("Error in kaat_single_gr_update: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ============================================================
# HUB CHALLAN DETAILS PAGE (/hub-management/<challan_no>)
# ============================================================

def _gr_list(gr_nos: str) -> list:
    return [g.strip() for g in (gr_nos or "").split(",") if g.strip()]


@app.get("/api/hub/masters")
async def hub_masters(refresh: bool = Query(False)):
    """Branches, cities, transports (+ by city), active hub rates (+ transport -> city map).
    Cached 10 min on the server; ?refresh=true after adding a transport or hub rate."""
    try:
        return _response(await _run(get_hub_masters, refresh))
    except Exception as e:
        log.exception("Error in hub_masters: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/hub/challan/{challan_no}")
async def hub_challan(challan_no: str = Path(...), include_masters: bool = Query(False)):
    """Everything the hub challan page shows: challan, merged bilties, kaat, pohonch map, POD + Kanpur GRs."""
    try:
        return _response(await _run(get_hub_challan, challan_no, include_masters))
    except Exception as e:
        log.exception("Error in hub_challan: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/hub/kaat")
async def hub_kaat(gr_nos: str = Query(..., description="comma separated")):
    """gr_no -> bilty_wise_kaat row. Refresh after a kaat / transport assign."""
    try:
        return _response({"status": "success", "data": await _run(hub_kaat_map, _gr_list(gr_nos))})
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/hub/pohonch/by-gr")
async def hub_pohonch_by_gr(gr_nos: str = Query(..., description="comma separated")):
    """gr_no -> pohonch_number (cross challan), filtered on the server."""
    try:
        return _response({"status": "success", "data": await _run(hub_pohonch_map, _gr_list(gr_nos))})
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/hub/pod")
async def hub_pod(gr_nos: str = Query(..., description="comma separated")):
    """GRs (from the list) that already have a POD."""
    try:
        return _response({"status": "success", "data": await _run(hub_pod_gr_nos, _gr_list(gr_nos))})
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ============================================================
# KAAT RATE MASTER (transport_hub_rates) — one station, many transports
# ============================================================

@app.get("/api/kaat/hub-rates")
async def kaat_hub_rates_list(
    station_name: str = Query(None, description="Partial city name filter"),
    transport_gstin: str = Query(None, description="Exact GSTIN filter"),
    is_active: bool = Query(None),
):
    """List kaat rate master rows. A station normally has several rows —
    one per transport that services it."""
    try:
        result = await _run(list_hub_rates, station_name, transport_gstin, is_active)
        return _response(result)
    except Exception as e:
        log.exception("Error in kaat_hub_rates_list: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/kaat/hub-rates/{rate_id}")
async def kaat_hub_rate_get(rate_id: str = Path(...)):
    try:
        result = await _run(get_hub_rate, rate_id)
        return _response(result)
    except Exception as e:
        log.exception("Error in kaat_hub_rate_get: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


class CreateHubRateRequest(BaseModel):
    transport_name: str
    transport_gstin: Optional[str] = None
    transport_id: Optional[str] = None
    destination_city_id: Optional[str] = None
    station_name: Optional[str] = None
    rate_per_kg: Optional[float] = None
    rate_per_pkg: Optional[float] = None
    pricing_mode: str = "per_kg"
    min_charge: float = 0
    goods_type: Optional[str] = None
    bilty_chrg: Optional[float] = None
    ewb_chrg: Optional[float] = None
    other_chrg: Optional[float] = None
    labour_chrg: Optional[float] = None
    created_by: Optional[str] = None


@app.post("/api/kaat/hub-rates")
async def kaat_hub_rate_create(body: CreateHubRateRequest):
    """
    Add a transport's kaat rate for a station. To add a 2nd, 3rd... transport
    for the SAME station, call this again with a different transport_name /
    transport_gstin — every transport gets its own row, the station keeps
    all of them active at once.

    Pass either destination_city_id (exact) or station_name (resolved by
    partial match — errors with `matches` if ambiguous).
    """
    try:
        result = await _run(
            create_hub_rate,
            body.transport_name, body.transport_gstin, body.transport_id,
            body.destination_city_id, body.station_name,
            body.rate_per_kg, body.rate_per_pkg, body.pricing_mode, body.min_charge,
            body.goods_type, body.bilty_chrg, body.ewb_chrg, body.other_chrg, body.labour_chrg,
            body.created_by,
        )
        return _response(result)
    except Exception as e:
        log.exception("Error in kaat_hub_rate_create: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


class UpdateHubRateRequest(BaseModel):
    transport_name: Optional[str] = None
    transport_gstin: Optional[str] = None
    transport_id: Optional[str] = None
    goods_type: Optional[str] = None
    pricing_mode: Optional[str] = None
    rate_per_kg: Optional[float] = None
    rate_per_pkg: Optional[float] = None
    min_charge: Optional[float] = None
    bilty_chrg: Optional[float] = None
    ewb_chrg: Optional[float] = None
    other_chrg: Optional[float] = None
    labour_chrg: Optional[float] = None
    is_active: Optional[bool] = None
    updated_by: Optional[str] = None


@app.put("/api/kaat/hub-rates/{rate_id}")
async def kaat_hub_rate_update(rate_id: str = Path(...), body: UpdateHubRateRequest = None):
    """Edit an existing rate. Only fields you pass are changed."""
    if body is None:
        return JSONResponse(content={"status": "error", "message": "Request body is required"}, status_code=400)
    try:
        updates = body.model_dump(exclude_unset=True, exclude={"updated_by"})
        result = await _run(update_hub_rate, rate_id, updates, body.updated_by)
        return _response(result)
    except Exception as e:
        log.exception("Error in kaat_hub_rate_update: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/kaat/hub-rates/{rate_id}")
async def kaat_hub_rate_delete(rate_id: str = Path(...)):
    """Soft-delete (is_active = false) — frees up the station+transport slot."""
    try:
        result = await _run(delete_hub_rate, rate_id)
        return _response(result)
    except Exception as e:
        log.exception("Error in kaat_hub_rate_delete: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


class ApplyHubRateRequest(BaseModel):
    from_date: str
    to_date: str
    new_kaat_dd: Optional[float] = None


@app.post("/api/kaat/hub-rates/{rate_id}/apply")
async def kaat_hub_rate_apply(rate_id: str = Path(...), body: ApplyHubRateRequest = None):
    """
    Push this master rate into bilty_wise_kaat: recalculates kaat/pf for
    every bilty of this rate's transport, to this rate's station, within
    the date range, and links each updated row back to this rate
    (transport_hub_rate_id). This is the "update the kaat" step —
    equivalent to /api/kaat/bulk-update but driven by a saved master rate
    instead of typing the rate in each time.
    """
    if body is None:
        return JSONResponse(content={"status": "error", "message": "Request body is required"}, status_code=400)
    try:
        result = await _run(apply_hub_rate_to_bilties, rate_id, body.from_date, body.to_date, body.new_kaat_dd)
        return _response(result)
    except Exception as e:
        log.exception("Error in kaat_hub_rate_apply: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ============================================================
# TRANSIT BILTY IMAGE — works for both `bilty` and `station_bilty_summary`
# ============================================================

@app.post("/api/bilty/transit-image/{gr_no}")
async def transit_bilty_image_upload(gr_no: str = Path(...), file: UploadFile = File(...)):
    """
    Upload a photo of the crossing/transit bilty for gr_no.

    Looks gr_no up in `bilty` first, then `station_bilty_summary`, and
    writes the uploaded file's public URL (stored in the `transit-bilty`
    bucket) to whichever one matches — bilty.bilty_image or
    station_bilty_summary.transit_bilty_image. The caller doesn't need to
    know which table the GR belongs to.

    multipart/form-data, field name `file`. Allowed types: jpeg, jpg, png,
    webp. Max size: 10 MB.
    """
    try:
        file_bytes = await file.read()
        result = await _run(
            upload_transit_bilty_image, gr_no, file_bytes, file.content_type, file.filename,
        )
        return _response(result)
    except Exception as e:
        log.exception("Error in transit_bilty_image_upload: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/bilty/transit-image/{gr_no}")
async def transit_bilty_image_get(gr_no: str = Path(...)):
    """Fetch the current transit bilty image URL for gr_no, if any is set."""
    try:
        result = await _run(get_transit_bilty_image, gr_no)
        return _response(result)
    except Exception as e:
        log.exception("Error in transit_bilty_image_get: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Print templates + permanent details (Settings -> Permanent Details) ──

async def _pd(func, *args):
    try:
        return _response(await _run(func, *args))
    except Exception as e:
        log.exception("Error in %s: %s", func.__name__, e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/bilty/print-templates")
async def bilty_print_templates(doc_type: str = Query("bilty"), include_inactive: bool = Query(False)):
    """Templates available in the frontend (templates/<code>.js) for the dropdown."""
    return await _pd(list_print_templates, doc_type, include_inactive)


@app.get("/api/bilty/permanent-details")
async def permanent_details_list(branch_id: Optional[str] = Query(None)):
    """All print-header rows (optionally one branch), with branch/company names."""
    return await _pd(list_permanent_details, branch_id)


@app.post("/api/bilty/permanent-details")
async def permanent_details_create(request: Request):
    return await _pd(create_permanent_detail, await request.json())


@app.get("/api/bilty/permanent-details/{pd_id}")
async def permanent_details_get(pd_id: str = Path(...)):
    return await _pd(get_permanent_detail, pd_id)


@app.put("/api/bilty/permanent-details/{pd_id}")
async def permanent_details_update(request: Request, pd_id: str = Path(...)):
    """Send only changed fields. branch_id/company_id are locked."""
    return await _pd(update_permanent_detail, pd_id, await request.json())


@app.delete("/api/bilty/permanent-details/{pd_id}")
async def permanent_details_delete(pd_id: str = Path(...)):
    """Company rows only — the branch default row is protected."""
    return await _pd(delete_permanent_detail, pd_id)


@app.get("/api/bilty/bill-books/templates")
async def bill_book_templates_list(branch_id: Optional[str] = Query(None), include_inactive: bool = Query(False)):
    """Bill books (series) with their print_template, for Settings -> Bill Books."""
    return await _pd(list_bill_book_templates, branch_id, include_inactive)


@app.put("/api/bilty/bill-books/{bill_book_id}/template")
async def bill_book_template_set(request: Request, bill_book_id: str = Path(...)):
    """Body: { "print_template": "template2" } — the layout this series prints with."""
    return await _pd(set_bill_book_template, bill_book_id, await request.json())


@app.get("/api/bilty/print-details")
async def bilty_print_details(bilty_id: Optional[str] = Query(None), branch_id: Optional[str] = Query(None),
                              company_id: Optional[str] = Query(None), bill_book_id: Optional[str] = Query(None)):
    """Header (permanent_details by branch+company) + print_template (by bill book / series).
    Pass bilty_id, or branch_id [+ company_id, bill_book_id] for a preview."""
    try:
        return _response(await _run(get_print_details, bilty_id, branch_id, company_id, bill_book_id))
    except Exception as e:
        log.exception("Error in bilty_print_details: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ============================================================
# BILTY GET (catch-all — must be AFTER all /api/bilty/... routes)
# ============================================================


@app.get("/api/bilty/{bilty_id}")
async def bilty_get(bilty_id: str = Path(...)):
    try:
        result = await _run(get_bilty_with_cities, bilty_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


# ============================================================
# PAYMENT TRACKING ENDPOINTS - Bilty & Station Summary
# ============================================================


@app.post("/api/bilty/payment/save")
async def save_bilty_payment_endpoint(request: Request):
    """
    Save payment details for a bilty.

    Body: {
        "bilty_id": "uuid",
        "payment_mode": "cash|online|partial|foc",
        "advance_amount": <numeric>,
        "payment_date": "2026-05-15" (optional),
        "payment_method": "cash|cheque|bank_transfer|upi" (optional),
        "reference_number": "CHQ123456" (optional),
        "notes": "payment notes" (optional),
        "add_transaction": {
            "amount": <numeric>,
            "method": "cash",
            "reference": "RECEIPT-001",
            "notes": "advance payment"
        } (optional)
    }
    """
    try:
        data = await request.json()
        bilty_id = data.get("bilty_id")
        if not bilty_id:
            return JSONResponse(content={"status": "error", "message": "bilty_id is required"}, status_code=400)

        payment_data = {
            "payment_mode": data.get("payment_mode"),
            "advance_amount": data.get("advance_amount", 0),
            "payment_date": data.get("payment_date"),
            "payment_method": data.get("payment_method"),
            "reference_number": data.get("reference_number"),
            "notes": data.get("notes"),
            "add_transaction": data.get("add_transaction")
        }

        result = await _run(save_bilty_payment, bilty_id, payment_data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/bilty/payment/{bilty_id}")
async def get_bilty_payment_endpoint(bilty_id: str = Path(...)):
    """Get payment details for a specific bilty."""
    try:
        log.info(f"[GET /api/bilty/payment] Fetching payment details for bilty_id: {bilty_id}")
        result = await _run(get_bilty_payment_details, bilty_id)
        import json
        log.info(f"[GET /api/bilty/payment] Response: {json.dumps(result, indent=2, default=str)}")
        return _response(result)
    except Exception as e:
        log.error(f"[GET /api/bilty/payment] Error: {str(e)}", exc_info=True)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.post("/api/station-bilty/payment/save")
async def save_station_bilty_payment_endpoint(request: Request):
    """
    Save payment details for a station_bilty_summary.

    Body: {
        "gr_no": "A00001",
        "payment_mode": "cash|online|partial|foc",
        "advance_amount": <numeric>,
        "payment_date": "2026-05-15" (optional),
        "payment_method": "cash|cheque|bank_transfer|upi" (optional),
        "reference_number": "CHQ123456" (optional),
        "notes": "payment notes" (optional),
        "add_transaction": {...} (optional)
    }
    """
    try:
        data = await request.json()
        gr_no = data.get("gr_no")
        if not gr_no:
            return JSONResponse(content={"status": "error", "message": "gr_no is required"}, status_code=400)

        payment_data = {
            "payment_mode": data.get("payment_mode"),
            "advance_amount": data.get("advance_amount", 0),
            "payment_date": data.get("payment_date"),
            "payment_method": data.get("payment_method"),
            "reference_number": data.get("reference_number"),
            "notes": data.get("notes"),
            "add_transaction": data.get("add_transaction")
        }

        result = await _run(save_station_bilty_payment, gr_no, payment_data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


@app.get("/api/station-bilty/payment/{gr_no}")
async def get_station_bilty_payment_endpoint(gr_no: str = Path(...)):
    """Get payment details for a station_bilty_summary by GR number."""
    try:
        log.info(f"[GET /api/station-bilty/payment] Fetching payment details for gr_no: {gr_no}")
        result = await _run(get_station_bilty_payment_details, gr_no)
        import json
        log.info(f"[GET /api/station-bilty/payment] Response: {json.dumps(result, indent=2, default=str)}")
        return _response(result)
    except Exception as e:
        log.error(f"[GET /api/station-bilty/payment] Error: {str(e)}", exc_info=True)
        return JSONResponse(content={"status": "error", "message": f"Internal server error: {str(e)}"}, status_code=500)


# ============================================================
# STATION (MANUAL) BILTY — small bilties, group_ref, short / advance
# ============================================================

async def _sbm(func, *args):
    try:
        return _response(await _run(func, *args))
    except Exception as e:
        log.exception("Error in %s: %s", func.__name__, e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Bilty groups (Settings -> Groups; dropdown on manual entry page) ──

@app.get("/api/bilty-groups")
async def bilty_groups_list(q: Optional[str] = Query(None), include_inactive: bool = Query(False)):
    """Groups for the dropdown (active only by default) with bilty_count."""
    return await _sbm(list_bilty_groups, q, include_inactive)


@app.post("/api/bilty-groups")
async def bilty_groups_create(request: Request):
    """Body: name (required), description, created_by."""
    return await _sbm(create_bilty_group, await request.json())


@app.get("/api/bilty-groups/{group_id}")
async def bilty_groups_get(group_id: str = Path(...)):
    return await _sbm(get_bilty_group, group_id)


@app.put("/api/bilty-groups/{group_id}")
async def bilty_groups_update(request: Request, group_id: str = Path(...)):
    """Body (all optional): name, description, is_active, updated_by."""
    return await _sbm(update_bilty_group, group_id, await request.json())


@app.delete("/api/bilty-groups/{group_id}")
async def bilty_groups_delete(group_id: str = Path(...), updated_by: Optional[str] = Query(None)):
    """Soft delete (is_active=false)."""
    return await _sbm(delete_bilty_group, group_id, updated_by)


@app.get("/api/bilty-groups/{group_id}/bilties")
async def bilty_groups_bilties(group_id: str = Path(...), page: int = Query(1), page_size: int = Query(50)):
    """Manual bilties tagged with this group."""
    return await _sbm(list_group_bilties, group_id, page, page_size)


@app.get("/api/station-bilty/lookup")
async def station_bilty_lookup(gr_no: str = Query(...), station: Optional[str] = Query(None)):
    """Station bilty rows (with meta) for a manual GR no — gr_no isn't unique, so this returns a list."""
    return await _sbm(lookup_station_bilty, gr_no, station)


@app.get("/api/station-bilty/by-small-gr/{small_gr_no}")
async def station_bilty_by_small_gr(small_gr_no: str = Path(...)):
    """Which manual bilty a small slip GR no was merged into."""
    return await _sbm(find_by_small_gr, small_gr_no)


@app.get("/api/station-bilty/{sbs_id}/meta")
async def station_bilty_meta_get(sbs_id: str = Path(...)):
    return await _sbm(get_station_bilty_meta, sbs_id)


@app.patch("/api/station-bilty/{sbs_id}/meta")
async def station_bilty_meta_update(request: Request, sbs_id: str = Path(...)):
    """Body (all optional): group_id, short_packages_count, is_advance_bilty,
    advance_amount, remaining_amount, updated_by."""
    return await _sbm(update_station_bilty_meta, sbs_id, await request.json())


@app.post("/api/station-bilty/{sbs_id}/small-bilties")
async def station_bilty_small_add(request: Request, sbs_id: str = Path(...)):
    """Body: small_gr_no (required), no_of_packets, weight, amount, pvt_marks, booked_at, remark, updated_by."""
    return await _sbm(add_small_bilty, sbs_id, await request.json())


@app.put("/api/station-bilty/{sbs_id}/small-bilties/{item_id}")
async def station_bilty_small_update(request: Request, sbs_id: str = Path(...), item_id: str = Path(...)):
    return await _sbm(update_small_bilty, sbs_id, item_id, await request.json())


@app.delete("/api/station-bilty/{sbs_id}/small-bilties/{item_id}")
async def station_bilty_small_delete(sbs_id: str = Path(...), item_id: str = Path(...), updated_by: Optional[str] = Query(None)):
    return await _sbm(remove_small_bilty, sbs_id, item_id, updated_by)


# ============================================================
# POHONCH ENDPOINTS
# ============================================================


@app.post("/api/pohonch/create")
async def pohonch_create(request: Request):
    """
    Create a pohonch from an explicit list of GR items.

    Body:
    {
      "transport_name":  "NEW INDIA EXPRESS TRANSPORT CO.",
      "transport_gstin": "09AACPY1378F3ZC",          // optional
      "challan_nos":     ["B00016"],
      "gr_items": [
        {"gr_no": "22789", "pohonch_bilty": "1031"},
        {"gr_no": "22790", "pohonch_bilty": "1031"},
        {"gr_no": "22791", "pohonch_bilty": "1031"},
        {"gr_no": "22803", "pohonch_bilty": "1031"}
      ],
      "pohonch_prefix":  "NIE",                       // optional – auto-derived if omitted
      "created_by":      "uuid"                        // optional
    }
    """
    try:
        data = await request.json()
        transport_name  = data.get("transport_name", "").strip()
        transport_gstin = data.get("transport_gstin", "")
        challan_nos     = data.get("challan_nos", [])
        gr_items        = data.get("gr_items", [])
        pohonch_prefix  = data.get("pohonch_prefix")
        created_by      = data.get("created_by")

        if not transport_name:
            return JSONResponse(content={"status": "error", "message": "transport_name is required"}, status_code=400)
        if not challan_nos:
            return JSONResponse(content={"status": "error", "message": "challan_nos array is required"}, status_code=400)
        if not gr_items:
            return JSONResponse(content={"status": "error", "message": "gr_items array is required"}, status_code=400)

        result = await _run(
            create_pohonch_from_gr_items,
            transport_name, transport_gstin, challan_nos,
            gr_items, pohonch_prefix, created_by,
        )
        return _response(result)
    except Exception as e:
        log.exception("Error in pohonch_create: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/pohonch/list")
async def pohonch_list(
    transport_name: str = Query(None),
    transport_gstin: str = Query(None),
    is_signed: bool = Query(None),
    is_active: bool = Query(True),
    page: int = Query(1),
    page_size: int = Query(40),
    search: str = Query(None),
):
    """
    List pohonch records with optional filters.
    Filters: transport_name (partial), transport_gstin (exact), is_signed, is_active, search.
    """
    try:
        result = await _run(
            list_pohonch,
            transport_name, transport_gstin, is_signed, is_active,
            page, page_size, search,
        )
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/pohonch/number/{pohonch_number}")
async def pohonch_get_by_number(pohonch_number: str = Path(...)):
    """Get a single pohonch by its pohonch_number (e.g. JMST0001)."""
    try:
        result = await _run(get_pohonch_by_number, pohonch_number)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/pohonch/{pohonch_id}")
async def pohonch_update(request: Request, pohonch_id: str = Path(...)):
    """Update pohonch fields. Pass user_id in body for audit trail."""
    try:
        data = await request.json()
        user_id = data.pop("user_id", None)
        result = await _run(update_pohonch, pohonch_id, data, user_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/pohonch/{pohonch_id}/sign")
async def pohonch_sign(request: Request, pohonch_id: str = Path(...)):
    """Mark a pohonch as signed. Body: { user_id: '...' }"""
    try:
        data = await request.json()
        if not data.get("user_id"):
            return JSONResponse(content={"status": "error", "message": "Missing user_id"}, status_code=400)
        result = await _run(sign_pohonch, pohonch_id, data["user_id"])
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/pohonch/{pohonch_id}/unsign")
async def pohonch_unsign(request: Request, pohonch_id: str = Path(...)):
    """Revert a pohonch signature. Body: { user_id: '...' }"""
    try:
        data = await request.json()
        if not data.get("user_id"):
            return JSONResponse(content={"status": "error", "message": "Missing user_id"}, status_code=400)
        result = await _run(unsign_pohonch, pohonch_id, data["user_id"])
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/pohonch/{pohonch_id}")
async def pohonch_delete(pohonch_id: str = Path(...), user_id: str = Query(None)):
    """Hard-delete a pohonch record permanently (frees up the pohonch_number)."""
    try:
        result = await _run(delete_pohonch, pohonch_id, user_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.patch("/api/pohonch/{pohonch_id}/edit")
async def pohonch_edit(request: Request, pohonch_id: str = Path(...)):
    """
    Edit an existing pohonch — add/remove bilties and/or rename pohonch_number.

    Body (all fields optional — supply only what you want to change):
    {
      "add_gr_items": [{"gr_no": "22900", "challan_no": "B00020", "pohonch_bilty": "1045"}],
      "remove_gr_nos": ["22789"],
      "new_pohonch_number": "NIE0001",
      "challan_nos": ["B00016", "B00020"],
      "user_id": "uuid",
      "force": false
    }
    Note: Signed pohonch cannot be edited unless force=true is sent.
    """
    try:
        data = await request.json()
        result = await _run(
            edit_pohonch,
            pohonch_id,
            data.get("add_gr_items"),
            data.get("remove_gr_nos"),
            data.get("new_pohonch_number"),
            data.get("challan_nos"),
            data.get("user_id"),
            bool(data.get("force", False)),
        )
        return _response(result)
    except Exception as e:
        log.exception("Error in pohonch_edit: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.patch("/api/pohonch/{pohonch_id}/gr/{gr_no}")
async def pohonch_update_gr(
    request: Request,
    pohonch_id: str = Path(...),
    gr_no: str = Path(...),
):
    """
    Patch any field(s) on a single GR entry inside pohonch.bilty_metadata.
    Recalculates pohonch totals after the update.

    Body (send only fields you want to change):
    {
      "destination":   "LUCKNOW",
      "kaat":          150.0,
      "pf":            350.0,
      "dd":            0,
      "kaat_rate":     2.5,
      "weight":        60.0,
      "packages":      3,
      "amount":        500.0,
      "pohonch_bilty": "12345",
      "e_way_bill":    "3312XXXXXXX",
      "is_paid":       false,
      "payment_mode":  "to-pay",
      "delivery_type": "godown",
      "user_id":       "uuid",
      "force":         false
    }
    """
    try:
        data = await request.json()
        user_id = data.pop("user_id", None)
        force   = bool(data.pop("force", False))
        result = await _run(update_gr_fields, pohonch_id, gr_no, data, user_id, force)
        return _response(result)
    except Exception as e:
        log.exception("Error in pohonch_update_gr: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/pohonch/bulk-recalculate")
async def pohonch_bulk_recalculate(request: Request):
    """
    Recalculate multiple pohonch in one call — re-fetches live data from
    bilty, bilty_wise_kaat, station_bilty_summary, and cities tables.

    Body (supply ONE selector):
    {
      "pohonch_ids":      ["uuid1", "uuid2"],
      "pohonch_numbers":  ["NIE0001", "NIE0002"],
      "transport_gstin":  "09XXXXX",
      "transport_name":   "NEW INDIA EXPRESS",
      "user_id": "uuid",
      "force": false
    }
    """
    try:
        data = await request.json()
        result = await _run(
            bulk_recalculate_pohonch,
            data.get("pohonch_ids"),
            data.get("pohonch_numbers"),
            data.get("transport_gstin"),
            data.get("transport_name"),
            data.get("user_id"),
            bool(data.get("force", False)),
        )
        return _response(result)
    except Exception as e:
        log.exception("Error in pohonch_bulk_recalculate: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/pohonch/{pohonch_id}/recalculate")
async def pohonch_recalculate(request: Request, pohonch_id: str = Path(...)):
    """
    Re-fetch live data for every GR in this pohonch from bilty,
    bilty_wise_kaat, station_bilty_summary and cities tables, then
    rebuild bilty_metadata and recalculate all totals.

    Use this after:
      - Updating kaat rate via /api/kaat/* endpoints
      - Changing weight or freight on a bilty
      - Correcting a destination city

    Body:
    { "user_id": "uuid", "force": false }
    """
    try:
        data = {}
        try:
            data = await request.json()
        except Exception:
            pass
        result = await _run(
            recalculate_pohonch,
            pohonch_id,
            data.get("user_id"),
            bool(data.get("force", False)),
        )
        return _response(result)
    except Exception as e:
        log.exception("Error in pohonch_recalculate: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/pohonch/{pohonch_id}")
async def pohonch_get(pohonch_id: str = Path(...)):
    """Get a single pohonch by UUID."""
    try:
        result = await _run(get_pohonch, pohonch_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ============================================================
# HEALTH CHECK
# ============================================================


@app.get("/api/health")
async def health_check():
    return JSONResponse(
        content={"status": "success", "message": "API is running", "timestamp": datetime.now().isoformat()},
        status_code=200,
    )


# ── Startup ──


# ============================================================
# INVOICE ENDPOINTS
# ============================================================

# ── Skip auth for invoice routes ──────────────────────────────
# (handled in ensure_valid_token middleware — add /api/invoice to skip list)


# ── Tenants ───────────────────────────────────────────────────

@app.get("/api/invoice/tenants")
async def invoice_tenants_list(is_active: Optional[bool] = Query(None)):
    try:
        result = await _run(list_tenants, is_active)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/invoice/tenants/{tenant_id}")
async def invoice_tenant_get(tenant_id: str = Path(...)):
    try:
        result = await _run(get_tenant, tenant_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/invoice/tenants")
async def invoice_tenant_create(request: Request):
    try:
        result = await _run(create_tenant, await request.json())
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/invoice/tenants/{tenant_id}")
async def invoice_tenant_update(request: Request, tenant_id: str = Path(...)):
    try:
        result = await _run(update_tenant, tenant_id, await request.json())
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/invoice/tenants/{tenant_id}")
async def invoice_tenant_delete(tenant_id: str = Path(...)):
    try:
        result = await _run(delete_tenant, tenant_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Inventory (item catalog) ──────────────────────────────────

@app.get("/api/invoice/inventory")
async def invoice_inventory_list(
    tenant_id: str = Query(None),
    is_active: Optional[bool] = Query(None),
):
    try:
        result = await _run(list_inventory, tenant_id, is_active)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/invoice/inventory/{item_id}")
async def invoice_inventory_get(item_id: str = Path(...)):
    try:
        result = await _run(get_inventory_item, item_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/invoice/inventory")
async def invoice_inventory_create(request: Request):
    try:
        result = await _run(create_inventory_item, await request.json())
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/invoice/inventory/{item_id}")
async def invoice_inventory_update(request: Request, item_id: str = Path(...)):
    try:
        result = await _run(update_inventory_item, item_id, await request.json())
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/invoice/inventory/{item_id}")
async def invoice_inventory_delete(item_id: str = Path(...)):
    try:
        result = await _run(delete_inventory_item, item_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Receivers (buyers) ────────────────────────────────────────

@app.get("/api/invoice/receivers")
async def invoice_receivers_list(
    tenant_id: str = Query(None),
    is_active: Optional[bool] = Query(None),
):
    try:
        result = await _run(list_receivers, tenant_id, is_active)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/invoice/receivers/{receiver_id}")
async def invoice_receiver_get(receiver_id: str = Path(...)):
    try:
        result = await _run(get_receiver, receiver_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/invoice/receivers")
async def invoice_receiver_create(request: Request):
    try:
        result = await _run(create_receiver, await request.json())
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/invoice/receivers/{receiver_id}")
async def invoice_receiver_update(request: Request, receiver_id: str = Path(...)):
    try:
        result = await _run(update_receiver, receiver_id, await request.json())
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/invoice/receivers/{receiver_id}")
async def invoice_receiver_delete(receiver_id: str = Path(...)):
    try:
        result = await _run(delete_receiver, receiver_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Invoice Series ────────────────────────────────────────────

@app.get("/api/invoice/series")
async def invoice_series_list(tenant_id: str = Query(None)):
    try:
        result = await _run(list_series, tenant_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/invoice/series")
async def invoice_series_create(request: Request):
    try:
        result = await _run(create_series, await request.json())
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/invoice/series/{series_id}")
async def invoice_series_update(request: Request, series_id: str = Path(...)):
    try:
        result = await _run(update_series, series_id, await request.json())
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/invoice/series/{series_id}")
async def invoice_series_delete(series_id: str = Path(...)):
    try:
        result = await _run(delete_series, series_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Invoices (master + line items) ───────────────────────────

@app.post("/api/invoice/create")
async def invoice_create(request: Request):
    try:
        result = await _run(create_invoice, await request.json())
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/invoice/list")
async def invoice_list(
    tenant_id: str = Query(None),
    receiver_id: str = Query(None),
    status: str = Query(None),
    payment_status: str = Query(None),
    invoice_type: str = Query(None),
    from_date: str = Query(None),
    to_date: str = Query(None),
    gr_no: str = Query(None),
    transport_name: str = Query(None),
    page: int = Query(1),
    page_size: int = Query(50),
    search: str = Query(None, description="invoice no, buyer, seller, pvt marks, GR, challan, buyer GSTIN"),
    challan_no: str = Query(None),
    is_advance: Optional[bool] = Query(None),
):
    try:
        result = await _run(
            list_invoices,
            tenant_id, receiver_id, status, payment_status,
            invoice_type, from_date, to_date, gr_no, transport_name,
            page, page_size, search, challan_no, is_advance,
        )
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Bills ↔ Bilties (challan-wise) ── registered before /api/invoice/{invoice_id} ──

@app.get("/api/invoice/challans")
async def invoice_challans_summary(
    from_date: str = Query(None),
    to_date: str = Query(None),
    branch_id: str = Query(None),
    limit: int = Query(30),
):
    """One row per challan: bilties total / billed / party-only / no-bill, bills used."""
    try:
        return _response(await _run(list_challans_bill_summary, from_date, to_date, branch_id, limit))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/invoice/challan/{challan_no}")
async def invoice_challan_view(challan_no: str = Path(...), with_suggestions: bool = Query(True)):
    """Every bilty on a challan with its bills, bill status and summary."""
    try:
        return _response(await _run(get_challan_bill_view, challan_no, with_suggestions))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/invoice/unbilled-bilties")
async def invoice_unbilled_bilties(
    challan_no: str = Query(None),
    from_date: str = Query(None),
    to_date: str = Query(None),
    station: str = Query(None),
    search: str = Query(None),
    include_party_only: bool = Query(False),
    limit: int = Query(300),
):
    """Manual bilties that still need a bill (pick list for Create Invoice)."""
    try:
        return _response(await _run(
            list_unbilled_bilties, challan_no, from_date, to_date, station, search, include_party_only, limit,
        ))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/invoice/bilty-search")
async def invoice_bilty_search(gr_no: str = Query(...)):
    """Find a bilty by GR (manual + regular) with challan and bills on it."""
    try:
        return _response(await _run(search_bilty_for_bill, gr_no))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/invoice/pending-bills")
async def invoice_pending_bills(
    tenant_id: str = Query(None),
    only_advance: bool = Query(False),
    from_date: str = Query(None),
    with_suggestions: bool = Query(True),
):
    """Bills not linked to any bilty yet (advance bills + never-linked), with bilty suggestions."""
    try:
        return _response(await _run(list_pending_bills, tenant_id, only_advance, from_date, with_suggestions))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/invoice/suggest-bilties")
async def invoice_suggest_bilties(
    invoice_id: str = Query(None),
    pvt_marks: str = Query(None),
    seller_name: str = Query(None),
    days: int = Query(45),
):
    """Ranked manual bilties for a bill by pvt marks (BASE/packages) + billing firm."""
    try:
        return _response(await _run(suggest_bilties, invoice_id, pvt_marks, seller_name, days))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/invoice/{invoice_id}/link-bilty")
async def invoice_link_bilty(request: Request, invoice_id: str = Path(...)):
    try:
        return _response(await _run(link_invoice_to_bilty, invoice_id, await request.json()))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/invoice/{invoice_id}/link-bilty/{link_id}")
async def invoice_unlink_bilty(
    invoice_id: str = Path(...),
    link_id: str = Path(...),
    unlinked_by: str = Query(None),
    reason: str = Query(None),
):
    try:
        return _response(await _run(unlink_invoice_bilty, invoice_id, link_id, unlinked_by, reason))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/invoice/{invoice_id}/link-bilty/{link_id}/move")
async def invoice_move_bilty(request: Request, invoice_id: str = Path(...), link_id: str = Path(...)):
    """Move a bill to a new bilty (old bilty lost/cancelled). Old bilty then shows BILL_CANCELLED."""
    try:
        return _response(await _run(move_invoice_bilty, invoice_id, link_id, await request.json()))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/invoice/{invoice_id}/downloaded")
async def invoice_mark_downloaded(request: Request, invoice_id: str = Path(...)):
    """Mark the bill downloaded on its bilty link(s). Body: link_id?, downloaded_by?, is_downloaded? (default true)."""
    try:
        try:
            body = await request.json()
        except Exception:
            body = {}
        return _response(await _run(mark_invoice_downloaded, invoice_id, body or {}))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/invoice/{invoice_id}/history")
async def invoice_bilty_history(invoice_id: str = Path(...)):
    try:
        return _response(await _run(get_invoice_bilty_history, invoice_id))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/invoice/{invoice_id}")
async def invoice_get(invoice_id: str = Path(...)):
    try:
        result = await _run(get_invoice, invoice_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/invoice/{invoice_id}")
async def invoice_update(request: Request, invoice_id: str = Path(...)):
    try:
        result = await _run(update_invoice, invoice_id, await request.json())
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/invoice/{invoice_id}/edit")
async def invoice_full_edit(request: Request, invoice_id: str = Path(...)):
    """Full edit — updates header + replaces all line items and recalculates totals."""
    try:
        result = await _run(edit_invoice, invoice_id, await request.json())
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/invoice/{invoice_id}/cancel")
async def invoice_cancel(request: Request, invoice_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(
            cancel_invoice,
            invoice_id,
            data.get("cancelled_by", ""),
            data.get("cancel_reason"),
        )
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/invoice/{invoice_id}")
async def invoice_delete(invoice_id: str = Path(...)):
    try:
        result = await _run(delete_invoice, invoice_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/invoice/{invoice_id}/line-items")
async def invoice_line_items_update(request: Request, invoice_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(
            update_line_items,
            invoice_id,
            data.get("line_items", []),
            data.get("supply_type", "INTRA"),
        )
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Invoice Payments ──────────────────────────────────────────

@app.post("/api/invoice/{invoice_id}/payment")
async def invoice_payment_add(request: Request, invoice_id: str = Path(...)):
    try:
        data = await request.json()
        data["invoice_id"] = invoice_id
        result = await _run(add_payment, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/invoice/{invoice_id}/payment")
async def invoice_payment_list(invoice_id: str = Path(...)):
    try:
        result = await _run(list_payments, invoice_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/invoice/{invoice_id}/payment/{payment_id}")
async def invoice_payment_delete(
    invoice_id: str = Path(...),
    payment_id: str = Path(...),
):
    try:
        result = await _run(delete_payment, payment_id, invoice_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ============================================================
# ANALYTICS ENDPOINTS
# ============================================================


@app.get("/api/analytics/party")
async def party_analytics(
    query: str = Query(..., description="GSTIN (15 chars) or company name (partial match)"),
    type: str = Query("consignor", description="consignor or consignee"),
):
    """
    Full analytics for a consignor or consignee.

    Returns:
    - Summary counts for this month / last month / last week / this year
    - 6-month trend (graph-ready)
    - City breakdown with % share (this month, last month, this year)
    - City delta: new cities, dropped cities, declined cities
    - Counterparty breakdown (top consignees/consignors)
    - Counterparty delta: new, dropped, recurring this vs last month
    - Payment mode and delivery type breakdown
    """
    try:
        party_type = type.lower()
        if party_type not in ("consignor", "consignee"):
            return JSONResponse(
                content={"status": "error", "message": "type must be 'consignor' or 'consignee'"},
                status_code=400,
            )
        if not query or not query.strip():
            return JSONResponse(
                content={"status": "error", "message": "query parameter is required"},
                status_code=400,
            )
        result = await _run(get_party_analytics, query.strip(), party_type)
        status_code = 200 if result.get("status") == "success" else 404
        return JSONResponse(content=result, status_code=status_code)
    except Exception as e:
        log.exception("Error in party_analytics: %s", e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ============================================================
# LEDGER ACCOUNTING SYSTEM — groups, ledgers, bills, vouchers
# ============================================================

@app.get("/api/branches")
async def branches_list(is_active: bool = Query(True)):
    """Plain branch picker list — id, name, code. Used by the ledger
    system's branch selector (store the chosen id in localStorage on the
    frontend); omit is_active to include inactive branches too."""
    try:
        result = await _run(list_branches, is_active)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Ledger Groups (chart of accounts) ─────────────────────────

@app.get("/api/ledger/groups/tree")
async def ledger_groups_tree(is_active: bool = Query(True)):
    try:
        result = await _run(list_groups_tree, is_active)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/groups")
async def ledger_groups_list(is_active: bool = Query(True)):
    try:
        result = await _run(list_groups, is_active)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/groups")
async def ledger_groups_create(request: Request):
    try:
        data = await request.json()
        result = await _run(create_group, data, data.get("created_by"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/groups/{group_id}")
async def ledger_groups_get(group_id: str = Path(...)):
    try:
        result = await _run(get_group, group_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/ledger/groups/{group_id}")
async def ledger_groups_update(request: Request, group_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(update_group, group_id, data, data.get("updated_by"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/groups/{group_id}/activate")
async def ledger_groups_activate(request: Request, group_id: str = Path(...)):
    try:
        data = {}
        try:
            data = await request.json()
        except Exception:
            pass
        result = await _run(set_group_status, group_id, True, data.get("updated_by"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/groups/{group_id}/deactivate")
async def ledger_groups_deactivate(request: Request, group_id: str = Path(...)):
    try:
        data = {}
        try:
            data = await request.json()
        except Exception:
            pass
        result = await _run(set_group_status, group_id, False, data.get("updated_by"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Ledgers (accounts) ────────────────────────────────────────

@app.get("/api/ledger/ledgers")
async def ledger_ledgers_list(
    branch_id:  str  = Query(None),
    group_id:   str  = Query(None),
    search:     str  = Query(None),
    is_active:  bool = Query(True),
    page:       int  = Query(1),
    page_size:  int  = Query(50),
):
    try:
        result = await _run(list_ledgers, branch_id, group_id, search, is_active, page, page_size)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/ledgers")
async def ledger_ledgers_create(request: Request):
    try:
        data = await request.json()
        result = await _run(create_ledger, data, data.get("created_by"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/ledgers/{ledger_id}")
async def ledger_ledgers_get(ledger_id: str = Path(...)):
    try:
        result = await _run(get_ledger, ledger_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/ledger/ledgers/{ledger_id}")
async def ledger_ledgers_update(request: Request, ledger_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(update_ledger, ledger_id, data, data.get("updated_by"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/ledgers/{ledger_id}/activate")
async def ledger_ledgers_activate(request: Request, ledger_id: str = Path(...)):
    try:
        data = {}
        try:
            data = await request.json()
        except Exception:
            pass
        result = await _run(set_ledger_status, ledger_id, True, data.get("updated_by"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/ledgers/{ledger_id}/deactivate")
async def ledger_ledgers_deactivate(request: Request, ledger_id: str = Path(...)):
    try:
        data = {}
        try:
            data = await request.json()
        except Exception:
            pass
        result = await _run(set_ledger_status, ledger_id, False, data.get("updated_by"), bool(data.get("force")))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/ledgers/{ledger_id}/balance")
async def ledger_ledgers_balance(ledger_id: str = Path(...)):
    try:
        result = await _run(get_ledger_balance, ledger_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/ledgers/{ledger_id}/statement")
async def ledger_ledgers_statement(
    ledger_id: str = Path(...),
    from_date: str = Query(None),
    to_date:   str = Query(None),
):
    try:
        result = await _run(get_ledger_statement, ledger_id, from_date, to_date)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/ledgers/{ledger_id}/entries")
async def ledger_ledgers_entry(request: Request, ledger_id: str = Path(...)):
    """Add Entry (Dr/Cr): { side, amount, against_ledger_id, voucher_type?, voucher_date?, narration?, created_by }"""
    try:
        result = await _run(post_ledger_entry, ledger_id, await request.json())
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/ledgers/{ledger_id}/merge")
async def ledger_ledgers_merge(request: Request, ledger_id: str = Path(...)):
    """Merge this ledger INTO another: { into_ledger_id, updated_by }"""
    try:
        data = await request.json()
        result = await _run(merge_ledgers, ledger_id, data.get("into_ledger_id"), data.get("updated_by"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Bill References (bill-by-bill) ────────────────────────────

@app.get("/api/ledger/bills")
async def ledger_bills_list(
    ledger_id:    str  = Query(...),
    is_settled:   bool = Query(None),
    direction:    str  = Query(None),     # receivable | payable
    include_void: bool = Query(False),    # bills whose raising voucher was cancelled
):
    try:
        result = await _run(list_bills, ledger_id, is_settled, direction, include_void)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/bills")
async def ledger_bills_create(request: Request):
    try:
        data = await request.json()
        result = await _run(create_bill, data, data.get("created_by"), None)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/bills/{bill_id}")
async def ledger_bills_get(bill_id: str = Path(...)):
    try:
        result = await _run(get_bill, bill_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/ledger/bills/{bill_id}")
async def ledger_bills_update(request: Request, bill_id: str = Path(...)):
    """Body: { reference_no?, due_date?, updated_by } — 409 on a duplicate reference_no in the same ledger."""
    try:
        result = await _run(update_bill, bill_id, await request.json())
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Vouchers (double-entry transactions) ──────────────────────

@app.get("/api/ledger/vouchers")
async def ledger_vouchers_list(
    branch_id:     str  = Query(None),
    voucher_type:  str  = Query(None),
    from_date:     str  = Query(None),
    to_date:       str  = Query(None),
    is_active:     bool = Query(True),
    page:          int  = Query(1),
    page_size:     int  = Query(40),
):
    try:
        result = await _run(list_vouchers, branch_id, voucher_type, from_date, to_date, is_active, page, page_size)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/vouchers")
async def ledger_vouchers_create(request: Request):
    try:
        data = await request.json()
        result = await _run(create_voucher, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/vouchers/{voucher_id}")
async def ledger_vouchers_get(voucher_id: str = Path(...)):
    try:
        result = await _run(get_voucher, voucher_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/ledger/vouchers/{voucher_id}")
async def ledger_vouchers_update(request: Request, voucher_id: str = Path(...)):
    """Edit a voucher in place (same id + voucher_no), in one transaction.
    Body: { voucher_date?, narration?, reference_no?, entries?, updated_by, edit_reason? }"""
    try:
        result = await _run(update_voucher, voucher_id, await request.json())
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Voucher attachments (optional images / PDFs on any transaction; bucket `bill`) ──

@app.get("/api/ledger/vouchers/{voucher_id}/attachments")
async def ledger_voucher_attachments_list(voucher_id: str = Path(...)):
    try:
        from services.ledger.voucher_attachment_service import list_attachments
        return _response(await _run(list_attachments, voucher_id))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/vouchers/{voucher_id}/attachments")
async def ledger_voucher_attachments_upload(
    voucher_id: str = Path(...),
    files: List[UploadFile] = File(...),
    caption: Optional[str] = Form(None),
    user_id: Optional[str] = Form(None),
):
    """multipart/form-data: files (1..10, repeat the field), caption?, user_id?.
    jpg/png/webp/heic/pdf, max 10 MB each, max 25 per transaction."""
    try:
        from services.ledger.voucher_attachment_service import upload_attachments
        payload = [(await f.read(), f.content_type, f.filename) for f in files]
        return _response(await _run(upload_attachments, voucher_id, payload, caption, user_id))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.patch("/api/ledger/vouchers/{voucher_id}/attachments/{attachment_id}")
async def ledger_voucher_attachment_update(request: Request, voucher_id: str = Path(...),
                                           attachment_id: str = Path(...)):
    """Body: { caption }"""
    try:
        from services.ledger.voucher_attachment_service import update_attachment
        return _response(await _run(update_attachment, voucher_id, attachment_id, await request.json()))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.delete("/api/ledger/vouchers/{voucher_id}/attachments/{attachment_id}")
async def ledger_voucher_attachment_delete(voucher_id: str = Path(...), attachment_id: str = Path(...),
                                           user_id: str = Query(None), path: str = Query(None)):
    """Soft delete. Before migration 034 use attachment_id = 'file' and pass ?path=..."""
    try:
        from services.ledger.voucher_attachment_service import delete_attachment
        return _response(await _run(delete_attachment, voucher_id, attachment_id, path, user_id))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/vouchers/bulk-cancel")
async def ledger_vouchers_bulk_cancel(request: Request):
    """Cancel (delete) many entries at once. Body: { voucher_ids: [..], reason?, cancelled_by, dry_run? }"""
    try:
        data = await request.json()
        result = await _run(bulk_cancel_vouchers, data.get("voucher_ids"), data.get("cancelled_by"),
                            data.get("reason"), bool(data.get("dry_run")))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Challan lookup (Bhada jodo / Kaam jodo forms) ──────────────

@app.get("/api/ledger/challans")
async def ledger_challans_search(
    q: str = Query(None), branch_id: str = Query(None), days: int = Query(60),
    limit: int = Query(30), only_dispatched: bool = Query(False), ledger_id: str = Query(None),
):
    try:
        return _response(await _run(search_challans, q, branch_id, days, limit, only_dispatched, ledger_id))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/challans/{challan_no}")
async def ledger_challan_get(challan_no: str = Path(...), branch_id: str = Query(None), ledger_id: str = Query(None)):
    try:
        return _response(await _run(get_challan, challan_no, branch_id, ledger_id))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Hub unloading status (Crossing done / Godown / Not received / Short) ──

@app.get("/api/ledger/hub/challans/{challan_no}")
async def hub_challan_status(challan_no: str = Path(...)):
    """Every bilty's hub status + counts + completion state for one challan."""
    try:
        return _response(await _run(get_challan_hub, challan_no))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/hub/status")
async def hub_set_status(request: Request):
    """{ challan_no?, items: [{gr_no, status, transport_id?, received_packages?, remark?}], post_to_ledger?, updated_by }"""
    try:
        return _response(await _run(set_hub_status, await request.json()))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/hub/challans/{challan_no}/complete")
async def hub_complete_challan(request: Request, challan_no: str = Path(...)):
    """{ updated_by, remark?, confirm_open_items? }"""
    try:
        return _response(await _run(complete_challan, challan_no, await request.json()))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/hub/challans/{challan_no}/reopen")
async def hub_reopen_challan(request: Request, challan_no: str = Path(...)):
    """{ updated_by, reason? }"""
    try:
        return _response(await _run(reopen_challan, challan_no, await request.json()))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/hub/godown")
async def hub_godown(status: str = Query(None), from_date: str = Query(None), to_date: str = Query(None), q: str = Query(None)):
    """Bilties still in godown / short / not received, across all challans."""
    try:
        return _response(await _run(list_godown, status, from_date, to_date, q))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/hub/bilty/{gr_no}/history")
async def hub_bilty_history(gr_no: str = Path(...)):
    try:
        return _response(await _run(bilty_hub_history, gr_no))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Challan-wise accounting ────────────────────────────────────

@app.get("/api/ledger/challan-accounts")
async def ledger_challan_accounts(
    from_date: str = Query(None), to_date: str = Query(None), branch_id: str = Query(None),
    q: str = Query(None), only_missing: bool = Query(False), limit: int = Query(100),
):
    """One row per challan: freight, truck bhada, loading / unloading labour, total expense, margin."""
    try:
        return _response(await _run(list_challan_accounts, from_date, to_date, branch_id, q, only_missing, limit))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/challan-accounts/{challan_no}")
async def ledger_challan_account(challan_no: str = Path(...), branch_id: str = Query(None)):
    """Full hisab of one challan: truck, loading labour, unloading labour, other labour, freight."""
    try:
        return _response(await _run(get_challan_account, challan_no, branch_id))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/vouchers/{voucher_id}/cancel")
async def ledger_vouchers_cancel(request: Request, voucher_id: str = Path(...)):
    try:
        data = {}
        try:
            data = await request.json()
        except Exception:
            pass
        result = await _run(cancel_voucher, voucher_id, data.get("cancelled_by"), data.get("reason"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Audit Log ──────────────────────────────────────────────────

@app.get("/api/ledger/audit-log")
async def ledger_audit_log_list(
    entity_type: str = Query(None),
    entity_id:   str = Query(None),
    page:        int = Query(1),
    page_size:   int = Query(50),
):
    try:
        result = await _run(list_audit_log, entity_type, entity_id, page, page_size)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Transporter Ledger (single-page-friendly wrapper) ──────────

@app.get("/api/ledger/transporters")
async def ledger_transporters_list(branch_id: str = Query(None)):
    try:
        result = await _run(list_transporters, branch_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/transporters")
async def ledger_transporters_create(request: Request):
    try:
        data = await request.json()
        result = await _run(create_transporter, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/transporters/summary")
async def ledger_transporters_summary(
    branch_id: str = Query(None),
    bill_month: str = Query(None, description="e.g. 'JANUARY' — pair with bill_year"),
    bill_year: int = Query(None),
    from_date: str = Query(None, description="YYYY-MM-DD — alternative to bill_month/bill_year"),
    to_date: str = Query(None),
):
    """
    Every transporter's live balance (how much they owe you right now),
    plus — if you pass bill_month+bill_year or from_date+to_date — how
    much was billed to them in that period and how much of it is still
    outstanding. Includes a grand total across every transporter.
    Registered BEFORE /api/ledger/transporters/{ledger_id} on purpose —
    otherwise FastAPI would treat "summary" as a ledger_id.
    """
    try:
        result = await _run(get_transporters_summary, branch_id, bill_month, bill_year, from_date, to_date)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/transporters/{ledger_id}")
async def ledger_transporters_detail(ledger_id: str = Path(...)):
    try:
        result = await _run(get_transporter_detail, ledger_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/transporters/{ledger_id}/pf-bill")
async def ledger_transporters_pf_bill(request: Request, ledger_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(raise_pf_bill, ledger_id, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/transporters/{ledger_id}/payable-bill")
async def ledger_transporters_payable_bill(request: Request, ledger_id: str = Path(...)):
    """A bill THIS transporter raised against YOU — same ledger as pf-bill,
    opposite direction. Settle it later via .../give with this bill's id
    as bill_reference_id."""
    try:
        data = await request.json()
        result = await _run(raise_payable_bill, ledger_id, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/transporters/{ledger_id}/collect")
async def ledger_transporters_collect(request: Request, ledger_id: str = Path(...)):
    """Money collected FROM this transporter (against a bill, or on account)."""
    try:
        data = await request.json()
        result = await _run(collect_transporter_payment, ledger_id, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/transporters/{ledger_id}/give")
async def ledger_transporters_give(request: Request, ledger_id: str = Path(...)):
    """Money given TO this transporter (e.g. an advance)."""
    try:
        data = await request.json()
        result = await _run(give_transporter_payment, ledger_id, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Truck Bhada (per-trip driver/truck expense) ─────────────────

@app.get("/api/ledger/drivers")
async def ledger_drivers_list(branch_id: str = Query(None)):
    try:
        result = await _run(list_drivers, branch_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/drivers")
async def ledger_drivers_create(request: Request):
    try:
        data = await request.json()
        result = await _run(create_driver, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/drivers/{ledger_id}")
async def ledger_drivers_detail(ledger_id: str = Path(...)):
    try:
        result = await _run(get_driver_detail, ledger_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/drivers/{ledger_id}/bhada")
async def ledger_drivers_bhada(request: Request, ledger_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(add_trip_bhada, ledger_id, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/drivers/{ledger_id}/pay")
async def ledger_drivers_pay(request: Request, ledger_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(pay_driver, ledger_id, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Labour Kharcha (per-truck labour expense) ───────────────────

@app.get("/api/ledger/labour")
async def ledger_labour_list(branch_id: str = Query(None)):
    try:
        result = await _run(list_labour, branch_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/labour")
async def ledger_labour_create(request: Request):
    try:
        data = await request.json()
        result = await _run(create_labour, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/labour/{ledger_id}")
async def ledger_labour_detail(ledger_id: str = Path(...)):
    try:
        result = await _run(get_labour_detail, ledger_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/labour/{ledger_id}/expense")
async def ledger_labour_expense(request: Request, ledger_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(add_labour_expense, ledger_id, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/labour/{ledger_id}/pay")
async def ledger_labour_pay(request: Request, ledger_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(pay_labour, ledger_id, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Party ledgers (consignor / consignee) + Custom bilty ledgers ──

async def _pl(func, *args):
    try:
        return _response(await _run(func, *args))
    except Exception as e:
        log.exception("Error in %s: %s", func.__name__, e)
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/party-ledgers")
async def party_ledgers_list(branch_id: str = Query(None), kind: str = Query(None)):
    """Party + custom bilty ledgers with balance and bilty totals. kind: party | custom"""
    return await _pl(list_party_ledgers, branch_id, kind)


@app.post("/api/ledger/party-ledgers")
async def party_ledgers_create(request: Request):
    """Create a party ledger (imports the party's existing bilties) or a custom ledger."""
    return await _pl(create_party_ledger, await request.json())


@app.get("/api/ledger/party-ledgers/parties")
async def party_ledgers_parties(type: str = Query(...), q: str = Query("")):
    """Consignor / consignee master search for the 'New party ledger' picker."""
    return await _pl(search_parties, type, q)


@app.get("/api/ledger/party-ledgers/name-variants")
async def party_ledgers_name_variants(type: str = Query(...), q: str = Query(...)):
    """Every spelling of a party name on bilties, with counts — to fill match_names."""
    return await _pl(name_variants, type, q)


@app.get("/api/ledger/party-ledgers/bilty-search")
async def party_ledgers_bilty_search(
    q: str = Query(None), bilty_type: str = Query("both"), from_date: str = Query(None),
    to_date: str = Query(None), payment_mode: str = Query(None), branch_id: str = Query(None),
    limit: int = Query(50), group_id: str = Query(None),
):
    """Search regular + manual bilties (GR no / consignor / consignee, or a bilty group); each row says which ledger it's in."""
    return await _pl(search_bilties, q, bilty_type, from_date, to_date, payment_mode, branch_id, limit, group_id)


@app.post("/api/ledger/party-ledgers/auto-add")
async def party_ledgers_auto_add(request: Request):
    """Call after saving a MANUAL (station) bilty: { bilty_type: 'manual', bilty_id, user_id }."""
    data = await request.json()
    if data.get("bilty_type") not in ("regular", "manual") or not data.get("bilty_id"):
        return JSONResponse(content={"status": "error", "message": "bilty_type and bilty_id are required"}, status_code=400)
    try:
        result = await _run(on_bilty_saved, data["bilty_type"], data["bilty_id"], data.get("user_id"))
        return JSONResponse(content=result, status_code=200 if result.get("status") != "error" else 400)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/party-ledgers/{ledger_id}")
async def party_ledgers_get(ledger_id: str = Path(...)):
    return await _pl(get_party_ledger, ledger_id)


@app.put("/api/ledger/party-ledgers/{ledger_id}/profile")
async def party_ledgers_profile(request: Request, ledger_id: str = Path(...)):
    """{ party_name?, match_names?, gstin?, auto_add?, own_branch_only?, updated_by }"""
    return await _pl(update_party_profile, ledger_id, await request.json())


@app.get("/api/ledger/party-ledgers/{ledger_id}/bilties")
async def party_ledgers_bilties(ledger_id: str = Path(...), status: str = Query(None), q: str = Query(None),
                                page: int = Query(1), page_size: int = Query(50)):
    """Bilties in this ledger with bill balance. status: open | settled"""
    return await _pl(list_ledger_bilties, ledger_id, status, q, page, page_size)


@app.post("/api/ledger/party-ledgers/{ledger_id}/bilties")
async def party_ledgers_add_bilties(request: Request, ledger_id: str = Path(...)):
    """{ items: [{bilty_type: 'regular'|'manual', bilty_id}], added_by }"""
    return await _pl(add_bilties, ledger_id, await request.json())


@app.delete("/api/ledger/party-ledgers/{ledger_id}/bilties/{link_id}")
async def party_ledgers_remove_bilty(ledger_id: str = Path(...), link_id: str = Path(...),
                                     user_id: str = Query(None), reason: str = Query(None)):
    return await _pl(remove_bilty, ledger_id, link_id, user_id, reason)


@app.post("/api/ledger/party-ledgers/{ledger_id}/bill")
async def party_ledgers_bill(request: Request, ledger_id: str = Path(...)):
    """Enter billed amounts: { items: [{link_id, amount}], date?, updated_by } — 'to be billed' bilties become owed."""
    return await _pl(bill_bilties, ledger_id, await request.json())


@app.post("/api/ledger/party-ledgers/{ledger_id}/sync")
async def party_ledgers_sync(request: Request, ledger_id: str = Path(...)):
    """{ dry_run (default true), from_date?, to_date?, user_id } — preview / add the party's new bilties."""
    return await _pl(sync_party_ledger, ledger_id, await request.json())


@app.post("/api/ledger/party-ledgers/{ledger_id}/collect")
async def party_ledgers_collect(request: Request, ledger_id: str = Path(...)):
    """Payment received: { branch_id, amount, payment_mode, bank_ledger_id?, allocations?, bill_reference_id?, date?, narration?, created_by }"""
    return await _pl(collect_from_party, ledger_id, await request.json())


@app.put("/api/ledger/party-ledgers/{ledger_id}/collect/{voucher_id}")
async def party_ledgers_collect_edit(request: Request, ledger_id: str = Path(...), voucher_id: str = Path(...)):
    return await _party_edit(collect_from_party, ledger_id, voucher_id, request)


# ── Transport ledgers (per bilty, from challans received at the hub) ──

@app.get("/api/ledger/transport-ledgers")
async def transport_ledgers_list(branch_id: str = Query(None), strict_branch: bool = Query(False)):
    """Transport ledgers (one per company) with balance, bilty count, to-pay / kaat / pf totals.
    They live in the hub's books, so branch_id is ignored unless strict_branch=true."""
    return await _pl(list_transport_ledgers, branch_id, strict_branch)


@app.post("/api/ledger/transport-ledgers")
async def transport_ledgers_create(request: Request):
    """{ transport_id, branch_id, created_by, ledger_id?, name?, allow_zero_kaat? }"""
    return await _pl(create_transport_ledger, await request.json())


@app.get("/api/ledger/transport-ledgers/challans")
async def transport_ledgers_challans(from_date: str = Query(None), to_date: str = Query(None),
                                     branch_id: str = Query(None), page: int = Query(1), page_size: int = Query(30)):
    """Challans received at the hub with assigned / unassigned bilty counts."""
    return await _pl(list_received_challans, from_date, to_date, branch_id, page, page_size)


@app.get("/api/ledger/transport-ledgers/challans/{challan_no}")
async def transport_ledgers_challan(challan_no: str = Path(...)):
    """Bilties of one received challan with station, parties, to-pay/paid, kaat, pf and the suggested transport."""
    return await _pl(get_challan_bilties, challan_no)


@app.post("/api/ledger/transport-ledgers/challans/{challan_no}/auto-assign")
async def transport_ledgers_auto_assign(request: Request, challan_no: str = Path(...)):
    """{ dry_run (default true), allow_zero_kaat?, branch_id?, updated_by }"""
    return await _pl(auto_assign_challan, challan_no, await request.json())


@app.get("/api/ledger/transport-ledgers/unassigned")
async def transport_ledgers_unassigned(from_date: str = Query(None), to_date: str = Query(None),
                                       branch_id: str = Query(None), only_undetected: bool = Query(False),
                                       include_settled: bool = Query(True)):
    """Received bilties in no transport ledger (with suggestion or the reason none was found). Default: last 30 days."""
    return await _pl(list_unassigned, from_date, to_date, branch_id, only_undetected, include_settled)


@app.get("/api/ledger/transport-ledgers/transport-options")
async def transport_ledgers_options(station_city_id: str = Query(None), q: str = Query(None), grouped: bool = Query(True),
                                     all_stations: bool = Query(False)):
    """Transport companies for the pick dropdown. With station_city_id (the bilty's station) only
    transports AT that station are returned; all_stations=true lifts that."""
    return await _pl(transport_options, station_city_id, q, grouped, all_stations)


@app.post("/api/ledger/transport-ledgers/kaat")
async def transport_ledgers_set_kaat(request: Request):
    """Add a kaat rate for bilties that have none:
    { gr_nos, transport_id, pricing_mode?, rate, dd?, save_station_rate?, assign?, updated_by }"""
    return await _pl(set_bilty_kaat, await request.json())


@app.post("/api/ledger/transport-ledgers/bilty-changed")
async def transport_ledgers_bilty_changed(request: Request):
    """Call after editing a MANUAL (station) bilty: { gr_no | gr_nos, user_id } — regular bilties sync on save."""
    return await _pl(bilty_changed, await request.json())


@app.post("/api/ledger/transport-ledgers/assign")
async def transport_ledgers_assign(request: Request):
    """{ items: [{gr_no, ledger_id?|transport_id?}], allow_zero_kaat?, create_missing_ledgers?, branch_id?, updated_by }"""
    return await _pl(assign_bilties, await request.json())


@app.get("/api/ledger/transport-ledgers/{ledger_id}")
async def transport_ledgers_get(ledger_id: str = Path(...)):
    return await _pl(get_transport_ledger, ledger_id)


@app.put("/api/ledger/transport-ledgers/{ledger_id}")
async def transport_ledgers_update(request: Request, ledger_id: str = Path(...)):
    """{ add_transport_ids?, remove_transport_ids?, allow_zero_kaat?, updated_by }"""
    return await _pl(update_transport_ledger, ledger_id, await request.json())


@app.get("/api/ledger/transport-ledgers/{ledger_id}/bilties")
async def transport_ledgers_bilties(ledger_id: str = Path(...), challan_no: str = Query(None),
                                    payment_mode: str = Query(None), status: str = Query(None), q: str = Query(None),
                                    page: int = Query(1), page_size: int = Query(50)):
    return await _pl(list_transport_ledger_bilties, ledger_id, challan_no, payment_mode, status, q, page, page_size)


@app.delete("/api/ledger/transport-ledgers/{ledger_id}/bilties/{link_id}")
async def transport_ledgers_unassign(ledger_id: str = Path(...), link_id: str = Path(...),
                                     user_id: str = Query(None), reason: str = Query(None)):
    return await _pl(unassign_bilty, ledger_id, link_id, user_id, reason)


@app.post("/api/ledger/transport-ledgers/{ledger_id}/merge")
async def transport_ledgers_merge(request: Request, ledger_id: str = Path(...)):
    """Fold this transport ledger INTO another: { into_ledger_id, updated_by }"""
    return await _pl(merge_transport_ledgers, ledger_id, await request.json())


@app.post("/api/ledger/transport-ledgers/{ledger_id}/refresh")
async def transport_ledgers_refresh(request: Request, ledger_id: str = Path(...)):
    """{ dry_run (default true), updated_by } — follow kaat edited on the kaat screens."""
    return await _pl(refresh_transport_ledger, ledger_id, await request.json())


# ── Party screen EDITS (same body as the create call) ───────────

async def _party_edit(func, ledger_id: str, voucher_id: str, request: Request):
    try:
        data = await _run(prepare_party_edit, voucher_id, await request.json())
        result = await _run(func, ledger_id, data, voucher_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.put("/api/ledger/transporters/{ledger_id}/pf-bill/{voucher_id}")
async def ledger_transporters_pf_bill_edit(request: Request, ledger_id: str = Path(...), voucher_id: str = Path(...)):
    return await _party_edit(raise_pf_bill, ledger_id, voucher_id, request)

@app.put("/api/ledger/transporters/{ledger_id}/payable-bill/{voucher_id}")
async def ledger_transporters_payable_bill_edit(request: Request, ledger_id: str = Path(...), voucher_id: str = Path(...)):
    return await _party_edit(raise_payable_bill, ledger_id, voucher_id, request)

@app.put("/api/ledger/transporters/{ledger_id}/collect/{voucher_id}")
async def ledger_transporters_collect_edit(request: Request, ledger_id: str = Path(...), voucher_id: str = Path(...)):
    return await _party_edit(collect_transporter_payment, ledger_id, voucher_id, request)

@app.put("/api/ledger/transporters/{ledger_id}/give/{voucher_id}")
async def ledger_transporters_give_edit(request: Request, ledger_id: str = Path(...), voucher_id: str = Path(...)):
    return await _party_edit(give_transporter_payment, ledger_id, voucher_id, request)

@app.put("/api/ledger/drivers/{ledger_id}/bhada/{voucher_id}")
async def ledger_drivers_bhada_edit(request: Request, ledger_id: str = Path(...), voucher_id: str = Path(...)):
    return await _party_edit(add_trip_bhada, ledger_id, voucher_id, request)

@app.put("/api/ledger/drivers/{ledger_id}/pay/{voucher_id}")
async def ledger_drivers_pay_edit(request: Request, ledger_id: str = Path(...), voucher_id: str = Path(...)):
    return await _party_edit(pay_driver, ledger_id, voucher_id, request)

@app.put("/api/ledger/labour/{ledger_id}/expense/{voucher_id}")
async def ledger_labour_expense_edit(request: Request, ledger_id: str = Path(...), voucher_id: str = Path(...)):
    return await _party_edit(add_labour_expense, ledger_id, voucher_id, request)

@app.put("/api/ledger/labour/{ledger_id}/pay/{voucher_id}")
async def ledger_labour_pay_edit(request: Request, ledger_id: str = Path(...), voucher_id: str = Path(...)):
    return await _party_edit(pay_labour, ledger_id, voucher_id, request)


# ── Cash Manager (Galla) ─────────────────────────────────────────

@app.get("/api/ledger/cash-manager")
async def ledger_cash_manager(
    branch_id: str = Query(...),
    from_date: str = Query(None),
    to_date:   str = Query(None),
    cash_ledger_id: str = Query(None),
):
    try:
        result = await _run(get_cash_manager, branch_id, from_date, to_date, cash_ledger_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/cash-manager/expense")
async def ledger_cash_manager_expense(request: Request):
    try:
        data = await request.json()
        result = await _run(add_cash_expense, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Bank ledgers (list + default) ───────────────────────────────

@app.get("/api/ledger/cash-ledgers")
async def ledger_cash_ledgers(branch_id: str = Query(None)):
    """Every active cash (galla) ledger, all branches - for the 'Cash: which galla?' picker."""
    try:
        return _response(await _run(list_cash_ledgers, branch_id))
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/banks")
async def ledger_banks_list(branch_id: str = Query(...)):
    try:
        result = await _run(list_banks, branch_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/banks/{ledger_id}/set-default")
async def ledger_banks_set_default(request: Request, ledger_id: str = Path(...)):
    try:
        data = await request.json()
        result = await _run(set_default_bank, ledger_id, data.get("branch_id"))
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Ledgers overview (browse all, group-wise) ───────────────────

@app.get("/api/ledger/overview")
async def ledger_overview(branch_id: str = Query(None)):
    try:
        result = await _run(get_ledger_overview, branch_id)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Quick Entry (Income / Expense in cash or bank — no Dr/Cr) ──

@app.post("/api/ledger/quick/income")
async def ledger_quick_income(request: Request):
    try:
        data = await request.json()
        result = await _run(record_income, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/quick/expense")
async def ledger_quick_expense(request: Request):
    try:
        data = await request.json()
        result = await _run(record_expense, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/delivery")
async def ledger_delivery_summary(
    branch_id: str = Query(...),
    from_date:  str = Query(None),
    to_date:    str = Query(None),
):
    """THE combined Kanpur Delivery page: every income AND expense entry,
    merged into one chronological, day-grouped feed. This is the one to
    build the page around."""
    try:
        result = await _run(get_delivery_summary, branch_id, from_date, to_date)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/delivery/income")
async def ledger_delivery_income_list(
    branch_id: str = Query(...),
    from_date:  str = Query(None),
    to_date:    str = Query(None),
):
    """Income side only — the real Delivery Income ledger's balance + statement."""
    try:
        result = await _run(get_delivery_income, branch_id, from_date, to_date)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.get("/api/ledger/delivery/expense")
async def ledger_delivery_expense_list(
    branch_id: str = Query(...),
    from_date:  str = Query(None),
    to_date:    str = Query(None),
):
    """Expense side only — the real Delivery Expense ledger's balance + statement."""
    try:
        result = await _run(get_delivery_expense, branch_id, from_date, to_date)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/delivery/income")
async def ledger_delivery_income(request: Request):
    try:
        data = await request.json()
        result = await _run(record_delivery_income, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/api/ledger/delivery/expense")
async def ledger_delivery_expense(request: Request):
    try:
        data = await request.json()
        result = await _run(record_delivery_expense, data)
        return _response(result)
    except Exception as e:
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


# ── Startup ──


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app:app", host="0.0.0.0", port=5000, reload=True)
