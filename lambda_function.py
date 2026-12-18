"""
TravelGo AWS Lambda Function (Serverless Search & Booking Processor)
Exposed via Amazon API Gateway (HTTP API) for GET /search, POST /bookings/process, and GET /health.
Uses only Python standard library + boto3 (pre-installed in AWS Lambda Python 3.12 runtime)
so students can deploy it directly without external layers or NAT Gateway VPC complexity.
"""

import json
import logging
import os
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

logger = logging.getLogger("travelgo_lambda")
logger.setLevel(logging.INFO)

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
BOOKINGS_TABLE_NAME = os.environ.get("DYNAMODB_BOOKINGS_TABLE", "TravelGo_Bookings")
CLOUDWATCH_NAMESPACE = os.environ.get("CLOUDWATCH_NAMESPACE", "TravelGo/App")

dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
cloudwatch = boto3.client("cloudwatch", region_name=AWS_REGION)


class DecimalEncoder(json.JSONEncoder):
    """Serialize DynamoDB Decimal numbers cleanly to float/int."""

    def default(self, obj):
        if isinstance(obj, Decimal):
            return int(obj) if obj % 1 == 0 else float(obj)
        return super().default(obj)


def _response(status_code: int, payload: dict) -> dict:
    """Build an API Gateway HTTP API / REST API compatible JSON response."""
    return {
        "statusCode": status_code,
        "headers": {
            "Content-Type": "application/json",
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
            "Access-Control-Allow-Headers": "Content-Type,Authorization",
        },
        "body": json.dumps(payload, cls=DecimalEncoder),
    }


def _emit_metric(metric_name: str, value: float = 1.0, unit: str = "Count") -> None:
    """Emit a custom CloudWatch metric without failing the request on telemetry errors."""
    try:
        cloudwatch.put_metric_data(
            Namespace=CLOUDWATCH_NAMESPACE,
            MetricData=[
                {
                    "MetricName": metric_name,
                    "Value": value,
                    "Unit": unit,
                    "Timestamp": datetime.now(timezone.utc),
                }
            ],
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("CloudWatch metric emission skipped: %s", exc)


def _query_all_by_pk(table, pk_value: str) -> list:
    """Query all items for a partition key in TravelGo_Bookings with pagination."""
    items = []
    kwargs = {"KeyConditionExpression": Key("user_id").eq(pk_value)}
    while True:
        resp = table.query(**kwargs)
        items.extend(resp.get("Items", []))
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        kwargs["ExclusiveStartKey"] = last_key
    return items


def _handle_search(params: dict) -> dict:
    """Search travel catalog stored in DynamoDB and attach live bus seat counts."""
    mode = (params.get("mode") or "all").strip().lower()
    origin = (params.get("origin") or "").strip().lower()
    destination = (params.get("destination") or "").strip().lower()
    category = (params.get("category") or "all").strip().lower()
    travel_date = (params.get("travel_date") or "").strip()
    max_price_raw = (params.get("max_price") or "").strip()

    max_price = None
    if max_price_raw:
        try:
            max_price = float(max_price_raw)
            if max_price <= 0:
                return _response(400, {"error": "max_price must be greater than 0."})
        except ValueError:
            return _response(400, {"error": "max_price must be a valid number."})

    if mode not in {"all", "bus", "train", "flight", "hotel"}:
        return _response(400, {"error": "Invalid mode. Use all, bus, train, flight, or hotel."})

    if category not in {"all", "budget", "luxury"}:
        return _response(400, {"error": "Invalid hotel category. Use all, budget, or luxury."})

    table = dynamodb.Table(BOOKINGS_TABLE_NAME)
    try:
        catalog_items = _query_all_by_pk(table, "CATALOG")
    except ClientError as exc:
        logger.error("DynamoDB catalog query failed: %s", exc.response["Error"]["Code"])
        return _response(502, {"error": "Unable to read catalog from DynamoDB."})

    results = []
    for item in catalog_items:
        item_mode = str(item.get("mode", "")).lower()
        if mode != "all" and item_mode != mode:
            continue

        item_origin = str(item.get("origin", "")).lower()
        item_dest = str(item.get("destination", "")).lower()
        item_cat = str(item.get("category", "")).lower()
        price = float(item.get("price", 0))

        if origin and origin not in item_origin:
            continue
        if destination and destination not in item_dest:
            continue
        if item_mode == "hotel" and category != "all" and item_cat != category:
            continue
        if max_price is not None and price > max_price:
            continue

        enriched = dict(item)
        if item_mode == "bus" and travel_date:
            seat_pk = f"SEATLOCK#{item.get('item_id')}#{travel_date}"
            try:
                taken = _query_all_by_pk(table, seat_pk)
                total_seats = int(item.get("total_seats", 32))
                enriched["booked_seats"] = [s.get("booking_id") for s in taken]
                enriched["seats_available"] = max(0, total_seats - len(taken))
            except ClientError:
                enriched["booked_seats"] = []
                enriched["seats_available"] = int(item.get("total_seats", 32))
        results.append(enriched)

    results.sort(key=lambda x: (str(x.get("mode", "")), float(x.get("price", 0))))
    _emit_metric("LambdaSearchExecuted", 1.0)
    logger.info("Search completed: mode=%s count=%d", mode, len(results))
    return _response(200, {"count": len(results), "results": results})


def _handle_booking_process(body: dict) -> dict:
    """Validate booking input, verify bus seat availability, and compute authoritative totals."""
    mode = str(body.get("mode", "")).strip().lower()
    item_id = str(body.get("item_id", "")).strip()
    travel_date = str(body.get("travel_date", "")).strip()
    seat_number = str(body.get("seat_number", "")).strip().upper()
    passengers_raw = body.get("passengers_or_guests", 1)
    nights_raw = body.get("nights", 1)

    if mode not in {"bus", "train", "flight", "hotel"}:
        return _response(400, {"error": "Invalid booking mode."})
    if not item_id or not travel_date:
        return _response(400, {"error": "item_id and travel_date are required."})

    try:
        datetime.strptime(travel_date, "%Y-%m-%d")
    except ValueError:
        return _response(400, {"error": "travel_date must be formatted as YYYY-MM-DD."})

    try:
        quantity = int(passengers_raw)
        nights = int(nights_raw)
        if quantity < 1 or quantity > 6 or nights < 1 or nights > 30:
            raise ValueError("Out of range")
    except (TypeError, ValueError):
        return _response(400, {"error": "Invalid passenger/guest count or nights."})

    table = dynamodb.Table(BOOKINGS_TABLE_NAME)
    try:
        catalog_resp = table.get_item(Key={"user_id": "CATALOG", "booking_id": item_id})
        catalog_item = catalog_resp.get("Item")
    except ClientError as exc:
        logger.error("DynamoDB catalog lookup failed: %s", exc.response["Error"]["Code"])
        return _response(502, {"error": "Failed to verify travel option in DynamoDB."})

    if not catalog_item or str(catalog_item.get("mode", "")).lower() != mode:
        return _response(404, {"error": "Selected travel option was not found."})

    if mode == "bus":
        if not seat_number:
            return _response(400, {"error": "A bus seat selection is required."})
        seat_pk = f"SEATLOCK#{item_id}#{travel_date}"
        try:
            seat_resp = table.get_item(Key={"user_id": seat_pk, "booking_id": seat_number})
            if seat_resp.get("Item"):
                return _response(
                    409,
                    {"error": f"Seat {seat_number} is already reserved for {travel_date}."},
                )
        except ClientError as exc:
            logger.error("DynamoDB seat check failed: %s", exc.response["Error"]["Code"])
            return _response(502, {"error": "Unable to verify bus seat availability."})

    unit_price = Decimal(str(catalog_item.get("price", "0")))
    multiplier = Decimal(nights) if mode == "hotel" else Decimal(quantity)
    base_amount = (unit_price * multiplier).quantize(Decimal("0.01"))
    tax_rate = Decimal("0.05") if mode in {"bus", "train"} else Decimal("0.12")
    service_fee = Decimal("2.50") if mode in {"bus", "train"} else Decimal("8.00")
    tax_amount = (base_amount * tax_rate + service_fee).quantize(Decimal("0.01"))
    total_amount = (base_amount + tax_amount).quantize(Decimal("0.01"))

    _emit_metric("LambdaBookingProcessed", 1.0)
    logger.info("Processed booking quote: mode=%s item_id=%s", mode, item_id)
    return _response(
        200,
        {
            "validated": True,
            "mode": mode,
            "item_id": item_id,
            "title": catalog_item.get("title"),
            "origin": catalog_item.get("origin", ""),
            "destination": catalog_item.get("destination", ""),
            "base_amount": float(base_amount),
            "tax_amount": float(tax_amount),
            "total_amount": float(total_amount),
            "processed_at": datetime.now(timezone.utc).isoformat(),
        },
    )


def lambda_handler(event, context):
    """AWS Lambda entry point for API Gateway HTTP API (v2) and REST API (v1)."""
    http_info = event.get("requestContext", {}).get("http", {})
    method = (http_info.get("method") or event.get("httpMethod") or "GET").upper()
    path = event.get("rawPath") or event.get("path") or "/"

    # Strip stage prefix if present (e.g., /prod/search -> /search)
    for stage in ("/prod", "/dev", "/default", "/$default"):
        if path.startswith(stage + "/"):
            path = path[len(stage) :]
            break

    if method == "OPTIONS":
        return _response(200, {"ok": True})

    if method == "GET" and path.endswith("/health"):
        return _response(200, {"status": "ok", "service": "TravelGo-Lambda", "region": AWS_REGION})

    if method == "GET" and path.endswith("/search"):
        params = event.get("queryStringParameters") or {}
        return _handle_search(params)

    if method == "POST" and path.endswith("/bookings/process"):
        raw_body = event.get("body") or "{}"
        try:
            parsed_body = json.loads(raw_body) if isinstance(raw_body, str) else raw_body
        except json.JSONDecodeError:
            return _response(400, {"error": "Invalid JSON request body."})
        return _handle_booking_process(parsed_body)

    return _response(404, {"error": f"Route not found: {method} {path}"})
