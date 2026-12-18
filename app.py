"""
TravelGo: Cloud-Based Travel Booking Platform (Single-File Flask Backend)
Integrates Amazon EC2, Cognito, DynamoDB, RDS (MySQL), SNS, S3, CloudFront,
API Gateway + AWS Lambda, IAM Instance Profile, and Amazon CloudWatch.
"""

import base64
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps

import boto3
import click
import pymysql
import requests
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv
from flask import (
    Flask,
    abort,
    flash,
    redirect,
    render_template,
    request,
    session,
    url_for,
)

# Load .env when running locally or when explicitly present on EC2
load_dotenv()

# ---------------------------------------------------------------------------
# Application & Security Configuration
# ---------------------------------------------------------------------------
app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("FLASK_SECRET_KEY") or secrets.token_hex(32)
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["SESSION_COOKIE_SECURE"] = (
    os.environ.get("SESSION_COOKIE_SECURE", "false").strip().lower() == "true"
)

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
COGNITO_USER_POOL_ID = os.environ.get("COGNITO_USER_POOL_ID", "")
COGNITO_CLIENT_ID = os.environ.get("COGNITO_CLIENT_ID", "")
COGNITO_CLIENT_SECRET = os.environ.get("COGNITO_CLIENT_SECRET", "")

DYNAMODB_USERS_TABLE = os.environ.get("DYNAMODB_USERS_TABLE", "TravelGo_Users")
DYNAMODB_BOOKINGS_TABLE = os.environ.get("DYNAMODB_BOOKINGS_TABLE", "TravelGo_Bookings")

RDS_HOST = os.environ.get("RDS_HOST", "")
RDS_PORT = int(os.environ.get("RDS_PORT", "3306"))
RDS_USER = os.environ.get("RDS_USER", "")
RDS_PASSWORD = os.environ.get("RDS_PASSWORD", "")
RDS_DB_NAME = os.environ.get("RDS_DB_NAME", "travelgo")

SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "")
S3_BUCKET_NAME = os.environ.get("S3_BUCKET_NAME", "")
CLOUDFRONT_BASE_URL = os.environ.get("CLOUDFRONT_BASE_URL", "").rstrip("/")
API_GATEWAY_URL = os.environ.get("API_GATEWAY_URL", "").rstrip("/")

CLOUDWATCH_ENABLED = os.environ.get("CLOUDWATCH_ENABLED", "true").strip().lower() == "true"
CLOUDWATCH_LOG_GROUP = os.environ.get("CLOUDWATCH_LOG_GROUP", "TravelGo-App-Logs")
CLOUDWATCH_NAMESPACE = os.environ.get("CLOUDWATCH_NAMESPACE", "TravelGo/App")

# ---------------------------------------------------------------------------
# Logging Configuration (Never log credentials, tokens, or sensitive PII)
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("travelgo")

# ---------------------------------------------------------------------------
# AWS SDK (Boto3) Clients - Uses IAM Instance Profile on EC2
# ---------------------------------------------------------------------------
cognito_client = boto3.client("cognito-idp", region_name=AWS_REGION)
dynamodb_resource = boto3.resource("dynamodb", region_name=AWS_REGION)
sns_client = boto3.client("sns", region_name=AWS_REGION)
s3_client = boto3.client("s3", region_name=AWS_REGION)
cloudwatch_client = boto3.client("cloudwatch", region_name=AWS_REGION)
logs_client = boto3.client("logs", region_name=AWS_REGION)

EMAIL_REGEX = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
BUS_SEAT_ROWS = list(range(1, 9))
BUS_SEAT_COLS = ["A", "B", "C", "D"]
VALID_BUS_SEATS = {f"{row}{col}" for row in BUS_SEAT_ROWS for col in BUS_SEAT_COLS}


# ---------------------------------------------------------------------------
# Synthetic Sample Catalog (Seeded into RDS & DynamoDB via `flask init-data`)
# ---------------------------------------------------------------------------
SAMPLE_TRAVEL_OPTIONS = [
    {
        "option_id": "BUS-101",
        "mode": "bus",
        "provider_name": "BlueLine Express Coaches",
        "route_code": "BL-402",
        "origin": "New York",
        "destination": "Boston",
        "departure_time": "07:30",
        "arrival_time": "12:00",
        "duration_label": "4h 30m",
        "base_price": Decimal("39.00"),
        "total_seats": 32,
        "amenities": "Wi-Fi, USB Power, Reclining Seats",
        "image_key": "destinations/bus-express.svg",
    },
    {
        "option_id": "BUS-102",
        "mode": "bus",
        "provider_name": "Liberty Sleeper Coach",
        "route_code": "LS-118",
        "origin": "New York",
        "destination": "Washington DC",
        "departure_time": "09:15",
        "arrival_time": "13:45",
        "duration_label": "4h 30m",
        "base_price": Decimal("44.50"),
        "total_seats": 32,
        "amenities": "Wi-Fi, AC, Extra Legroom",
        "image_key": "destinations/bus-express.svg",
    },
    {
        "option_id": "BUS-103",
        "mode": "bus",
        "provider_name": "Pacific Coast Shuttle",
        "route_code": "PC-209",
        "origin": "San Francisco",
        "destination": "Los Angeles",
        "departure_time": "08:00",
        "arrival_time": "15:15",
        "duration_label": "7h 15m",
        "base_price": Decimal("52.00"),
        "total_seats": 32,
        "amenities": "Panoramic Windows, Restroom, Wi-Fi",
        "image_key": "destinations/bus-express.svg",
    },
    {
        "option_id": "BUS-104",
        "mode": "bus",
        "provider_name": "LoneStar Highway Line",
        "route_code": "LH-305",
        "origin": "Austin",
        "destination": "Dallas",
        "departure_time": "14:00",
        "arrival_time": "17:20",
        "duration_label": "3h 20m",
        "base_price": Decimal("29.00"),
        "total_seats": 32,
        "amenities": "AC, Power Outlets, Bottled Water",
        "image_key": "destinations/bus-express.svg",
    },
    {
        "option_id": "TRN-201",
        "mode": "train",
        "provider_name": "Northeast MetroRail",
        "route_code": "MR-710",
        "origin": "New York",
        "destination": "Boston",
        "departure_time": "08:15",
        "arrival_time": "11:55",
        "duration_label": "3h 40m",
        "base_price": Decimal("78.00"),
        "total_seats": 120,
        "amenities": "Cafe Car, High-Speed Wi-Fi, Quiet Zone",
        "image_key": "destinations/train-rail.svg",
    },
    {
        "option_id": "TRN-202",
        "mode": "train",
        "provider_name": "Capital Corridor Rail",
        "route_code": "CC-504",
        "origin": "New York",
        "destination": "Washington DC",
        "departure_time": "10:30",
        "arrival_time": "13:35",
        "duration_label": "3h 05m",
        "base_price": Decimal("85.00"),
        "total_seats": 140,
        "amenities": "Reserved Coach, Power Outlets, Bistro",
        "image_key": "destinations/train-rail.svg",
    },
    {
        "option_id": "TRN-203",
        "mode": "train",
        "provider_name": "Cascade Coastal Rail",
        "route_code": "CR-882",
        "origin": "Seattle",
        "destination": "Portland",
        "departure_time": "09:40",
        "arrival_time": "13:10",
        "duration_label": "3h 30m",
        "base_price": Decimal("49.00"),
        "total_seats": 100,
        "amenities": "Scenic Lounge, Wi-Fi, Bike Storage",
        "image_key": "destinations/train-rail.svg",
    },
    {
        "option_id": "TRN-204",
        "mode": "train",
        "provider_name": "Midwest Heartland Express",
        "route_code": "MH-319",
        "origin": "Chicago",
        "destination": "St. Louis",
        "departure_time": "13:20",
        "arrival_time": "18:10",
        "duration_label": "4h 50m",
        "base_price": Decimal("56.00"),
        "total_seats": 110,
        "amenities": "Dining Car, Wide Seats, Free Luggage",
        "image_key": "destinations/train-rail.svg",
    },
    {
        "option_id": "FLT-301",
        "mode": "flight",
        "provider_name": "SkyLink Airlines",
        "route_code": "SL-104",
        "origin": "New York",
        "destination": "Chicago",
        "departure_time": "06:45",
        "arrival_time": "08:30",
        "duration_label": "2h 45m",
        "base_price": Decimal("165.00"),
        "total_seats": 180,
        "amenities": "Carry-On Included, In-Flight Snacks, Wi-Fi",
        "image_key": "destinations/flight-sky.svg",
    },
    {
        "option_id": "FLT-302",
        "mode": "flight",
        "provider_name": "AeroNova Jet",
        "route_code": "AN-442",
        "origin": "San Francisco",
        "destination": "Seattle",
        "departure_time": "11:00",
        "arrival_time": "13:10",
        "duration_label": "2h 10m",
        "base_price": Decimal("142.00"),
        "total_seats": 160,
        "amenities": "Seatback Entertainment, Refreshments",
        "image_key": "destinations/flight-sky.svg",
    },
    {
        "option_id": "FLT-303",
        "mode": "flight",
        "provider_name": "SunCrest Air",
        "route_code": "SC-771",
        "origin": "Boston",
        "destination": "Miami",
        "departure_time": "14:25",
        "arrival_time": "17:55",
        "duration_label": "3h 30m",
        "base_price": Decimal("198.00"),
        "total_seats": 175,
        "amenities": "Checked Bag Option, USB-C Charging",
        "image_key": "destinations/flight-sky.svg",
    },
    {
        "option_id": "FLT-304",
        "mode": "flight",
        "provider_name": "CloudNine Aviation",
        "route_code": "CN-908",
        "origin": "Dallas",
        "destination": "Denver",
        "departure_time": "16:10",
        "arrival_time": "17:35",
        "duration_label": "2h 25m",
        "base_price": Decimal("134.00"),
        "total_seats": 150,
        "amenities": "Priority Boarding, Complimentary Beverage",
        "image_key": "destinations/flight-sky.svg",
    },
]

SAMPLE_HOTELS = [
    {
        "hotel_id": "HTL-401",
        "name": "HarborView Budget Inn",
        "city": "Boston",
        "category": "budget",
        "star_rating": Decimal("3.4"),
        "price_per_night": Decimal("89.00"),
        "rooms_available": 18,
        "amenities": "Free Wi-Fi, Continental Breakfast, 24h Front Desk",
        "description": "Clean, transit-friendly budget stay steps from South Station.",
        "image_key": "destinations/hotel-budget.svg",
    },
    {
        "hotel_id": "HTL-402",
        "name": "MetroPod Economy Suites",
        "city": "New York",
        "category": "budget",
        "star_rating": Decimal("3.6"),
        "price_per_night": Decimal("115.00"),
        "rooms_available": 24,
        "amenities": "High-Speed Wi-Fi, Workspace, Self Check-In",
        "description": "Smart compact rooms designed for value-focused city travelers.",
        "image_key": "destinations/hotel-budget.svg",
    },
    {
        "hotel_id": "HTL-403",
        "name": "Cedar Grove Traveler Lodge",
        "city": "Seattle",
        "category": "budget",
        "star_rating": Decimal("3.5"),
        "price_per_night": Decimal("94.00"),
        "rooms_available": 14,
        "amenities": "Free Parking, Coffee Bar, Laundry Access",
        "description": "Comfortable neighborhood lodge with direct light-rail access.",
        "image_key": "destinations/hotel-budget.svg",
    },
    {
        "hotel_id": "HTL-404",
        "name": "The Grand Horizon Palace",
        "city": "Boston",
        "category": "luxury",
        "star_rating": Decimal("4.9"),
        "price_per_night": Decimal("340.00"),
        "rooms_available": 9,
        "amenities": "Rooftop Spa, Fine Dining, Concierge, Valet",
        "description": "Five-star waterfront suites with skyline views and full spa.",
        "image_key": "destinations/hotel-luxury.svg",
    },
    {
        "hotel_id": "HTL-405",
        "name": "Aurelia Sky Tower Hotel",
        "city": "New York",
        "category": "luxury",
        "star_rating": Decimal("4.8"),
        "price_per_night": Decimal("420.00"),
        "rooms_available": 7,
        "amenities": "Infinity Pool, Executive Lounge, Chauffeur Service",
        "description": "Flagship Manhattan luxury sanctuary with Michelin-inspired dining.",
        "image_key": "destinations/hotel-luxury.svg",
    },
    {
        "hotel_id": "HTL-406",
        "name": "Coral Bay Resort & Spa",
        "city": "Miami",
        "category": "luxury",
        "star_rating": Decimal("4.9"),
        "price_per_night": Decimal("385.00"),
        "rooms_available": 11,
        "amenities": "Private Beach Club, Wellness Spa, Oceanfront Terrace",
        "description": "Resort-style coastal escape featuring private cabanas and butler service.",
        "image_key": "destinations/hotel-luxury.svg",
    },
]


# ---------------------------------------------------------------------------
# CloudWatch Telemetry Helpers (Non-Blocking & Secret-Free)
# ---------------------------------------------------------------------------
def emit_cloudwatch_metric(metric_name: str, value: float = 1.0, unit: str = "Count") -> None:
    """Publish a custom application metric to Amazon CloudWatch."""
    if not CLOUDWATCH_ENABLED:
        return
    try:
        cloudwatch_client.put_metric_data(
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
    except (BotoCoreError, ClientError) as exc:
        logger.warning("CloudWatch metric skipped (%s): %s", metric_name, exc)


def emit_cloudwatch_log(event_type: str, message: str, metadata: dict | None = None) -> None:
    """Write a structured, secret-free log event to stdout and CloudWatch Logs."""
    safe_meta = metadata or {}
    payload = {
        "event": event_type,
        "message": message,
        "meta": safe_meta,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    logger.info("%s | %s | %s", event_type, message, json.dumps(safe_meta))
    if not CLOUDWATCH_ENABLED:
        return
    stream_name = f"ec2-app-{datetime.now(timezone.utc).strftime('%Y-%m-%d')}"
    try:
        try:
            logs_client.create_log_group(logGroupName=CLOUDWATCH_LOG_GROUP)
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ResourceAlreadyExistsException":
                raise
        try:
            logs_client.create_log_stream(
                logGroupName=CLOUDWATCH_LOG_GROUP, logStreamName=stream_name
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ResourceAlreadyExistsException":
                raise
        logs_client.put_log_events(
            logGroupName=CLOUDWATCH_LOG_GROUP,
            logStreamName=stream_name,
            logEvents=[
                {
                    "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
                    "message": json.dumps(payload),
                }
            ],
        )
    except (BotoCoreError, ClientError) as exc:
        logger.warning("CloudWatch log delivery skipped: %s", exc)


# ---------------------------------------------------------------------------
# RDS MySQL Helper
# ---------------------------------------------------------------------------
def get_rds_connection():
    """Create a PyMySQL connection to Amazon RDS."""
    if not RDS_HOST or not RDS_USER or not RDS_DB_NAME:
        raise RuntimeError(
            "RDS configuration is incomplete. Check RDS_HOST, RDS_USER, and RDS_DB_NAME in .env."
        )
    return pymysql.connect(
        host=RDS_HOST,
        port=RDS_PORT,
        user=RDS_USER,
        password=RDS_PASSWORD,
        database=RDS_DB_NAME,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=5,
        autocommit=False,
    )


# ---------------------------------------------------------------------------
# Cognito Helper
# ---------------------------------------------------------------------------
def _cognito_secret_hash(username: str) -> str | None:
    """Compute Cognito SECRET_HASH only when COGNITO_CLIENT_SECRET is configured."""
    if not COGNITO_CLIENT_SECRET:
        return None
    msg = (username + COGNITO_CLIENT_ID).encode("utf-8")
    digest = hmac.new(
        COGNITO_CLIENT_SECRET.encode("utf-8"), msg, digestmod=hashlib.sha256
    ).digest()
    return base64.b64encode(digest).decode("utf-8")


# ---------------------------------------------------------------------------
# Security: CSRF Protection & Auth Decorator
# ---------------------------------------------------------------------------
def _get_csrf_token() -> str:
    """Return or create a per-session CSRF token."""
    token = session.get("_csrf_token")
    if not token:
        token = secrets.token_urlsafe(32)
        session["_csrf_token"] = token
    return token


@app.before_request
def verify_csrf_token():
    """Verify CSRF token on all state-changing POST requests."""
    if request.method == "POST":
        expected = session.get("_csrf_token")
        provided = request.form.get("csrf_token") or request.headers.get("X-CSRF-Token")
        if not expected or not provided or not hmac.compare_digest(expected, provided):
            abort(400, description="Invalid or missing CSRF token. Please refresh and try again.")


@app.context_processor
def inject_template_globals():
    """Expose CSRF token, current user, and CloudFront asset base URL to all templates."""
    return {
        "csrf_token": _get_csrf_token(),
        "current_user": session.get("user"),
        "asset_base_url": CLOUDFRONT_BASE_URL,
        "api_gateway_url": API_GATEWAY_URL,
        "today_iso": date.today().isoformat(),
    }


def login_required(view_func):
    """Require an authenticated Cognito-backed session for protected routes."""

    @wraps(view_func)
    def wrapped(*args, **kwargs):
        user = session.get("user")
        if not user or not user.get("user_id"):
            flash("Please log in to continue.", "warning")
            return redirect(url_for("login", next=request.path))
        return view_func(*args, **kwargs)

    return wrapped


# ---------------------------------------------------------------------------
# DynamoDB Data Helpers (Paginated Queries & Seat Locks)
# ---------------------------------------------------------------------------
def query_bookings_paginated(partition_key: str) -> list:
    """Query all items for a partition key from DynamoDB TravelGo_Bookings using pagination."""
    table = dynamodb_resource.Table(DYNAMODB_BOOKINGS_TABLE)
    items = []
    kwargs = {"KeyConditionExpression": Key("user_id").eq(partition_key)}
    while True:
        response = table.query(**kwargs)
        items.extend(response.get("Items", []))
        last_key = response.get("LastEvaluatedKey")
        if not last_key:
            break
        kwargs["ExclusiveStartKey"] = last_key
    return items


def get_taken_bus_seats(option_id: str, travel_date: str) -> set[str]:
    """Return all currently reserved seat numbers for a given bus and travel date."""
    if not travel_date:
        return set()
    seat_pk = f"SEATLOCK#{option_id}#{travel_date}"
    try:
        items = query_bookings_paginated(seat_pk)
        return {str(item["booking_id"]) for item in items if "booking_id" in item}
    except (BotoCoreError, ClientError) as exc:
        logger.error("Failed to fetch taken bus seats: %s", exc)
        return set()


# ---------------------------------------------------------------------------
# Routes: Health & Landing Page
# ---------------------------------------------------------------------------
@app.route("/health")
def health():
    """Lightweight health endpoint for EC2/ALB verification without leaking secrets."""
    return {
        "status": "ok",
        "service": "TravelGo",
        "region": AWS_REGION,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }, 200


@app.route("/")
def index():
    """Home page showcasing all 4 travel modes and CloudFront-delivered destinations."""
    featured_hotels = []
    try:
        with get_rds_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT hotel_id, name, city, category, star_rating, price_per_night, image_key "
                    "FROM hotels ORDER BY star_rating DESC LIMIT 3"
                )
                featured_hotels = cur.fetchall()
    except Exception as exc:  # noqa: BLE001
        logger.warning("Could not load featured hotels on home page: %s", exc)

    return render_template("index.html", featured_hotels=featured_hotels)


# ---------------------------------------------------------------------------
# Routes: Authentication (Amazon Cognito + RDS + DynamoDB)
# ---------------------------------------------------------------------------
@app.route("/register", methods=["GET", "POST"])
def register():
    """Register a new user in Amazon Cognito, RDS, and DynamoDB."""
    if request.method == "GET":
        return render_template("register.html")

    full_name = (request.form.get("full_name") or "").strip()
    email = (request.form.get("email") or "").strip().lower()
    phone = (request.form.get("phone") or "").strip()
    password = request.form.get("password") or ""
    confirm_password = request.form.get("confirm_password") or ""

    if len(full_name) < 2 or len(full_name) > 100:
        flash("Full name must be between 2 and 100 characters.", "danger")
        return render_template("register.html"), 400
    if not EMAIL_REGEX.match(email):
        flash("Please enter a valid email address.", "danger")
        return render_template("register.html"), 400
    if len(password) < 8:
        flash("Password must be at least 8 characters long (Cognito policy).", "danger")
        return render_template("register.html"), 400
    if password != confirm_password:
        flash("Passwords do not match.", "danger")
        return render_template("register.html"), 400
    if not COGNITO_CLIENT_ID:
        flash("Cognito configuration is missing on the server (.env).", "danger")
        return render_template("register.html"), 500

    try:
        signup_kwargs = {
            "ClientId": COGNITO_CLIENT_ID,
            "Username": email,
            "Password": password,
            "UserAttributes": [
                {"Name": "email", "Value": email},
                {"Name": "name", "Value": full_name},
            ],
        }
        secret_hash = _cognito_secret_hash(email)
        if secret_hash:
            signup_kwargs["SecretHash"] = secret_hash

        cognito_resp = cognito_client.sign_up(**signup_kwargs)
        user_sub = cognito_resp["UserSub"]
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        msg = exc.response["Error"].get("Message", "Registration failed.")
        emit_cloudwatch_metric("AuthFailure", 1.0)
        logger.warning("Cognito sign_up error (%s)", code)
        if code == "UsernameExistsException":
            flash("An account with this email already exists. Please log in or verify.", "warning")
        elif code in {"InvalidPasswordException", "InvalidParameterException"}:
            flash(f"Cognito validation error: {msg}", "danger")
        else:
            flash("Unable to register with Amazon Cognito. Check server logs.", "danger")
        return render_template("register.html"), 400
    except BotoCoreError as exc:
        logger.error("Cognito network/SDK error during registration: %s", exc)
        flash("Could not reach Amazon Cognito. Verify IAM role and network settings.", "danger")
        return render_template("register.html"), 502

    # Persist non-secret user profile in RDS and DynamoDB
    now_iso = datetime.now(timezone.utc).isoformat()
    try:
        with get_rds_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO users (user_id, email, full_name, phone)
                    VALUES (%s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE full_name = VALUES(full_name), phone = VALUES(phone)
                    """,
                    (user_sub, email, full_name, phone or None),
                )
            conn.commit()
    except Exception as exc:  # noqa: BLE001
        logger.error("RDS user sync failed after Cognito sign_up: %s", exc)

    try:
        users_table = dynamodb_resource.Table(DYNAMODB_USERS_TABLE)
        users_table.put_item(
            Item={
                "user_id": user_sub,
                "email": email,
                "full_name": full_name,
                "phone": phone,
                "sns_subscription_status": "NOT_SUBSCRIBED",
                "created_at": now_iso,
                "total_bookings": 0,
            }
        )
    except (BotoCoreError, ClientError) as exc:
        logger.error("DynamoDB user sync failed after Cognito sign_up: %s", exc)

    session["pending_verification_email"] = email
    emit_cloudwatch_log("USER_REGISTERED", "New user registered via Cognito", {"user_id": user_sub})
    flash(
        "Account created! Check your email for the 6-digit Amazon Cognito verification code.",
        "success",
    )
    return redirect(url_for("verify"))


@app.route("/verify", methods=["GET", "POST"])
def verify():
    """Confirm Cognito email verification code or resend a new code."""
    pending_email = session.get("pending_verification_email", "")
    if request.method == "GET":
        return render_template("verify.html", email=pending_email)

    action = request.form.get("action", "confirm")
    email = (request.form.get("email") or "").strip().lower()
    code = (request.form.get("code") or "").strip()

    if not EMAIL_REGEX.match(email):
        flash("Please provide a valid email address.", "danger")
        return render_template("verify.html", email=email), 400

    try:
        if action == "resend":
            kwargs = {"ClientId": COGNITO_CLIENT_ID, "Username": email}
            secret_hash = _cognito_secret_hash(email)
            if secret_hash:
                kwargs["SecretHash"] = secret_hash
            cognito_client.resend_confirmation_code(**kwargs)
            flash("A new verification code was sent to your email.", "info")
            return render_template("verify.html", email=email)

        if not code or len(code) < 4:
            flash("Please enter the verification code from your email.", "danger")
            return render_template("verify.html", email=email), 400

        kwargs = {
            "ClientId": COGNITO_CLIENT_ID,
            "Username": email,
            "ConfirmationCode": code,
        }
        secret_hash = _cognito_secret_hash(email)
        if secret_hash:
            kwargs["SecretHash"] = secret_hash
        cognito_client.confirm_sign_up(**kwargs)
        session.pop("pending_verification_email", None)
        flash("Email verified! You can now log in to TravelGo.", "success")
        return redirect(url_for("login"))
    except ClientError as exc:
        err_code = exc.response["Error"]["Code"]
        err_msg = exc.response["Error"].get("Message", "Verification failed.")
        logger.warning("Cognito verify error (%s)", err_code)
        flash(f"Verification error: {err_msg}", "danger")
        return render_template("verify.html", email=email), 400
    except BotoCoreError as exc:
        logger.error("Cognito SDK error during verify: %s", exc)
        flash("Unable to reach Amazon Cognito.", "danger")
        return render_template("verify.html", email=email), 502


@app.route("/login", methods=["GET", "POST"])
def login():
    """Authenticate user via Amazon Cognito USER_PASSWORD_AUTH flow."""
    if request.method == "GET":
        return render_template("login.html")

    email = (request.form.get("email") or "").strip().lower()
    password = request.form.get("password") or ""

    if not EMAIL_REGEX.match(email) or not password:
        flash("Email and password are required.", "danger")
        return render_template("login.html"), 400
    if not COGNITO_CLIENT_ID:
        flash("Cognito configuration is missing on the server (.env).", "danger")
        return render_template("login.html"), 500

    try:
        auth_params = {"USERNAME": email, "PASSWORD": password}
        secret_hash = _cognito_secret_hash(email)
        if secret_hash:
            auth_params["SECRET_HASH"] = secret_hash

        auth_resp = cognito_client.initiate_auth(
            ClientId=COGNITO_CLIENT_ID,
            AuthFlow="USER_PASSWORD_AUTH",
            AuthParameters=auth_params,
        )
        access_token = auth_resp["AuthenticationResult"]["AccessToken"]
        user_info = cognito_client.get_user(AccessToken=access_token)
        attrs = {a["Name"]: a["Value"] for a in user_info.get("UserAttributes", [])}
        user_sub = attrs.get("sub")
        full_name = attrs.get("name") or email.split("@")[0]
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        emit_cloudwatch_metric("AuthFailure", 1.0)
        logger.warning("Cognito login failure (%s)", code)
        if code == "UserNotConfirmedException":
            session["pending_verification_email"] = email
            flash("Your email is not verified yet. Please enter your verification code.", "warning")
            return redirect(url_for("verify"))
        flash("Invalid email or password.", "danger")
        return render_template("login.html"), 401
    except BotoCoreError as exc:
        logger.error("Cognito SDK error during login: %s", exc)
        flash("Could not connect to Amazon Cognito.", "danger")
        return render_template("login.html"), 502

    # Ensure user profile exists in RDS & update DynamoDB last_login_at
    now_iso = datetime.now(timezone.utc).isoformat()
    try:
        with get_rds_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO users (user_id, email, full_name)
                    VALUES (%s, %s, %s)
                    ON DUPLICATE KEY UPDATE email = VALUES(email), full_name = VALUES(full_name)
                    """,
                    (user_sub, email, full_name),
                )
            conn.commit()
    except Exception as exc:  # noqa: BLE001
        logger.warning("RDS user sync warning on login: %s", exc)

    try:
        users_table = dynamodb_resource.Table(DYNAMODB_USERS_TABLE)
        users_table.update_item(
            Key={"user_id": user_sub},
            UpdateExpression="SET email = :e, full_name = :n, last_login_at = :l",
            ExpressionAttributeValues={":e": email, ":n": full_name, ":l": now_iso},
        )
    except (BotoCoreError, ClientError) as exc:
        logger.warning("DynamoDB login timestamp update skipped: %s", exc)

    session["user"] = {
        "user_id": user_sub,
        "email": email,
        "full_name": full_name,
        "access_token": access_token,
    }
    emit_cloudwatch_log("USER_LOGIN", "User signed in via Cognito", {"user_id": user_sub})
    flash(f"Welcome back, {full_name}!", "success")
    next_url = request.args.get("next") or ""
    if next_url.startswith("/") and not next_url.startswith("//"):
        return redirect(next_url)
    return redirect(url_for("dashboard"))


@app.route("/logout", methods=["POST"])
def logout():
    """Sign out of Cognito session and clear local Flask session cookie."""
    user = session.get("user") or {}
    access_token = user.get("access_token")
    if access_token:
        try:
            cognito_client.global_sign_out(AccessToken=access_token)
        except (BotoCoreError, ClientError):
            pass
    session.clear()
    flash("You have been logged out.", "info")
    return redirect(url_for("index"))


# ---------------------------------------------------------------------------
# Routes: Search & Hotel Filtering (API Gateway + Lambda & RDS)
# ---------------------------------------------------------------------------
@app.route("/hotels")
def hotels():
    """Shortcut route focusing on Hotel search with Budget/Luxury filters."""
    category = request.args.get("category", "all")
    destination = request.args.get("destination", "")
    return redirect(url_for("search", mode="hotel", category=category, destination=destination))


@app.route("/search")
def search():
    """Search buses, trains, flights, and hotels via API Gateway -> Lambda and RDS."""
    mode = (request.args.get("mode") or "all").strip().lower()
    origin = (request.args.get("origin") or "").strip()
    destination = (request.args.get("destination") or "").strip()
    travel_date = (request.args.get("travel_date") or date.today().isoformat()).strip()
    category = (request.args.get("category") or "all").strip().lower()
    max_price_raw = (request.args.get("max_price") or "").strip()

    if mode not in {"all", "bus", "train", "flight", "hotel"}:
        mode = "all"
    if category not in {"all", "budget", "luxury"}:
        category = "all"

    max_price = None
    if max_price_raw:
        try:
            max_price = float(max_price_raw)
        except ValueError:
            flash("Max price must be a valid number.", "danger")
            max_price_raw = ""

    api_results = []
    lambda_status = "not_configured"
    if API_GATEWAY_URL:
        try:
            resp = requests.get(
                f"{API_GATEWAY_URL}/search",
                params={
                    "mode": mode,
                    "origin": origin,
                    "destination": destination,
                    "travel_date": travel_date,
                    "category": category,
                    "max_price": max_price_raw,
                },
                timeout=8,
            )
            if resp.status_code == 200:
                payload = resp.json()
                api_results = payload.get("results", [])
                lambda_status = "connected"
                emit_cloudwatch_metric("SearchExecuted", 1.0)
            else:
                lambda_status = f"error_{resp.status_code}"
                flash(
                    f"API Gateway search returned HTTP {resp.status_code}. "
                    "Falling back to RDS catalog view.",
                    "warning",
                )
        except requests.RequestException as exc:
            lambda_status = "unreachable"
            logger.error("API Gateway /search request failed: %s", exc)
            flash(
                "Could not reach Amazon API Gateway for serverless search. "
                "Displaying catalog directly from Amazon RDS.",
                "warning",
            )
    else:
        flash("API_GATEWAY_URL is not configured yet. Showing catalog from Amazon RDS.", "info")

    # Fetch structured RDS records (enriches descriptions, amenities, and acts as RDS source of truth)
    rds_transport = []
    rds_hotels = []
    try:
        with get_rds_connection() as conn:
            with conn.cursor() as cur:
                if mode in {"all", "bus", "train", "flight"}:
                    sql = "SELECT * FROM travel_options WHERE 1=1"
                    params = []
                    if mode != "all":
                        sql += " AND mode = %s"
                        params.append(mode)
                    if origin:
                        sql += " AND LOWER(origin) LIKE %s"
                        params.append(f"%{origin.lower()}%")
                    if destination:
                        sql += " AND LOWER(destination) LIKE %s"
                        params.append(f"%{destination.lower()}%")
                    if max_price is not None:
                        sql += " AND base_price <= %s"
                        params.append(max_price)
                    sql += " ORDER BY mode, base_price ASC"
                    cur.execute(sql, params)
                    rds_transport = cur.fetchall()

                if mode in {"all", "hotel"}:
                    sql = "SELECT * FROM hotels WHERE 1=1"
                    params = []
                    if destination:
                        sql += " AND LOWER(city) LIKE %s"
                        params.append(f"%{destination.lower()}%")
                    if category in {"budget", "luxury"}:
                        sql += " AND category = %s"
                        params.append(category)
                    if max_price is not None:
                        sql += " AND price_per_night <= %s"
                        params.append(max_price)
                    sql += " ORDER BY price_per_night ASC"
                    cur.execute(sql, params)
                    rds_hotels = cur.fetchall()
    except Exception as exc:  # noqa: BLE001
        logger.error("RDS search query failed: %s", exc)
        flash("Unable to query Amazon RDS catalog. Check RDS connectivity and .env.", "danger")

    # Merge live DynamoDB bus seat availability from API Gateway or direct DynamoDB lookup
    seats_map = {
        r.get("item_id"): r.get("seats_available")
        for r in api_results
        if r.get("mode") == "bus" and "seats_available" in r
    }
    for row in rds_transport:
        if row["mode"] == "bus":
            if row["option_id"] in seats_map:
                row["seats_available"] = seats_map[row["option_id"]]
            else:
                taken = get_taken_bus_seats(row["option_id"], travel_date)
                row["seats_available"] = max(0, int(row["total_seats"]) - len(taken))

    return render_template(
        "search.html",
        transport_options=rds_transport,
        hotels=rds_hotels,
        lambda_status=lambda_status,
        lambda_count=len(api_results),
        filters={
            "mode": mode,
            "origin": origin,
            "destination": destination,
            "travel_date": travel_date,
            "category": category,
            "max_price": max_price_raw,
        },
    )


# ---------------------------------------------------------------------------
# Routes: Booking Flow (Bus Seat Picker, API Gateway -> Lambda, DynamoDB, RDS, SNS)
# ---------------------------------------------------------------------------
@app.route("/book/<mode>/<item_id>", methods=["GET", "POST"])
@login_required
def book(mode, item_id):
    """Display booking & bus seat-selection page and process reservations."""
    mode = mode.lower().strip()
    if mode not in {"bus", "train", "flight", "hotel"}:
        abort(404)

    if request.method == "POST":
        travel_date = (
            request.form.get("travel_date")
            or request.args.get("travel_date")
            or date.today().isoformat()
        ).strip()
    else:
        travel_date = (request.args.get("travel_date") or date.today().isoformat()).strip()

    item = None
    try:
        with get_rds_connection() as conn:
            with conn.cursor() as cur:
                if mode == "hotel":
                    cur.execute("SELECT * FROM hotels WHERE hotel_id = %s", (item_id,))
                else:
                    cur.execute(
                        "SELECT * FROM travel_options WHERE option_id = %s AND mode = %s",
                        (item_id, mode),
                    )
                item = cur.fetchone()
    except Exception as exc:  # noqa: BLE001
        logger.error("RDS item lookup failed: %s", exc)
        flash("Database error while loading travel option.", "danger")
        return redirect(url_for("search"))

    if not item:
        flash("The selected travel option could not be found.", "warning")
        return redirect(url_for("search"))

    taken_seats = get_taken_bus_seats(item_id, travel_date) if mode == "bus" else set()

    if request.method == "GET":
        return render_template(
            "book.html",
            mode=mode,
            item=item,
            travel_date=travel_date,
            taken_seats=sorted(taken_seats),
            seat_rows=BUS_SEAT_ROWS,
            seat_cols=BUS_SEAT_COLS,
        )

    # POST: Validate and process booking
    user = session["user"]
    seat_number = (request.form.get("seat_number") or "").strip().upper()
    checkout_date = (request.form.get("checkout_date") or "").strip()

    try:
        parsed_travel_date = datetime.strptime(travel_date, "%Y-%m-%d").date()
    except ValueError:
        flash("Invalid travel date format. Use YYYY-MM-DD.", "danger")
        return render_template(
            "book.html",
            mode=mode,
            item=item,
            travel_date=date.today().isoformat(),
            taken_seats=sorted(taken_seats),
            seat_rows=BUS_SEAT_ROWS,
            seat_cols=BUS_SEAT_COLS,
        ), 400

    try:
        passengers_or_guests = int(request.form.get("passengers_or_guests", "1"))
        if passengers_or_guests < 1 or passengers_or_guests > 6:
            raise ValueError
    except ValueError:
        flash("Passengers/guests must be between 1 and 6.", "danger")
        return redirect(url_for("book", mode=mode, item_id=item_id, travel_date=travel_date))

    nights = 1
    if mode == "hotel":
        try:
            nights = int(request.form.get("nights", "1"))
            if nights < 1 or nights > 30:
                raise ValueError
        except ValueError:
            flash("Hotel stay length must be between 1 and 30 nights.", "danger")
            return redirect(url_for("book", mode=mode, item_id=item_id, travel_date=travel_date))
        if not checkout_date:
            checkout_date = (parsed_travel_date + timedelta(days=nights)).isoformat()

    if mode == "bus":
        if seat_number not in VALID_BUS_SEATS:
            flash("Please choose a valid bus seat from the cabin map (1A - 8D).", "danger")
            return render_template(
                "book.html",
                mode=mode,
                item=item,
                travel_date=travel_date,
                taken_seats=sorted(taken_seats),
                seat_rows=BUS_SEAT_ROWS,
                seat_cols=BUS_SEAT_COLS,
            ), 400
        passengers_or_guests = 1  # One seat per bus booking for clean atomic seat-lock demo

    if not API_GATEWAY_URL:
        flash(
            "API_GATEWAY_URL is not configured. Please deploy API Gateway + Lambda first.",
            "danger",
        )
        return redirect(url_for("book", mode=mode, item_id=item_id, travel_date=travel_date))

    # Step 1: Process and validate pricing via API Gateway -> AWS Lambda
    try:
        gw_resp = requests.post(
            f"{API_GATEWAY_URL}/bookings/process",
            json={
                "mode": mode,
                "item_id": item_id,
                "travel_date": travel_date,
                "seat_number": seat_number,
                "passengers_or_guests": passengers_or_guests,
                "nights": nights,
            },
            timeout=8,
        )
        gw_data = gw_resp.json()
        if gw_resp.status_code != 200:
            flash(gw_data.get("error", "Booking validation failed in Lambda."), "danger")
            return redirect(url_for("book", mode=mode, item_id=item_id, travel_date=travel_date))
    except (requests.RequestException, ValueError) as exc:
        logger.error("API Gateway /bookings/process error: %s", exc)
        flash(
            "Could not process booking via Amazon API Gateway / AWS Lambda. Check logs.",
            "danger",
        )
        return redirect(url_for("book", mode=mode, item_id=item_id, travel_date=travel_date))

    booking_id = f"TG-{uuid.uuid4().hex[:8].upper()}"
    now_iso = datetime.now(timezone.utc).isoformat()
    title = (
        f"{item['name']} ({item['category'].title()})"
        if mode == "hotel"
        else f"{item['provider_name']} ({item['route_code']})"
    )
    origin_val = "" if mode == "hotel" else item["origin"]
    dest_val = item["city"] if mode == "hotel" else item["destination"]

    base_amount = Decimal(str(gw_data["base_amount"]))
    tax_amount = Decimal(str(gw_data["tax_amount"]))
    total_amount = Decimal(str(gw_data["total_amount"]))

    ddb_booking_item = {
        "user_id": {"S": user["user_id"]},
        "booking_id": {"S": booking_id},
        "booking_type": {"S": mode},
        "item_id": {"S": item_id},
        "title": {"S": title},
        "origin": {"S": origin_val},
        "destination": {"S": dest_val},
        "travel_date": {"S": travel_date},
        "checkout_date": {"S": checkout_date},
        "seat_number": {"S": seat_number},
        "passengers_or_guests": {"N": str(passengers_or_guests)},
        "nights": {"N": str(nights)},
        "base_amount": {"N": str(base_amount)},
        "tax_amount": {"N": str(tax_amount)},
        "total_amount": {"N": str(total_amount)},
        "status": {"S": "CONFIRMED"},
        "created_at": {"S": now_iso},
    }

    # Step 2: Atomic DynamoDB Write (with Seat Lock transaction for buses)
    ddb_client = dynamodb_resource.meta.client
    seat_pk = f"SEATLOCK#{item_id}#{travel_date}"
    try:
        if mode == "bus":
            ddb_client.transact_write_items(
                TransactItems=[
                    {
                        "Put": {
                            "TableName": DYNAMODB_BOOKINGS_TABLE,
                            "Item": ddb_booking_item,
                            "ConditionExpression": "attribute_not_exists(booking_id)",
                        }
                    },
                    {
                        "Put": {
                            "TableName": DYNAMODB_BOOKINGS_TABLE,
                            "Item": {
                                "user_id": {"S": seat_pk},
                                "booking_id": {"S": seat_number},
                                "owner_booking_id": {"S": booking_id},
                                "owner_user_id": {"S": user["user_id"]},
                                "created_at": {"S": now_iso},
                            },
                            "ConditionExpression": "attribute_not_exists(booking_id)",
                        }
                    },
                ]
            )
        else:
            ddb_client.put_item(
                TableName=DYNAMODB_BOOKINGS_TABLE,
                Item=ddb_booking_item,
                ConditionExpression="attribute_not_exists(booking_id)",
            )
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        logger.warning("DynamoDB booking write failed (%s)", code)
        if code == "TransactionCanceledException":
            flash(
                f"Seat {seat_number} was just booked by another traveler. Please pick another seat.",
                "danger",
            )
        else:
            flash("Failed to store booking in Amazon DynamoDB. Check IAM permissions.", "danger")
        return redirect(url_for("book", mode=mode, item_id=item_id, travel_date=travel_date))
    except BotoCoreError as exc:
        logger.error("DynamoDB SDK error: %s", exc)
        flash("Could not reach Amazon DynamoDB.", "danger")
        return redirect(url_for("book", mode=mode, item_id=item_id, travel_date=travel_date))

    # Step 3: Persist Structured Relational Record in Amazon RDS (with compensating rollback on failure)
    try:
        with get_rds_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO bookings (
                        booking_id, user_id, booking_type, item_id, title,
                        origin, destination, travel_date, checkout_date, seat_number,
                        passengers_or_guests, base_amount, tax_amount, total_amount, status
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'CONFIRMED')
                    """,
                    (
                        booking_id,
                        user["user_id"],
                        mode,
                        item_id,
                        title,
                        origin_val or None,
                        dest_val,
                        travel_date,
                        checkout_date or None,
                        seat_number or None,
                        passengers_or_guests,
                        base_amount,
                        tax_amount,
                        total_amount,
                    ),
                )
            conn.commit()
    except Exception as exc:  # noqa: BLE001
        logger.error("RDS booking insert failed; rolling back DynamoDB write: %s", exc)
        try:
            bookings_tbl = dynamodb_resource.Table(DYNAMODB_BOOKINGS_TABLE)
            bookings_tbl.delete_item(Key={"user_id": user["user_id"], "booking_id": booking_id})
            if mode == "bus":
                bookings_tbl.delete_item(Key={"user_id": seat_pk, "booking_id": seat_number})
        except Exception as rollback_exc:  # noqa: BLE001
            logger.error("Compensating DynamoDB rollback failed: %s", rollback_exc)
        flash("Booking failed while saving to Amazon RDS. No reservation was created.", "danger")
        return redirect(url_for("book", mode=mode, item_id=item_id, travel_date=travel_date))

    # Increment user booking count in DynamoDB TravelGo_Users
    try:
        dynamodb_resource.Table(DYNAMODB_USERS_TABLE).update_item(
            Key={"user_id": user["user_id"]},
            UpdateExpression="ADD total_bookings :inc",
            ExpressionAttributeValues={":inc": 1},
        )
    except (BotoCoreError, ClientError):
        pass

    # Step 4: Publish Non-PII Confirmation Alert to Amazon SNS
    sns_notice = "SNS topic is not configured."
    if SNS_TOPIC_ARN:
        route_text = f"{origin_val} -> {dest_val}" if origin_val else dest_val
        seat_text = f" | Seat: {seat_number}" if seat_number else ""
        alert_body = (
            f"TravelGo Booking Confirmed\n"
            f"Booking ID: {booking_id}\n"
            f"Mode: {mode.upper()}\n"
            f"Itinerary: {title} ({route_text})\n"
            f"Travel Date: {travel_date}{seat_text}\n"
            f"Total Paid: ${total_amount}\n"
            f"Status: CONFIRMED\n\n"
            f"Note: For privacy protection, customer PII is omitted from topic alerts."
        )
        try:
            sns_resp = sns_client.publish(
                TopicArn=SNS_TOPIC_ARN,
                Subject=f"TravelGo Booking Confirmed - {booking_id}",
                Message=alert_body,
            )
            sns_notice = (
                f"Alert accepted by Amazon SNS (MessageId: {sns_resp['MessageId']}). "
                "Email delivery requires a confirmed subscription on the SNS topic."
            )
        except (BotoCoreError, ClientError) as exc:
            logger.warning("SNS confirmation publish failed: %s", exc)
            sns_notice = "Booking saved, but Amazon SNS notification failed (check IAM/Topic ARN)."

    emit_cloudwatch_metric("BookingCreated", 1.0)
    emit_cloudwatch_log(
        "BOOKING_CREATED",
        "Booking confirmed across Lambda, DynamoDB, and RDS",
        {"booking_id": booking_id, "mode": mode, "user_id": user["user_id"]},
    )
    flash(f"Booking {booking_id} confirmed! {sns_notice}", "success")
    return redirect(url_for("booking_summary", booking_id=booking_id))


# ---------------------------------------------------------------------------
# Routes: Booking Summary, Dashboard & Cancellation
# ---------------------------------------------------------------------------
@app.route("/bookings/<booking_id>")
@login_required
def booking_summary(booking_id):
    """View a single booking summary after verifying record ownership."""
    user = session["user"]
    table = dynamodb_resource.Table(DYNAMODB_BOOKINGS_TABLE)
    try:
        resp = table.get_item(Key={"user_id": user["user_id"], "booking_id": booking_id})
        booking = resp.get("Item")
    except (BotoCoreError, ClientError) as exc:
        logger.error("DynamoDB booking lookup failed: %s", exc)
        flash("Unable to load booking from DynamoDB.", "danger")
        return redirect(url_for("dashboard"))

    if not booking or booking.get("user_id") != user["user_id"]:
        abort(404, description="Booking not found or access denied.")

    return render_template("booking_summary.html", booking=booking)


@app.route("/bookings/<booking_id>/cancel", methods=["POST"])
@login_required
def cancel_booking(booking_id):
    """Cancel a confirmed booking, release any bus seat lock, and publish SNS alert."""
    user = session["user"]
    table = dynamodb_resource.Table(DYNAMODB_BOOKINGS_TABLE)
    try:
        resp = table.get_item(Key={"user_id": user["user_id"], "booking_id": booking_id})
        booking = resp.get("Item")
    except (BotoCoreError, ClientError) as exc:
        logger.error("DynamoDB lookup before cancel failed: %s", exc)
        flash("Unable to verify booking in DynamoDB.", "danger")
        return redirect(url_for("dashboard"))

    if not booking or booking.get("user_id") != user["user_id"]:
        abort(403, description="You are not authorized to cancel this booking.")

    if booking.get("status") == "CANCELLED":
        flash(f"Booking {booking_id} is already cancelled.", "info")
        return redirect(url_for("dashboard"))

    now_iso = datetime.now(timezone.utc).isoformat()
    ddb_client = dynamodb_resource.meta.client
    transact_items = [
        {
            "Update": {
                "TableName": DYNAMODB_BOOKINGS_TABLE,
                "Key": {
                    "user_id": {"S": user["user_id"]},
                    "booking_id": {"S": booking_id},
                },
                "UpdateExpression": "SET #st = :cancelled, cancelled_at = :cat",
                "ConditionExpression": "attribute_exists(booking_id) AND #st = :confirmed",
                "ExpressionAttributeNames": {"#st": "status"},
                "ExpressionAttributeValues": {
                    ":cancelled": {"S": "CANCELLED"},
                    ":confirmed": {"S": "CONFIRMED"},
                    ":cat": {"S": now_iso},
                },
            }
        }
    ]

    if booking.get("booking_type") == "bus" and booking.get("seat_number"):
        seat_pk = f"SEATLOCK#{booking['item_id']}#{booking['travel_date']}"
        transact_items.append(
            {
                "Delete": {
                    "TableName": DYNAMODB_BOOKINGS_TABLE,
                    "Key": {
                        "user_id": {"S": seat_pk},
                        "booking_id": {"S": str(booking["seat_number"])},
                    },
                }
            }
        )

    try:
        ddb_client.transact_write_items(TransactItems=transact_items)
    except (BotoCoreError, ClientError) as exc:
        logger.error("DynamoDB cancellation failed: %s", exc)
        flash("Could not cancel booking in DynamoDB.", "danger")
        return redirect(url_for("dashboard"))

    try:
        with get_rds_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE bookings SET status = 'CANCELLED', cancelled_at = NOW() "
                    "WHERE booking_id = %s AND user_id = %s",
                    (booking_id, user["user_id"]),
                )
            conn.commit()
    except Exception as exc:  # noqa: BLE001
        logger.warning("RDS cancellation status update warning: %s", exc)

    sns_notice = ""
    if SNS_TOPIC_ARN:
        try:
            sns_resp = sns_client.publish(
                TopicArn=SNS_TOPIC_ARN,
                Subject=f"TravelGo Booking Cancelled - {booking_id}",
                Message=(
                    f"TravelGo Booking Cancelled\n"
                    f"Booking ID: {booking_id}\n"
                    f"Mode: {str(booking.get('booking_type', '')).upper()}\n"
                    f"Itinerary: {booking.get('title')}\n"
                    f"Travel Date: {booking.get('travel_date')}\n"
                    f"Status: CANCELLED\n"
                ),
            )
            sns_notice = f" Cancellation alert accepted by SNS (MessageId: {sns_resp['MessageId']})."
        except (BotoCoreError, ClientError) as exc:
            logger.warning("SNS cancellation publish failed: %s", exc)
            sns_notice = " (SNS notification failed; check logs.)"

    emit_cloudwatch_metric("BookingCancelled", 1.0)
    emit_cloudwatch_log(
        "BOOKING_CANCELLED",
        "Booking cancelled and bus seat released if applicable",
        {"booking_id": booking_id, "user_id": user["user_id"]},
    )
    flash(f"Booking {booking_id} has been cancelled.{sns_notice}", "success")
    return redirect(url_for("dashboard"))


@app.route("/dashboard")
@login_required
def dashboard():
    """User dashboard showing DynamoDB booking history, RDS summary, and SNS alert controls."""
    user = session["user"]
    bookings = []
    sns_status = "NOT_SUBSCRIBED"
    try:
        bookings = query_bookings_paginated(user["user_id"])
        bookings.sort(key=lambda b: str(b.get("created_at", "")), reverse=True)
    except (BotoCoreError, ClientError) as exc:
        logger.error("Failed to load user bookings from DynamoDB: %s", exc)
        flash("Could not load booking history from Amazon DynamoDB.", "danger")

    try:
        u_resp = dynamodb_resource.Table(DYNAMODB_USERS_TABLE).get_item(
            Key={"user_id": user["user_id"]}
        )
        u_item = u_resp.get("Item") or {}
        sns_status = u_item.get("sns_subscription_status", "NOT_SUBSCRIBED")
    except (BotoCoreError, ClientError):
        pass

    confirmed_count = sum(1 for b in bookings if b.get("status") == "CONFIRMED")
    cancelled_count = sum(1 for b in bookings if b.get("status") == "CANCELLED")
    total_spent = sum(
        float(b.get("total_amount", 0)) for b in bookings if b.get("status") == "CONFIRMED"
    )

    return render_template(
        "dashboard.html",
        bookings=bookings,
        sns_status=sns_status,
        stats={
            "total": len(bookings),
            "confirmed": confirmed_count,
            "cancelled": cancelled_count,
            "spent": round(total_spent, 2),
        },
    )


@app.route("/alerts/subscribe", methods=["POST"])
@login_required
def subscribe_alerts():
    """Subscribe the authenticated user's email address to the TravelGo SNS topic."""
    user = session["user"]
    if not SNS_TOPIC_ARN:
        flash("SNS_TOPIC_ARN is not configured in .env.", "danger")
        return redirect(url_for("dashboard"))

    try:
        resp = sns_client.subscribe(
            TopicArn=SNS_TOPIC_ARN,
            Protocol="email",
            Endpoint=user["email"],
            ReturnSubscriptionArn=True,
        )
        dynamodb_resource.Table(DYNAMODB_USERS_TABLE).update_item(
            Key={"user_id": user["user_id"]},
            UpdateExpression="SET sns_subscription_status = :s",
            ExpressionAttributeValues={":s": "PENDING_CONFIRMATION"},
        )
        sub_arn = resp.get("SubscriptionArn", "pending confirmation")
        flash(
            f"SNS subscription request sent to {user['email']} ({sub_arn}). "
            "Open the 'AWS Notification - Subscription Confirmation' email in your inbox "
            "and click Confirm subscription before alerts can be delivered.",
            "info",
        )
    except (BotoCoreError, ClientError) as exc:
        logger.error("SNS subscribe failed: %s", exc)
        flash("Failed to request SNS email subscription. Check IAM permissions.", "danger")
    return redirect(url_for("dashboard"))


# ---------------------------------------------------------------------------
# Secure Flask CLI Initialization Commands (RDS + DynamoDB + S3 Assets)
# ---------------------------------------------------------------------------
@app.cli.command("init-data")
def init_data_command():
    """Create RDS tables and seed synthetic catalog data into RDS and DynamoDB."""
    click.echo("Initializing Amazon RDS schema and seeding synthetic catalog...")
    with get_rds_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id VARCHAR(64) PRIMARY KEY,
                    email VARCHAR(255) NOT NULL UNIQUE,
                    full_name VARCHAR(120) NOT NULL,
                    phone VARCHAR(30) NULL,
                    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS travel_options (
                    option_id VARCHAR(32) PRIMARY KEY,
                    mode ENUM('bus', 'train', 'flight') NOT NULL,
                    provider_name VARCHAR(120) NOT NULL,
                    route_code VARCHAR(40) NOT NULL,
                    origin VARCHAR(100) NOT NULL,
                    destination VARCHAR(100) NOT NULL,
                    departure_time VARCHAR(20) NOT NULL,
                    arrival_time VARCHAR(20) NOT NULL,
                    duration_label VARCHAR(40) NOT NULL,
                    base_price DECIMAL(10, 2) NOT NULL,
                    total_seats INT NOT NULL DEFAULT 32,
                    amenities VARCHAR(255) NOT NULL,
                    image_key VARCHAR(120) NOT NULL
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS hotels (
                    hotel_id VARCHAR(32) PRIMARY KEY,
                    name VARCHAR(150) NOT NULL,
                    city VARCHAR(100) NOT NULL,
                    category ENUM('budget', 'luxury') NOT NULL,
                    star_rating DECIMAL(2, 1) NOT NULL,
                    price_per_night DECIMAL(10, 2) NOT NULL,
                    rooms_available INT NOT NULL DEFAULT 15,
                    amenities VARCHAR(255) NOT NULL,
                    description TEXT NOT NULL,
                    image_key VARCHAR(120) NOT NULL
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS bookings (
                    booking_id VARCHAR(64) PRIMARY KEY,
                    user_id VARCHAR(64) NOT NULL,
                    booking_type ENUM('bus', 'train', 'flight', 'hotel') NOT NULL,
                    item_id VARCHAR(32) NOT NULL,
                    title VARCHAR(200) NOT NULL,
                    origin VARCHAR(100) NULL,
                    destination VARCHAR(100) NOT NULL,
                    travel_date DATE NOT NULL,
                    checkout_date DATE NULL,
                    seat_number VARCHAR(20) NULL,
                    passengers_or_guests INT NOT NULL DEFAULT 1,
                    base_amount DECIMAL(10, 2) NOT NULL,
                    tax_amount DECIMAL(10, 2) NOT NULL,
                    total_amount DECIMAL(10, 2) NOT NULL,
                    status ENUM('CONFIRMED', 'CANCELLED') NOT NULL DEFAULT 'CONFIRMED',
                    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    cancelled_at DATETIME NULL,
                    CONSTRAINT fk_bookings_user FOREIGN KEY (user_id) REFERENCES users(user_id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
                """
            )

            for opt in SAMPLE_TRAVEL_OPTIONS:
                cur.execute(
                    """
                    INSERT INTO travel_options (
                        option_id, mode, provider_name, route_code, origin, destination,
                        departure_time, arrival_time, duration_label, base_price,
                        total_seats, amenities, image_key
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                        provider_name = VALUES(provider_name),
                        base_price = VALUES(base_price),
                        amenities = VALUES(amenities),
                        image_key = VALUES(image_key)
                    """,
                    (
                        opt["option_id"],
                        opt["mode"],
                        opt["provider_name"],
                        opt["route_code"],
                        opt["origin"],
                        opt["destination"],
                        opt["departure_time"],
                        opt["arrival_time"],
                        opt["duration_label"],
                        opt["base_price"],
                        opt["total_seats"],
                        opt["amenities"],
                        opt["image_key"],
                    ),
                )

            for htl in SAMPLE_HOTELS:
                cur.execute(
                    """
                    INSERT INTO hotels (
                        hotel_id, name, city, category, star_rating,
                        price_per_night, rooms_available, amenities, description, image_key
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                        name = VALUES(name),
                        category = VALUES(category),
                        price_per_night = VALUES(price_per_night),
                        amenities = VALUES(amenities),
                        image_key = VALUES(image_key)
                    """,
                    (
                        htl["hotel_id"],
                        htl["name"],
                        htl["city"],
                        htl["category"],
                        htl["star_rating"],
                        htl["price_per_night"],
                        htl["rooms_available"],
                        htl["amenities"],
                        htl["description"],
                        htl["image_key"],
                    ),
                )
        conn.commit()
    click.echo("RDS tables and sample catalog rows ready.")

    click.echo(f"Syncing catalog partition to DynamoDB table {DYNAMODB_BOOKINGS_TABLE}...")
    table = dynamodb_resource.Table(DYNAMODB_BOOKINGS_TABLE)
    with table.batch_writer() as batch:
        for opt in SAMPLE_TRAVEL_OPTIONS:
            batch.put_item(
                Item={
                    "user_id": "CATALOG",
                    "booking_id": opt["option_id"],
                    "item_id": opt["option_id"],
                    "mode": opt["mode"],
                    "title": f"{opt['provider_name']} ({opt['route_code']})",
                    "origin": opt["origin"],
                    "destination": opt["destination"],
                    "price": opt["base_price"],
                    "total_seats": opt["total_seats"],
                    "departure_time": opt["departure_time"],
                    "arrival_time": opt["arrival_time"],
                    "image_key": opt["image_key"],
                }
            )
        for htl in SAMPLE_HOTELS:
            batch.put_item(
                Item={
                    "user_id": "CATALOG",
                    "booking_id": htl["hotel_id"],
                    "item_id": htl["hotel_id"],
                    "mode": "hotel",
                    "title": htl["name"],
                    "origin": "",
                    "destination": htl["city"],
                    "category": htl["category"],
                    "star_rating": htl["star_rating"],
                    "price": htl["price_per_night"],
                    "image_key": htl["image_key"],
                }
            )
    click.echo("DynamoDB catalog sync complete.")


@app.cli.command("upload-s3-assets")
def upload_s3_assets_command():
    """Upload lightweight SVG destination cards and static portal CSS to Amazon S3."""
    if not S3_BUCKET_NAME:
        raise click.ClickException("S3_BUCKET_NAME is not set in .env.")

    svg_assets = {
        "destinations/bus-express.svg": (
            '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 640 360">'
            '<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1">'
            '<stop offset="0%" stop-color="#0f766e"/><stop offset="100%" stop-color="#0ea5e9"/>'
            '</linearGradient></defs>'
            '<rect width="640" height="360" fill="url(#g)"/>'
            '<rect x="130" y="110" width="380" height="145" rx="22" fill="#ffffff" opacity="0.95"/>'
            '<rect x="155" y="132" width="90" height="58" rx="8" fill="#bae6fd"/>'
            '<rect x="260" y="132" width="90" height="58" rx="8" fill="#bae6fd"/>'
            '<rect x="365" y="132" width="120" height="58" rx="8" fill="#bae6fd"/>'
            '<circle cx="215" cy="258" r="24" fill="#1e293b"/>'
            '<circle cx="430" cy="258" r="24" fill="#1e293b"/>'
            '<text x="320" y="68" text-anchor="middle" fill="#ffffff" '
            'font-family="Arial,sans-serif" font-size="26" font-weight="bold">Intercity Express Bus</text>'
            "</svg>"
        ),
        "destinations/train-rail.svg": (
            '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 640 360">'
            '<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1">'
            '<stop offset="0%" stop-color="#1e3a8a"/><stop offset="100%" stop-color="#6366f1"/>'
            '</linearGradient></defs>'
            '<rect width="640" height="360" fill="url(#g)"/>'
            '<rect x="110" y="125" width="420" height="115" rx="28" fill="#f8fafc"/>'
            '<rect x="140" y="148" width="76" height="46" rx="6" fill="#c7d2fe"/>'
            '<rect x="232" y="148" width="76" height="46" rx="6" fill="#c7d2fe"/>'
            '<rect x="324" y="148" width="76" height="46" rx="6" fill="#c7d2fe"/>'
            '<rect x="416" y="148" width="84" height="46" rx="6" fill="#c7d2fe"/>'
            '<line x1="80" y1="265" x2="560" y2="265" stroke="#cbd5e1" stroke-width="8"/>'
            '<text x="320" y="70" text-anchor="middle" fill="#ffffff" '
            'font-family="Arial,sans-serif" font-size="26" font-weight="bold">High-Speed Rail</text>'
            "</svg>"
        ),
        "destinations/flight-sky.svg": (
            '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 640 360">'
            '<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1">'
            '<stop offset="0%" stop-color="#0284c7"/><stop offset="100%" stop-color="#38bdf8"/>'
            '</linearGradient></defs>'
            '<rect width="640" height="360" fill="url(#g)"/>'
            '<circle cx="510" cy="95" r="42" fill="#fde047" opacity="0.9"/>'
            '<polygon points="150,200 470,155 495,175 180,225" fill="#ffffff"/>'
            '<polygon points="270,182 340,105 375,112 315,180" fill="#e0f2fe"/>'
            '<polygon points="150,200 120,165 150,168 185,196" fill="#e0f2fe"/>'
            '<text x="320" y="68" text-anchor="middle" fill="#ffffff" '
            'font-family="Arial,sans-serif" font-size="26" font-weight="bold">Domestic &amp; Regional Flights</text>'
            "</svg>"
        ),
        "destinations/hotel-budget.svg": (
            '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 640 360">'
            '<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1">'
            '<stop offset="0%" stop-color="#059669"/><stop offset="100%" stop-color="#14b8a6"/>'
            '</linearGradient></defs>'
            '<rect width="640" height="360" fill="url(#g)"/>'
            '<rect x="190" y="105" width="260" height="190" rx="10" fill="#ffffff"/>'
            '<rect x="220" y="135" width="50" height="42" rx="4" fill="#99f6e4"/>'
            '<rect x="295" y="135" width="50" height="42" rx="4" fill="#99f6e4"/>'
            '<rect x="370" y="135" width="50" height="42" rx="4" fill="#99f6e4"/>'
            '<rect x="290" y="220" width="60" height="75" rx="4" fill="#0f766e"/>'
            '<text x="320" y="66" text-anchor="middle" fill="#ffffff" '
            'font-family="Arial,sans-serif" font-size="25" font-weight="bold">Smart Budget Stays</text>'
            "</svg>"
        ),
        "destinations/hotel-luxury.svg": (
            '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 640 360">'
            '<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1">'
            '<stop offset="0%" stop-color="#7c2d12"/><stop offset="100%" stop-color="#d97706"/>'
            '</linearGradient></defs>'
            '<rect width="640" height="360" fill="url(#g)"/>'
            '<rect x="170" y="95" width="300" height="205" rx="12" fill="#fffbeb"/>'
            '<rect x="200" y="125" width="65" height="45" rx="4" fill="#fde68a"/>'
            '<rect x="288" y="125" width="65" height="45" rx="4" fill="#fde68a"/>'
            '<rect x="375" y="125" width="65" height="45" rx="4" fill="#fde68a"/>'
            '<rect x="285" y="215" width="70" height="85" rx="6" fill="#b45309"/>'
            '<text x="320" y="62" text-anchor="middle" fill="#ffffff" '
            'font-family="Arial,sans-serif" font-size="25" font-weight="bold">Luxury Suites &amp; Resorts</text>'
            "</svg>"
        ),
    }

    for key, svg_body in svg_assets.items():
        s3_client.put_object(
            Bucket=S3_BUCKET_NAME,
            Key=key,
            Body=svg_body.encode("utf-8"),
            ContentType="image/svg+xml",
            CacheControl="public, max-age=86400",
        )
        click.echo(f"Uploaded s3://{S3_BUCKET_NAME}/{key}")

    static_css = (
        "/* TravelGo CloudFront-Delivered Theme Accent */\n"
        ".cdn-badge { display: inline-flex; align-items: center; gap: 6px; }\n"
    )
    s3_client.put_object(
        Bucket=S3_BUCKET_NAME,
        Key="static/travelgo-cdn.css",
        Body=static_css.encode("utf-8"),
        ContentType="text/css",
        CacheControl="public, max-age=86400",
    )
    click.echo(f"Uploaded s3://{S3_BUCKET_NAME}/static/travelgo-cdn.css")


if __name__ == "__main__":
    port = int(os.environ.get("APP_PORT", "5000"))
    debug_mode = os.environ.get("FLASK_ENV", "production") == "development"
    app.run(host="0.0.0.0", port=port, debug=debug_mode)
