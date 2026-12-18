# TravelGo — Cloud-Based Travel Booking Platform

TravelGo is a full-stack, beginner-friendly AWS cloud application built with **Python (Flask)**, server-rendered HTML/CSS/JavaScript templates, and **11 AWS services**. Users can register and sign in, search for **buses, trains, flights, and hotels**, filter hotels by **budget** or **luxury**, pick **bus seats** on an interactive cabin map with atomic locking, view booking summaries, receive **SNS** email alerts, and cancel reservations.

---

## Architecture & AWS Services Used

| AWS Service | Role in TravelGo |
| :--- | :--- |
| **Amazon EC2** | Hosts the single-file Flask application (`app.py`) served by **Gunicorn** under **systemd**. |
| **AWS IAM** | Provides least-privilege **IAM Instance Profile** (`TravelGoEC2Role`) for EC2 and **Execution Role** (`TravelGoLambdaRole`) for Lambda—no hardcoded keys. |
| **Amazon Cognito** | Handles user registration, 6-digit email verification, and login (`USER_PASSWORD_AUTH`). |
| **Amazon API Gateway** | Exposes HTTP API endpoints (`GET /search`, `POST /bookings/process`, `GET /health`) connected to AWS Lambda. |
| **AWS Lambda** | Runs `lambda_function.py` serverlessly to filter catalog options, check live bus seat locks, and compute taxes/totals. |
| **Amazon DynamoDB** | Stores `TravelGo_Users` and `TravelGo_Bookings` (user bookings, catalog mirror, and conditional `SEATLOCK#` items preventing double-booked bus seats). |
| **Amazon RDS (MySQL)** | Stores structured relational tables (`users`, `travel_options`, `hotels`, `bookings`) for catalog filtering (`budget`/`luxury`) and booking ledger queries. |
| **Amazon S3** | Stores destination SVG graphics and static CSS (`destinations/*.svg`, `static/travelgo-cdn.css`) privately with Block Public Access enabled. |
| **Amazon CloudFront** | Delivers S3 static assets and destination images globally via Origin Access Control (OAC). |
| **Amazon SNS** | Publishes non-PII booking and cancellation alerts to `TravelGo-Booking-Alerts` (requires email subscription confirmation). |
| **Amazon CloudWatch** | Collects application logs (`TravelGo-App-Logs`), custom metrics (`TravelGo/App`), and service metrics from EC2, Lambda, RDS, and API Gateway. |

> **Design Note (Single-File Flask + Minimal Lambda Deviation):**
> The Flask web application lives entirely in root-level `app.py` and `templates/*.html`. Because the specification requires **AWS Lambda** behind **Amazon API Gateway**, `lambda_function.py` is included at the repository root as the minimal necessary addition for the serverless runtime. Lambda runs outside the VPC (no NAT Gateway cost) and reads/writes DynamoDB and CloudWatch directly, while EC2 accesses RDS inside the VPC.

---

## Repository Structure

```text
TravelGo/
├── templates/
│   ├── base.html
│   ├── index.html
│   ├── register.html
│   ├── verify.html
│   ├── login.html
│   ├── search.html
│   ├── book.html
│   ├── booking_summary.html
│   └── dashboard.html
├── app.py
├── lambda_function.py
├── requirements.txt
├── README.md
├── .gitignore
└── .env.example
```

---

## Prerequisites

- An AWS account with permissions to create IAM, EC2, DynamoDB, RDS, Cognito, SNS, S3, CloudFront, Lambda, API Gateway, and CloudWatch resources (default Region: `us-east-1`).
- A GitHub account and Git installed locally.
- For local inspection/testing: Python 3.10+ (AWS EC2 Ubuntu 24.04 includes Python 3.12).

---

## Environment Configuration

Flask and Gunicorn **do not** read `.env.example` automatically. You must copy `.env.example` to `.env` and fill in your real AWS resource identifiers:

```bash
cp .env.example .env
chmod 600 .env
nano .env
```

Generate a strong `FLASK_SECRET_KEY`:

```bash
python3 -c "import secrets; print(secrets.token_hex(32))"
```

> **HTTP Lab Testing vs. Production HTTPS:**
> Keep `SESSION_COOKIE_SECURE=false` only when testing directly over `http://<EC2_PUBLIC_IP>:5000` in a student lab. Set `SESSION_COOKIE_SECURE=true` when serving over HTTPS (ALB / CloudFront / Nginx+TLS).

---

## EC2 Deployment (Gunicorn + systemd)

1. Connect to your EC2 Ubuntu instance via SSH and clone your repository:

```bash
sudo apt update && sudo apt install -y git python3-venv python3-pip
git clone https://github.com/<your-username>/TravelGo.git
cd TravelGo
```

*(For private GitHub repositories, use SSH keys or `gh auth login`; never embed tokens inside `git clone` URLs.)*

2. Create a virtual environment and install dependencies:

```bash
python3 -m venv venv
source venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

3. Configure `.env` (see above), then initialize RDS tables, DynamoDB catalog, and S3 assets:

```bash
flask --app app init-data
flask --app app upload-s3-assets
```

4. Create `/etc/systemd/system/travelgo.service`:

```ini
[Unit]
Description=TravelGo Flask Application (Gunicorn)
After=network.target

[Service]
User=ubuntu
Group=ubuntu
WorkingDirectory=/home/ubuntu/TravelGo
EnvironmentFile=/home/ubuntu/TravelGo/.env
ExecStart=/home/ubuntu/TravelGo/venv/bin/gunicorn --workers 2 --bind 0.0.0.0:5000 app:app
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

5. Enable, start, and verify the service:

```bash
sudo systemctl daemon-reload
sudo systemctl enable travelgo
sudo systemctl start travelgo
sudo systemctl status travelgo
```

6. Verify locally and from your browser:

```bash
curl -s http://127.0.0.1:5000/health
```

Open `http://<EC2_PUBLIC_IP>:5000` in your browser (restrict EC2 Security Group ports `22` and `5000` to **My IP**).

7. Updating the app after pushing changes to GitHub:

```bash
cd /home/ubuntu/TravelGo
git pull origin main
sudo systemctl restart travelgo
```

---

## Troubleshooting

- **Application fails to start (`systemctl status travelgo`):** Check logs with `sudo journalctl -u travelgo -n 50 --no-pager`. Verify `.env` permissions (`ubuntu` can read `600`) and ensure `venv/bin/gunicorn` exists.
- **`AccessDeniedException` on DynamoDB/SNS/S3/Cognito:** Confirm `TravelGoEC2Role` is attached to the EC2 instance as an IAM Instance Profile and that account ID/Region placeholders in IAM policies match `us-east-1`.
- **RDS connection timeout:** Verify the RDS Security Group allows inbound TCP `3306` from the EC2 instance's Security Group, and confirm `RDS_HOST`, `RDS_USER`, `RDS_PASSWORD`, and `RDS_DB_NAME=travelgo`.
- **Cognito login error (`USER_PASSWORD_AUTH` not enabled):** In Cognito User Pool -> App Integration -> App Client, enable `ALLOW_USER_PASSWORD_AUTH`.
- **SNS emails not arriving:** SNS only delivers emails after the recipient clicks **Confirm subscription** in the AWS confirmation email.
- **API Gateway returns 404 or CORS error:** Ensure HTTP API routes are exact (`GET /health`, `GET /search`, `POST /bookings/process`) and `API_GATEWAY_URL` in `.env` has no trailing slash.

---

## Complete Guide

Refer to `TravelGo_Project_Guide.pdf` for the full 6-milestone student guide, architecture diagrams, least-privilege IAM policy JSONs, console screenshots checklist, test case matrix, and safe resource cleanup instructions.
