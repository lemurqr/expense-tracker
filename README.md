# Expense Tracker

Household expense tracker built with Flask and PostgreSQL with authentication, expenses CRUD, categories, monthly dashboard, CSV export, and tests.

## Features
- Local account creation and web login
- Add/edit/delete expenses
- Category management with normalized category structure
- Monthly summary dashboard
- CSV export
- CSV and Excel statement import with column mapping and review
- Internal signed amount model (`-` debit / `+` credit)
- Vendor capture + vendor-derived fallback for better auto-categorization
- Auto-categorization from category aliases + merchant keywords
- Transfer detection and exclusion from shared spending totals
- Personal expense detection and exclusion from shared pool
- Tag foundations (`David`, `Denys`, `Cookie`) stored on expenses
- Sample data generator
- Deployment-ready Procfile for Render/Railway

## Category system
The app now uses normalized categories:

- **Food & Dining**: Groceries, Restaurants, Bakery & Coffee
- **Housing & Home**: Mortgage, Condo Fees, Property Tax, Utilities, Home Maintenance & Repairs, Furniture & Appliances
- **Transportation**: Gas & Fuel, Car Maintenance & Registration, Insurance, Parking, Public Transit
- **Children**: School & Education, Sports & Activities, Camps & Lessons, Equipment
- **Pets**: Pet Food & Care
- **Lifestyle & Entertainment**: Entertainment, Subscriptions, Activities & Recreation, Tickets & Events
- **Shopping & Personal Items**: General Shopping, Electronics, Cosmetics & Personal Care, Clothing
- **Health & Wellness**: Pharmacy & Medical, Dentist & Dental
- **Social & Gifts**: Alcohol & Wine, Gifts & Presents
- **Travel & Vacation**: Travel & Vacation
- **Personal**: excluded from shared pool calculations
- **Transfers & Payments**: Credit Card Payments, Transfers

Legacy category names are mapped into this structure during import and login-time migration.

## Signed amount + vendor model
- Transactions are stored as a single signed `amount` value internally.
- Debit/credit imports are normalized as: debit -> negative, credit -> positive.
- Each transaction also stores `vendor` (nullable) and `paid_by` (`DK`/`YZ`, default `DK`).
- Vendor improves matching stability compared with noisy full descriptions.

## Spending logic
- **Transfers** are marked as non-spending and excluded from spending totals/summary charts.
- **Personal** expenses are excluded from shared pool totals.
- **Total spending** still includes Personal expenses (but excludes Transfers).
- **Refunds** are not moved to a refund category; when a category is present, refunds stay in that original category.

## Auto-categorization rules
Import and manual entry use keyword-based auto-categorization when category is missing.

Examples:
- Bakery & Coffee: `cafe`/`café`, `coffee`, `starbucks`, `tim hortons`, `boulangerie`, `bakery`, `patisserie`
- Groceries: `metro`, `iga`, `provigo`, `loblaws`, `super c`, `costco` (when Groceries exists)
- Gas & Fuel: `gas`, `esso`, `shell`, `petro`
- Public Transit: `stm`
- General Shopping: `amazon`, `shop`, `walmart`, `canadian tire`, `ikea` (unless Furniture & Appliances exists)
- Utilities: `hydro`, `bell`, `videotron`, `virgin`
- Sports & Activities: `hockey`, `tennis`, `ski`, `camp`, `piano`
- Subscriptions: `apple.com/bill`, `apple bill`, `itunes`, `icloud`, `apple music`, `apple tv`, `netflix`, `disney`, `spotify`

Special handling:
- Matching is case-insensitive and accent-insensitive (for example, `Café` matches `cafe`).
- `apple store` / `apple online store` are treated as **Electronics** (or **General Shopping** fallback if Electronics does not exist).
- `payment` and `payment thank you` are classified as **Credit Card Payments** (transfer/non-spending).

Transfer detection keywords include: `payment thank you`, `payment received`, `credit card payment`, `transfer`, `e-transfer`, `direct deposit`, `refund`, `return`, `points`.

Personal auto-detect keywords include: `salon`, `spa`, `barber`, `gym`, `hobby`, `massage`, `openai`, `open ai`, `chatgpt`.


## Learning Rules
The app includes a per-user learning system that remembers category corrections and reuses them in future imports and categorization.

How it works:
- Transfer detection always runs first and is never learned as a spending rule.
- Vendor-first pipeline order: learned vendor -> learned description -> vendor keywords -> description keywords -> optional AI fallback (disabled by default).
- Descriptions/vendors are normalized to lowercase, accent-insensitive text, punctuation removed, and whitespace collapsed.
- A pattern key is extracted (special patterns like `apple.com/bill`, otherwise first words).
- Transfer/payment-like transactions are excluded from learning.
- Generic stoplisted patterns (for example `shop`, `payment`, `service`, `transaction`) are not learned.
- Rules are applied after transfer detection and before keyword heuristics.

Where learning comes from:
- Editing a transaction category in the expense edit flow (`source=manual_edit`).
- Overriding a suggested category in CSV import preview (`source=import_override`).

Managing rules:
- Open **Rules** in the navigation (`/rules`) to view key type (Vendor/Description), pattern, category, hits, last use, and source, and update/delete/disable rules.

Use the Rules page to disable or remove an individual rule.

Configuration:
- `ENABLE_LEARNING_RULES` Flask setting (default `True`).

## Quickstart

Compose uses PostgreSQL. Set SECRET_KEY in the untracked Compose .env or host environment to a random value of at least 32 characters. Generate one locally with `python -c "import secrets; print(secrets.token_hex(32))"`. Direct Python startup needs the key in the process environment. Upgrading from the former built-in key will require a new sign-in. Private HTTPS mode forces secure cookies. Leave SESSION_COOKIE_SECURE unset for direct local HTTP.

To build a refreshed image without restarting the running service, use `docker compose build --pull --no-cache web`.

### Private HTTPS with Tailscale Serve

With both settings below absent, use http://127.0.0.1:8000 on the Docker PC. This mode rejects Tailscale Serve requests and forwarded host or protocol headers. Login throttling ignores X-Forwarded-For. Keep the web port bound to loopback and PostgreSQL unpublished in both modes. The database health check is for internal use only.

To opt into private HTTPS, use a dedicated Tailscale Serve route on this PC. Everyone needs an approved Tailscale user identity **and** their usual app sign-in. Tagged devices without a user identity cannot sign in. Local processes can forge proxy headers, so keep the PC trusted, retain app authentication and never expose port 8000 to the LAN or internet.

1. From the project directory on the PC run `python -m scripts.check_tailscale`. This reads status without changing it. Keep the device name private. Stop if Funnel is enabled, another service uses the route, or status cannot be verified. Leave Serve off during the first upgrade so the old image cannot be shared.
2. Check MagicDNS and HTTPS availability with the tailnet administrator. Certificate issuance places the device's full DNS name in public certificate transparency logs. Use a non-sensitive name. Restrict tailnet access to TCP 443 on this device to the intended household users and devices. Never use public Funnel.
3. In the untracked local `.env`, replace these examples with the exact device hostname from the check and the approved Tailscale login names. Use both settings together, without quotes, schemes, paths, ports or wildcards.

   ```dotenv
   TAILSCALE_HOST=tracker.example.ts.net
   TAILSCALE_ALLOWED_LOGINS=alex@example.com,sam@example.com
   ```

4. Follow the backup, rehearsal and verified switch instructions below. After the new image is healthy, direct HTTP sign-in is disabled. If the route is absent, run `tailscale serve --bg --https=443 http://127.0.0.1:8000` on the PC. Skip this command if the correct private route already exists. Run the read-only check again.
5. From an approved user device with the project available, run `python -m scripts.check_tailscale --probe tracker.example.ts.net` with your real hostname. This checks the certificate, login page and secure session cookie without sending credentials. Open the corresponding HTTPS URL in a browser and sign in again. Verify sign-out and confirm that an unapproved user cannot reach the login form. Stop on any certificate warning.

Before rolling back to an older image or returning to local access, verify this is still the dedicated tracker route, then turn off only that route with `tailscale serve --bg --https=443 http://127.0.0.1:8000 off`. For local mode remove both settings and repeat the verified switch. Do not reset other Tailscale services.

See [Tailscale Serve](https://tailscale.com/kb/1312/serve) and [HTTPS certificates](https://tailscale.com/kb/1153/enabling-https).

### Check the running images

From PowerShell in the project folder, run `.\scripts\check_images.ps1`. Docker Scout sends package identifiers and layer digests to Docker for matching. This check reads the two running image IDs and the PostgreSQL binary version. It does not open a database connection, pull images or restart services. Review the severity counts and any high or critical findings before upgrading.

The web container has a read-only filesystem with a temporary directory for uploads. Compose passes each service only the settings it needs. Keep the database password, database URL and Flask secret out of Git. Back up your data and verify the backup before updating the running database.

### Protect local backups

Install the host-only backup dependency with `python -m pip install -r requirements-backup.txt`. Store a unique backup passphrase of at least 15 characters in a password manager before you begin. A lost passphrase cannot be reset. Enter it only at the hidden prompts. It is separate from both app and database passwords.

New backups in `ExpenseTrackerBackups` use `expense_tracker.dump.enc` and a checksum. The helper uses Argon2id with a random salt and Fernet authenticated encryption. It holds the dump in memory, writes only ciphertext and decrypts it for the temporary restore. This is intended for small household databases. Keep the whole dated folder together and retain a copy on a separate protected device. Previously created `.dump` files are still unencrypted. Keep them private and verify a new encrypted backup before retiring any old copies. Only restore backups you trust.

### Verify an update before switching images

Both Compose projects build PostgreSQL 16 from `docker/postgres`. The regular project keeps the existing `pgdata` volume. The check project uses temporary storage.

1. Run `python scripts/backup_postgres.py` for the local `expense_tracker` database and `expense` role. Keep the verified dump and its checksum private.
2. Run the isolated Compose checks below. Scan the resulting local images in Docker Desktop and record the image IDs for `expense-tracker-check-checks` and `expense-tracker-check-test-db` in that order.
3. Run `python -m scripts.verify_update BACKUP_FOLDER WEB_ID DB_ID` with the dated folder name and the two IDs. This checks the expected gosu build and looks for the Perl module associated with CVE-2026-148636. It restores the dump into a disposable, network-isolated database. Compare the counts to the original backup.
4. Run `python -m scripts.prepare_update BACKUP_FOLDER WEB_ID DB_ID` to rehearse the switch. This checks the running containers' image IDs and the name of the existing data volume through Docker. It rotates the temporary owner password, runs pending migrations, provisions a restricted login and checks schema health and the login page with that login on the isolated copy. No live credentials, services or database records change. Keep the original images available for rollback.

Recheck the expected gosu version in the verifier when updating the Go toolchain. A subsequent rebuild can change both image IDs. Always verify the images selected for deployment.

### Switch the existing local installation

Only use this command for the local `expense-tracker` project, the `expense-tracker_pgdata` volume and the `expense` database role. Close the app on all devices. Replace the four placeholders with the image IDs from the successful rehearsal, using the web image first in each pair.

```powershell
python -m scripts.deploy_update NEW_WEB NEW_DB --from-images OLD_WEB OLD_DB
```

Review both image changes. Press Enter to cancel or type `UPDATE` to begin. Leave Docker Desktop and the terminal running. Web access pauses while the tool makes a fresh dump and verifies it with the reviewed images. The script rotates the owner password, replaces the old shared DATABASE_URL with APP_DATABASE_URL, removes any reused test login and uses a one-time setup process for migrations and grants. Only the restricted login reaches the running web service. It starts the two images without pulling or rebuilding. It keeps the existing data volume. Application sign-in passwords stay the same. Sign in again after the switch.

If the backup fails, the tool attempts to restart the original web container. A failed first switch from a legacy release restores its previous owner-level access only for that old image, using a one-time Compose override. The older release needs that access for its schema checks. Treat that rollback as a failed security upgrade and retry the verified switch before restarting Compose manually. Later restricted-to-restricted rollbacks keep the restricted login. If the new images fail to start, it attempts to restart the old images with the **new** database password. Each prior image has a local `rollback-<short-id>` tag. If recovery is incomplete, keep the database volume, backups, settings and images intact. Do not delete volumes or share your environment file. Share only the short status messages for troubleshooting.

### macOS / Linux
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python app.py
```

### Windows PowerShell
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python app.py
```

Open http://127.0.0.1:5000

## Account security

The first sign-in after this upgrade requires your existing password. Migration 17 adds only the session and login counter tables. The backup script excludes their contents so a restore starts with everyone signed out.

- Use **Change password** while signed in. Enter your current password and a new, unique passphrase of 15 to 128 characters. Changing it signs you out everywhere.
- If you forget your password, a trusted operator with local Docker access can run `docker compose exec web flask --app app reset-password USERNAME`. Enter the new password at the hidden prompts. This ends all sessions for that account. Never put the password in the command.
- A session expires after 30 minutes without activity or 12 hours from login, whichever comes first. Save your work before stepping away. Logout revokes the current session on the server.
- Sign-in and current-password checks share a 15-minute window. Five failures for one username or 20 failures from one source address temporarily pause further attempts. Signing in successfully clears the account counter. Devices behind a proxy may share the source limit. The app ignores forwarded address headers.

## Accounts and household invitations

Existing users can sign in as usual. Public registration is disabled. To add a new account, an operator with local Docker access can run `docker compose exec web flask --app app create-user USERNAME` and enter a password twice at the hidden prompt. Replace USERNAME with the exact login name. Use a strong, unique password.

The owner opens **Household**, enters the existing username and confirms access to the household's full history. Personal expenses are excluded from splitting but are still visible to household members. Share the one-time code privately. The recipient signs in and confirms under **Join Household** within 24 hours. Owners can revoke pending invitations. Codes issued before this upgrade no longer work.

Only a single-person household with no expenses, budgets, settlement payments or staged imports can join. The app never moves financial history during a join. For an account with existing records, keep it separate and provision a fresh account if needed.

## Database setup

For the existing local installation use the verified upgrade above. Do not restart with the new Compose file before switching credentials. After an upgrade, the web service checks the schema and role at startup. It cannot apply migrations. The owner account remains available to the operator for backups and schema setup. The restricted account still needs access to household records to run the app.

For a **new, empty** local Compose installation, set POSTGRES_USER to `expense`, POSTGRES_DB to `expense_tracker`, and use independent secrets for POSTGRES_PASSWORD, SECRET_KEY and the runtime password in APP_DATABASE_URL in the untracked .env file. Generate the runtime password with `python -c "import secrets; print(secrets.token_hex(32))"`. Run the following once and enter the owner password at the hidden setup prompt.

```powershell
docker compose up -d --build --wait db
docker compose build web
docker compose run --rm --no-deps web python -m scripts.provision_database
docker compose up -d web
```

Direct Python runs without DATABASE_URL use local SQLite. The `init-db` command initializes SQLite and only checks existing PostgreSQL schemas. For PostgreSQL, use the separate setup process whenever a migration is required.

### One-time SQLite -> Postgres migration
The normal image excludes `instance/`, so local database files are never copied into an image. For a one-time migration, first confirm that `instance/expense_tracker.sqlite` exists, then use the migration-only Compose override:

```bash
docker compose -f docker-compose.yml -f docker-compose.migration.yml run --rm web env SQLITE_PATH=/app/instance/expense_tracker.sqlite python scripts/sqlite_to_postgres.py
```

The override mounts only `instance/expense_tracker.sqlite` at `/app/instance/expense_tracker.sqlite` and mounts it read-only. The script is standalone and reads both `SQLITE_PATH` and `DATABASE_URL` from the environment.
This legacy data migration needs separate operator access for sequence updates. Do not grant the running web service extra permissions for it.

## Statement import

Open **Import statement** and upload CSV, XLS or XLSX. Choose the payer for rows without one. Excel uses the first visible worksheet. Enter a different tab name under **Worksheet and column options** when needed. The importer reads saved values, so recalculate and save formula-based workbooks before upload.

Compare debit and credit totals to the statement, inspect skipped rows and edit suggestions before confirming. The upload limit is 4 MiB and 5,000 rows. Budget uploads use the existing budget CSV template.

Encoding support:
- The importer tries `utf-8-sig`, `utf-8`, `cp1252` (Windows-1252), then `latin-1`.
- If decoding fails, re-save the file as **CSV UTF-8** and upload again.

Supported formats:
- Header-based bank CSVs with inferred mapping for date, amount, debit, credit, description, vendor, and category.
- Headerless CIBC-style CSV rows where:
  - Column 1 = `YYYY-MM-DD` date
  - Column 2 = description
  - Column 3 = debit (money out)
  - Column 4 = credit (money in)
  - Additional columns are ignored

Vendor mapping/derivation:
- Optional vendor mapping supports headers like `vendor`, `merchant`, `payee`, `name`, `merchant name`.
- If vendor is not mapped, vendor is derived from description (noise tokens and trailing reference numbers removed).

Debit/credit sign rule:
- If debit is present and numeric, imported amount is negative (`-debit`).
- Else if credit is present and numeric, imported amount is positive (`+credit`).
- Else the row is skipped.

The importer checks a household transaction hash built from date, signed amount, normalized vendor (or description) and source type.

## Generate sample data
```bash
python generate_sample_data.py
```
Choose a password at the hidden prompts. Sign in as `demo` with that password.

## Run tests
```bash
pytest
```

Postgres safety model for tests:
- App runtime DB: `expense_tracker`
- Test DB only: `expense_tracker_test`
- Use a separate Postgres login for tests. Grant it access only to the test database.
- `TEST_DATABASE_URL` is required and must point at `expense_tracker_test`.
- `pytest` fails fast if `TEST_DATABASE_URL` points at `expense_tracker`.
- Test cleanup/truncation is hard-limited to `expense_tracker_test` only.

Run the focused checks in a separate Compose project with temporary PostgreSQL storage. The check file supplies its own test URL. The normal web container does not receive it.
```bash
docker compose -p expense-tracker-check -f docker-compose.check.yml up --build --exit-code-from checks
```

Run Postgres regression tests (requires a running Postgres and a dedicated test database URL):
```bash
TEST_DATABASE_URL=postgresql://user:pass@localhost:5432/expense_tracker_test pytest tests/test_postgres_runtime.py
```

Docker Compose example environment split:
```bash
# Runtime app container uses live/dev app database
APP_DATABASE_URL=postgresql://expense_app:REPLACE_WITH_64_HEX_CHARACTERS@db:5432/expense_tracker

# Required dedicated database for pytest
TEST_DATABASE_URL=postgresql://user:pass@db:5432/expense_tracker_test
```

## Deployment
- Uses `Procfile` with `gunicorn app:app`
- Hosted PostgreSQL requires separate schema setup and a restricted expense_app login.

## Smoke test
Use the isolated statement checks in `tests/test_statement_import.py` to exercise login, preview, confirmation and duplicate detection.
