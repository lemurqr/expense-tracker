"""Shared sign-in limits, password changes and revocable browser sessions."""

import hashlib
import hmac
import secrets
import time

import click
from flask import current_app, request, session
from werkzeug.security import check_password_hash, generate_password_hash


WINDOW = 15 * 60
ACCOUNT_LIMIT = 5
SOURCE_LIMIT = 20
IDLE_TIMEOUT = 30 * 60
MAX_SESSION_AGE = 12 * 60 * 60
_DUMMY_HASH = generate_password_hash(secrets.token_urlsafe(32))


def now():
    return int(time.time())


def password_error(password):
    if not 15 <= len(password) <= 128 or not password.strip():
        return "Use a password of 15 to 128 characters."
    if len(set(password)) == 1 or password.casefold() in {
        "123456789012345", "1234567890123456", "password123456789", "qwertyuiopasdfgh",
    }:
        return "Choose a less predictable password."
    return None


def prompt_password():
    password = click.prompt("New password (15 to 128 characters)", hide_input=True, confirmation_prompt=True)
    error = password_error(password)
    if error:
        raise click.ClickException(error)
    return password


def _bucket(kind, value):
    # Keep account names and source addresses out of the counter table.
    return hmac.new(current_app.secret_key.encode(), f"{kind}:{value}".encode(), "sha256").hexdigest()


def _reserve(db, bucket, limit, stamp):
    # The upsert holds the counter lock through verification. Blocked attempts
    # cannot extend the window. Always take the source lock before the account.
    result = db.execute(
        """INSERT INTO auth_limits (bucket, attempts, expires_at) VALUES (?, 1, ?)
           ON CONFLICT (bucket) DO UPDATE SET attempts = auth_limits.attempts + 1
           WHERE auth_limits.attempts < ?""",
        (bucket, stamp + WINDOW, limit),
    )
    if result.rowcount == 1:
        return 0
    row = db.execute("SELECT expires_at FROM auth_limits WHERE bucket = ?", (bucket,)).fetchone()
    return max(1, row["expires_at"] - stamp)


def verify_credentials(db, username, password):
    """Return (user, retry_seconds). Caller commits a successful verification."""
    stamp = now()
    # Do not accept client-supplied forwarding headers as the source identity.
    source = _bucket("source", request.remote_addr or "unknown")
    account = _bucket("account", username)
    db.execute("DELETE FROM auth_limits WHERE expires_at <= ?", (stamp,))
    for bucket, limit in ((source, SOURCE_LIMIT), (account, ACCOUNT_LIMIT)):
        wait = _reserve(db, bucket, limit, stamp)
        if wait:
            db.rollback()
            return None, wait

    # Serialize login with password replacement so a stale login cannot create
    # another session after the password reset has revoked all previous ones.
    lock = " FOR UPDATE" if db.backend == "postgres" else ""
    user = db.execute("SELECT * FROM users WHERE username = ?" + lock, (username,)).fetchone()
    stored = user["password_hash"] if user else None
    matches = check_password_hash(stored or _DUMMY_HASH, password)
    if not stored or not matches:
        db.commit()
        return None, 0

    db.execute("DELETE FROM auth_limits WHERE bucket = ?", (account,))
    db.execute("UPDATE auth_limits SET attempts = attempts - 1 WHERE bucket = ?", (source,))
    return user, 0


def reset_account_limit(db, username):
    db.execute("DELETE FROM auth_limits WHERE bucket = ?", (_bucket("account", username),))


def replace_password(db, user_id, password):
    db.execute("UPDATE users SET password_hash = ? WHERE id = ?", (generate_password_hash(password), user_id))
    db.execute("DELETE FROM auth_sessions WHERE user_id = ?", (user_id,))
    db.commit()


def _digest(token):
    return hashlib.sha256(token.encode()).hexdigest()


def revoke_current(db):
    if session.get("sid"):
        db.execute("DELETE FROM auth_sessions WHERE token_hash = ?", (_digest(session["sid"]),))


def start_session(db, user_id):
    stamp = now()
    revoke_current(db)
    db.execute("DELETE FROM auth_sessions WHERE last_seen <= ? OR started_at <= ?",
               (stamp - IDLE_TIMEOUT, stamp - MAX_SESSION_AGE))
    token = secrets.token_urlsafe(32)
    db.execute("INSERT INTO auth_sessions (token_hash, user_id, started_at, last_seen) VALUES (?, ?, ?, ?)",
               (_digest(token), user_id, stamp, stamp))
    db.commit()
    session.clear()
    session["user_id"] = user_id
    session["sid"] = token


def active_user(db):
    # Reject pre-upgrade cookies and enforce both timeouts on the server.
    if not session.get("sid"):
        return None
    stamp = now()
    uid = session["user_id"]
    valid = db.execute(
        """UPDATE auth_sessions SET last_seen = ?
           WHERE token_hash = ? AND user_id = ? AND last_seen > ? AND started_at > ?""",
        (stamp, _digest(session["sid"]), uid, stamp - IDLE_TIMEOUT, stamp - MAX_SESSION_AGE),
    )
    db.commit()
    if valid.rowcount != 1:
        return None
    return db.execute("SELECT * FROM users WHERE id = ?", (uid,)).fetchone()
