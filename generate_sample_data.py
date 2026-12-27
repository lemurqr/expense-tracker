import random
from datetime import date, timedelta

from werkzeug.security import generate_password_hash

from expense_tracker import DEFAULT_CATEGORIES, create_app
from expense_tracker.auth import prompt_password


def main():
    password = prompt_password()
    app = create_app()
    with app.app_context():
        app.init_db()
        db = app.get_db()

        db.execute(
            "INSERT INTO users (username, password_hash) VALUES (?, ?)",
            ("demo", generate_password_hash(password)),
        )
        user_id = db.execute("SELECT id FROM users WHERE username = 'demo'").fetchone()["id"]

        for c in DEFAULT_CATEGORIES:
            db.execute("INSERT INTO categories (user_id, name) VALUES (?, ?)", (user_id, c))

        category_rows = db.execute("SELECT id FROM categories WHERE user_id = ?", (user_id,)).fetchall()
        category_ids = [row["id"] for row in category_rows]

        start = date.today() - timedelta(days=90)
        for i in range(40):
            expense_date = (start + timedelta(days=i * 2)).isoformat()
            amount = round(random.uniform(5, 200), 2)
            category_id = random.choice(category_ids)
            db.execute(
                "INSERT INTO expenses (user_id, date, amount, category_id, description) VALUES (?, ?, ?, ?, ?)",
                (user_id, expense_date, amount, category_id, f"Sample expense {i + 1}"),
            )

        db.commit()
    print("Sample data generated. Sign in as demo with the password you just entered.")


if __name__ == "__main__":
    main()
