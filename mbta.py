import os

from flask import Flask, jsonify, render_template
import snowflake.connector

app = Flask(__name__)

_REQUIRED_ENV = (
    "SNOWFLAKE_USER",
    "SNOWFLAKE_PASSWORD",
    "SNOWFLAKE_ACCOUNT",
    "SNOWFLAKE_WAREHOUSE",
    "SNOWFLAKE_DATABASE",
    "SNOWFLAKE_SCHEMA",
)


def snowflake_connection():
    missing = [name for name in _REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        raise RuntimeError(
            "Missing required environment variables: " + ", ".join(missing)
        )
    return snowflake.connector.connect(
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.environ["SNOWFLAKE_SCHEMA"],
    )


@app.route("/")
def home():
    return render_template("index.html")


@app.route("/line_recovery")
def line_recovery():
    conn = snowflake_connection()
    try:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM line_recovery ORDER BY line, year;")
        rows = cursor.fetchall()
        cols = [col[0].lower() for col in cursor.description]
        data = [dict(zip(cols, row)) for row in rows]
        return jsonify(data)
    finally:
        conn.close()


if __name__ == "__main__":
    app.run(debug=True)
