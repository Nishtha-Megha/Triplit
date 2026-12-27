
import mysql.connector
from flask import g, current_app


def get_db():
    """Get a secure MySQL-compatible database connection."""

    if 'db' not in g:
        g.db = mysql.connector.connect(
            host=current_app.config['DB_HOST'],
            port=current_app.config['DB_PORT'],
            user=current_app.config['DB_USER'],
            password=current_app.config['DB_PASSWORD'],
            database=current_app.config['DB_NAME'],

            # Secure TiDB connection
            ssl_ca=current_app.config['DB_SSL_CA'],
            ssl_verify_cert=True,
            ssl_verify_identity=True
        )

    return g.db


def close_db(e=None):
    db = g.pop('db', None)
    if db is not None and db.is_connected():
        db.close()


def query_db(query, args=(), one=False):
    db = get_db()
    cursor = db.cursor(dictionary=True)

    cursor.execute(query, args)
    results = cursor.fetchall()
    cursor.close()

    if one:
        return results[0] if results else None

    return results


def execute_db(query, args=()):
    db = get_db()
    cursor = db.cursor()

    cursor.execute(query, args)
    db.commit()

    lastrowid = cursor.lastrowid
    rowcount = cursor.rowcount

    cursor.close()

    return lastrowid if lastrowid else rowcount
