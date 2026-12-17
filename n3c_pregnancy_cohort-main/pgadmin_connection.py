
import psycopg
from getpass import getpass

HOST = "ohdsicdmdb.postgres.database.azure.com"
DATABASE = "tufts"
PORT = 5432
USERNAME = "dqdteam"
SCHEMA = "mhf"

print("Starting...", flush=True)

password = input("Database password: ")

print("Connecting...", flush=True)

try:
    with psycopg.connect(
        host=HOST,
        port=PORT,
        dbname=DATABASE,
        user=USERNAME,
        password=password,
        sslmode="require",
        connect_timeout=5
    ) as conn:

        print("Connected successfully!", flush=True)

        with conn.cursor() as cur:
            cur.execute("SELECT 1;")
            print("Connection test:", cur.fetchone())

            cur.execute("""
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = %s
                  AND table_name IN (
                      'concept',
                      'concept_relationship'
                  )
                ORDER BY table_name;
            """, (SCHEMA,))

            print("Available tables:", cur.fetchall())

except Exception as e:
    print("ERROR:", type(e).__name__, str(e))
