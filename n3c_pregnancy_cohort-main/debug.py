
import psycopg
import socket
import time
from getpass import getpass

HOST = "ohdsicdmdb.postgres.database.azure.com"
PORT = 5432
DATABASE = "tufts"
USER = "dqdteam"

# 1. Check DNS
print("STEP 1: Checking DNS...", flush=True)

try:
    ip = socket.gethostbyname(HOST)
    print("Resolved IP:", ip, flush=True)
except Exception as e:
    print("DNS ERROR:", repr(e), flush=True)
    raise SystemExit

# 2. Check TCP connection
print("STEP 2: Checking port 5432...", flush=True)

try:
    with socket.create_connection((HOST, PORT), timeout=5):
        print("TCP connection successful!", flush=True)
except Exception as e:
    print("TCP ERROR:", repr(e), flush=True)
    raise SystemExit

# 3. Connect to PostgreSQL
print("Waiting for password...", flush=True)
password = input("Database password: ")
print("Password received. Length:", len(password), flush=True)

print("STEP 3: Connecting to PostgreSQL...", flush=True)

start = time.time()

try:
    with psycopg.connect(
        host=HOST,
        port=PORT,
        dbname=DATABASE,
        user=USER,
        password=password,
        sslmode="require",
        connect_timeout=5
    ) as conn:

        print("PostgreSQL connected!", flush=True)

        with conn.cursor() as cur:
            cur.execute("SELECT 1;")
            print("SQL Result:", cur.fetchone(), flush=True)

except Exception as e:
    print("DATABASE ERROR:", type(e).__name__, str(e), flush=True)

finally:
    print("Elapsed:", round(time.time() - start, 2), "seconds")
