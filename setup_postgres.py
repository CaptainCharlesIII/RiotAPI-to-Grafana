# setup_postgres.py
"""
One-time (but safe to re-run) setup:
  1. Creates the 'riot_stats' database if needed
  2. Creates / migrates all tables, indexes and views (see db_schema.py)
  3. Loads rune names + icons into the `runes` table from Data Dragon
"""
import psycopg2
from db_schema import get_connection, ensure_schema, sync_rune_reference

try:
    # ==========================================
    # STEP 1: Create the database
    # ==========================================
    conn = get_connection(database='postgres')
    conn.autocommit = True
    cursor = conn.cursor()

    cursor.execute("SELECT 1 FROM pg_database WHERE datname='riot_stats'")
    if not cursor.fetchone():
        cursor.execute('CREATE DATABASE riot_stats')
        print("Database 'riot_stats' created successfully!")
    else:
        print("Database 'riot_stats' already exists")

    cursor.close()
    conn.close()

    # ==========================================
    # STEP 2: Create / migrate all tables, indexes, views
    # ==========================================
    conn = get_connection()
    ensure_schema(conn, verbose=True)

    # ==========================================
    # STEP 3: Rune lookup table
    # ==========================================
    try:
        sync_rune_reference(conn)
    except Exception as e:
        print(f"Could not load rune reference data (will retry when you run riot_to_db_postgres.py): {e}")

    conn.close()

    print("\nPostgreSQL is fully set up and ready!")
    print("Next step: Run riot_to_db_postgres.py")

except psycopg2.OperationalError as e:
    print("Connection failed. Check:")
    print("   1. PostgreSQL is running")
    print("   2. Password is correct")
    print(f"   Error: {e}")
except Exception as e:
    print(f"Error: {e}")
