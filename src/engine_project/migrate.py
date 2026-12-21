import psycopg # talking to postgeress from python
from pathlib import Path
from engine_project.config import settings

url = settings.database_url


def migrate(url):
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTs schema_migrations (
                version TEXT PRIMARY KEY,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        """) # names of the mifration files that ran 


        rows = conn.execute("SELECT version FROM schema_migrations").fetchall()
        done = {row[0] for row in rows}

        
        for path in sorted(Path("migrations").glob("V*.sql")):
            if path.stem in done:
                continue
            with conn.transaction():
                conn.execute(path.read_text(encoding="utf-8"))
                conn.execute("INSERT INTO schema_migrations (version) VALUES (%s)", (path.stem,))
            
            print("applied", path.stem)


if __name__ == "__main__":
    migrate(settings.database_url)