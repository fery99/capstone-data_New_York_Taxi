from sqlalchemy import create_engine, text

engine = create_engine("postgresql+psycopg2://taxi:taxi@localhost:5432/nyc_taxi")

with engine.connect() as conn:
    for table in ["mart", "valid", "quarantine"]:
        rows = conn.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar()
        cols = conn.execute(text(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_name='{table}'")).scalar()
        print(f"{table:12} -> {rows:>10,} rows | {cols} columns")
