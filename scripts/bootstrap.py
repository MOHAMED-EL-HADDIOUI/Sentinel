import sqlalchemy as sa
d="postgresql://sentinel:sentinel@localhost:5432/sentinel"
try:
  e=sa.create_engine(d)
  with e.begin() as c:
    c.execute(sa.text("CREATE TABLE IF NOT EXISTS tenants(id TEXT PRIMARY KEY, name TEXT)"))
    c.execute(sa.text("CREATE TABLE IF NOT EXISTS users(id TEXT PRIMARY KEY, tenant_id TEXT, email TEXT, role TEXT)"))
    c.execute(sa.text("CREATE TABLE IF NOT EXISTS policies(id TEXT PRIMARY KEY, tenant_id TEXT, action TEXT, env TEXT, risk TEXT, approval BOOL, spec JSONB)"))
    c.execute(sa.text("CREATE TABLE IF NOT EXISTS approvals(id TEXT PRIMARY KEY, tenant_id TEXT, incident_id TEXT, action TEXT, status TEXT, created TIMESTAMPTZ DEFAULT now())"))
    c.execute(sa.text("CREATE TABLE IF NOT EXISTS audit(actor TEXT, action TEXT, target TEXT, tenant_id TEXT, ts TIMESTAMPTZ DEFAULT now())"))
  print("postgres bootstrap ok")
except Exception as ex: print("bootstrap skipped:", ex)
