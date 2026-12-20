"""Generate GlobalPartners architecture + data model as a multi-page draw.io file."""
import sys
from xml.sax.saxutils import escape

OUT = sys.argv[1]

AWS_COLORS = {
    "analytics": "#8C4FFF", "storage": "#7AA116", "database": "#C925D1",
    "integration": "#E7157B", "security": "#DD344C", "compute": "#ED7100",
    "mgmt": "#E7157B", "network": "#8C4FFF", "devtools": "#C925D1",
}


class Page:
    def __init__(self, name, pid):
        self.name, self.pid, self.cells, self.n = name, pid, [], 0

    def _id(self):
        self.n += 1
        return f"{self.pid}-{self.n}"

    def box(self, x, y, w, h, label, style, parent="1"):
        i = self._id()
        self.cells.append(
            f'<mxCell id="{i}" value="{escape(label, {chr(34): "&quot;"})}" style="{style}" vertex="1" parent="{parent}">'
            f'<mxGeometry x="{x}" y="{y}" width="{w}" height="{h}" as="geometry"/></mxCell>')
        return i

    def icon(self, x, y, label, res, cat, size=56, right=False):
        pos = "labelPosition=right;verticalLabelPosition=middle;align=left;verticalAlign=middle;spacingLeft=4;" if right else ""
        style = (f"sketch=0;outlineConnect=0;fontColor=#232F3E;gradientColor=none;fillColor={AWS_COLORS[cat]};"
                 f"strokeColor=#ffffff;dashed=0;verticalLabelPosition=bottom;verticalAlign=top;align=center;"
                 f"html=1;fontSize=11;fontStyle=0;aspect=fixed;shape=mxgraph.aws4.resourceIcon;resIcon=mxgraph.aws4.{res};{pos}")
        return self.box(x, y, size, size, label, style)

    def group(self, x, y, w, h, label, kind=None, stroke="#232F3E", dashed=0, fill="none"):
        if kind:
            style = (f"points=[];outlineConnect=0;gradientColor=none;html=1;whiteSpace=wrap;fontSize=12;fontStyle=1;"
                     f"container=0;pointerEvents=0;collapsible=0;recursiveResize=0;shape=mxgraph.aws4.group;"
                     f"grIcon=mxgraph.aws4.{kind};strokeColor={stroke};fillColor={fill};verticalAlign=top;align=left;"
                     f"spacingLeft=30;fontColor={stroke};dashed={dashed};")
        else:
            style = (f"rounded=1;arcSize=4;whiteSpace=wrap;html=1;fillColor={fill};strokeColor={stroke};dashed={dashed};"
                     f"verticalAlign=top;align=left;spacingLeft=10;fontStyle=1;fontSize=12;fontColor={stroke};")
        return self.box(x, y, w, h, label, style)

    def note(self, x, y, w, h, html, fill="#F5F5F5", stroke="#999999", size=10):
        style = (f"rounded=1;arcSize=6;whiteSpace=wrap;html=1;fillColor={fill};strokeColor={stroke};align=left;"
                 f"verticalAlign=top;spacingLeft=6;spacingTop=2;fontSize={size};")
        return self.box(x, y, w, h, html, style)

    def text(self, x, y, w, h, html, size=12, bold=0, align="left", color="#232F3E"):
        style = (f"text;html=1;strokeColor=none;fillColor=none;align={align};verticalAlign=middle;whiteSpace=wrap;"
                 f"fontSize={size};fontStyle={bold};fontColor={color};")
        return self.box(x, y, w, h, html, style)

    def edge(self, s, t, label="", color="#232F3E", dashed=0, extra=""):
        i = self._id()
        style = (f"edgeStyle=orthogonalEdgeStyle;rounded=1;html=1;endArrow=block;endFill=1;strokeWidth=1.5;"
                 f"strokeColor={color};dashed={dashed};fontSize=10;labelBackgroundColor=#ffffff;{extra}")
        self.cells.append(
            f'<mxCell id="{i}" value="{escape(label, {chr(34): "&quot;"})}" style="{style}" edge="1" parent="1" source="{s}" target="{t}">'
            f'<mxGeometry relative="1" as="geometry"/></mxCell>')
        return i

    def xml(self, w, h):
        body = "".join(self.cells)
        return (f'<diagram name="{self.name}" id="{self.pid}"><mxGraphModel dx="1600" dy="1000" grid="1" gridSize="10" '
                f'guides="1" tooltips="1" connect="1" arrows="1" fold="1" page="1" pageScale="1" pageWidth="{w}" '
                f'pageHeight="{h}" math="0" shadow="0"><root><mxCell id="0"/><mxCell id="1" parent="0"/>{body}'
                f'</root></mxGraphModel></diagram>')


# ---------------------------------------------------------------- Page 1: architecture
p = Page("1 - Pipeline Architecture", "arch")
p.text(40, 10, 1500, 30, "GlobalPartners Business Analysis — AWS Data Pipeline Architecture", 18, 1)
p.text(40, 38, 1500, 20, "On-prem SQL Server (RDS Express, neighboring AZ) → Site-to-Site VPN → Glue PySpark (ingest → silver → gold) → S3 → Athena → Power BI", 11, 2, color="#555555")

# On-prem
p.group(40, 80, 200, 420, "On-Prem VPC<br>(neighboring AZ)", "group_corporate_data_center", "#5A6B86")
sql = p.icon(110, 130, "RDS SQL Server<br>Express (source)", "rds", "database", 60)
swan = p.icon(115, 250, "strongSwan EC2<br>VPN device", "ec2", "compute", 50)
p.note(55, 360, 170, 120, "<b>Source tables</b><br>• order_items<br>• order_item_options<br>• date_dim<br>loaded from S3 via BULK INSERT", "#FFFFFF", "#5A6B86", 10)

vpn = p.icon(275, 255, "Site-to-Site<br>VPN (live)", "site_to_site_vpn", "network", 50)

# AWS
p.group(360, 80, 1180, 750, "AWS Cloud", "group_aws_cloud_alt", "#232F3E")

p.group(530, 110, 760, 150, "Amazon S3 Data Lake", "group_region", "#7AA116", 1)
b = p.icon(570, 145, "Raw<br>as read from source", "simple_storage_service", "storage")
s1 = p.icon(830, 145, "Silver<br>cleaned", "simple_storage_service", "storage")
gld = p.icon(1090, 145, "Gold<br>star schema + CLV", "simple_storage_service", "storage")

g0 = p.icon(440, 320, "Glue job (PySpark)<br>ingest_raw (JDBC over VPN)", "glue", "analytics", right=True)

sg = p.group(650, 285, 230, 215, "Glue jobs: raw → silver<br>(run in parallel)", stroke="#8C4FFF", dashed=1)
p.icon(665, 330, "silver_order_items<br>clean, dedupe, revenue", "glue", "analytics", 40, right=True)
p.icon(665, 390, "silver_order_item_options<br>dedupe, quarantine orphans", "glue", "analytics", 40, right=True)
p.icon(665, 450, "silver_dim_date<br>calendar 2020–2026", "glue", "analytics", 40, right=True)

gg = p.group(910, 285, 285, 275, "Glue jobs: silver → gold<br>(A → B → C and D)", stroke="#8C4FFF", dashed=1)
p.icon(925, 330, "A: gold_dimensions<br>customer SCD2, restaurant, item", "glue", "analytics", 40, right=True)
p.icon(925, 385, "B: gold_facts<br>order line + order", "glue", "analytics", 40, right=True)
p.icon(925, 440, "C: gold_customer_daily_clv<br>CLV, RFM, churn", "glue", "analytics", 40, right=True)
p.icon(925, 495, "D: gold_aggregates<br>sales, location, loyalty, discount", "glue", "analytics", 40, right=True)

cat = p.icon(1330, 320, "Glue<br>Data Catalog", "glue_data_catalog", "analytics")
ath = p.icon(1330, 145, "Amazon Athena", "athena", "analytics")
gw = p.icon(1460, 145, "Power BI gateway<br>(EC2)", "ec2", "compute", 50)

p.edge(sql, swan, "port 1433", extra="exitX=0.5;exitY=1;entryX=0.5;entryY=0;")
p.edge(swan, vpn, "IPsec")
p.edge(vpn, g0, "JDBC", extra="exitX=1;exitY=0.5;entryX=0;entryY=0.5;")
p.edge(g0, b, "parquet", extra="exitX=1;exitY=0;entryX=0.5;entryY=1;")
p.edge(b, sg, "", extra="exitX=1;exitY=0.5;entryX=0.4;entryY=0;")
p.edge(sg, s1, "", extra="exitX=0.9;exitY=0;entryX=0.5;entryY=1;")
p.edge(s1, gg, "", extra="exitX=1;exitY=0.5;entryX=0.4;entryY=0;")
p.edge(gg, gld, "", extra="exitX=0.9;exitY=0;entryX=0.5;entryY=1;")
p.edge(gld, ath, "")
p.edge(cat, ath, "schemas", dashed=1)
p.edge(ath, gw, "ODBC")

pbi = p.box(1570, 148, 90, 50, "<b>Power BI</b><br>Dashboards", "rounded=1;whiteSpace=wrap;html=1;fillColor=#F2C811;fontColor=#000000;strokeColor=none;fontSize=11;")
p.edge(gw, pbi, "")

# Glue workflow triggers
trg = p.icon(390, 620, "Glue scheduled trigger<br>cron(30 15 * * ? *) UTC<br>= 10:30 AM ET (EST)", "glue", "analytics", 50)
p.edge(trg, g0, "① start", "#E7157B", 1, "exitX=0.5;exitY=0;entryX=0;entryY=0.5;")
p.edge(g0, sg, "② on SUCCEEDED", "#E7157B", 1, "exitX=0.5;exitY=1;entryX=0;entryY=0.5;")
p.edge(sg, gg, "③ when ALL 3 succeeded", "#E7157B", 1, "exitX=0.5;exitY=1;entryX=0.5;entryY=1;")
p.note(560, 620, 420, 60, "<b>Glue Workflow</b>: one scheduled trigger starts ingest; conditional triggers (on SUCCEEDED, AND across parallel jobs) start each next step. Gold: A → B, then C and D in parallel.", "#FCE4EC", "#E7157B", 10)
kms = p.icon(1180, 620, "KMS<br>encryption", "key_management_service", "security", 50)
sm = p.icon(1320, 620, "Secrets Manager<br>source DB credentials", "secrets_manager", "security", 50)

# CI/CD
p.group(40, 700, 300, 130, "CI/CD", stroke="#24292E", dashed=1)
gh = p.box(60, 735, 100, 50, "<b>GitHub</b><br>repo (code, SQL, .pbip)", "rounded=1;whiteSpace=wrap;html=1;fillColor=#24292E;fontColor=#ffffff;strokeColor=none;fontSize=10;")
gha = p.box(200, 735, 120, 50, "<b>GitHub Actions</b><br>lint + PySpark tests", "rounded=1;whiteSpace=wrap;html=1;fillColor=#F3E5F5;strokeColor=#C925D1;fontSize=10;")
p.edge(gh, gha, "push / PR")
cfn = p.icon(420, 745, "CloudFormation<br>deploys VPCs, VPN, source RDS,<br>Glue jobs, workflow + triggers", "cloudformation", "mgmt", 50, right=True)
p.edge(gha, cfn, "deploy on merge<br>(OIDC role)", "#C925D1")

page1 = p.xml(1700, 860)

# ---------------------------------------------------------------- Page 2: data model
m = Page("2 - Data Model (Gold)", "model")
m.text(40, 10, 1500, 30, "Gold Layer Data Model — Star Schema with Daily CLV Snapshot (primary goal: how CLV evolves per customer per day)", 18, 1)


def table(pg, x, y, name, cols, color):
    h = 26 + 20 * len(cols)
    hdr = (f"swimlane;fontStyle=1;childLayout=stackLayout;horizontal=1;startSize=26;fillColor={color};"
           f"fontColor=#ffffff;horizontalStack=0;resizeParent=1;resizeLast=0;collapsible=0;marginBottom=0;html=1;fontSize=12;strokeColor={color};")
    t = pg.box(x, y, 250, h, name, hdr)
    for i, c in enumerate(cols):
        pg.box(0, 26 + 20 * i, 250, 20, c,
               "text;strokeColor=none;fillColor=#ffffff;align=left;verticalAlign=middle;spacingLeft=6;html=1;fontSize=10;", t)
    return t


FACT, DIM, AGG = "#1F4E79", "#2E7D32", "#8C4FFF"
dd = table(m, 40, 70, "dim_date", ["<b>PK date_key</b> DATE", "day_of_week, week, month, quarter, year", "is_weekend, is_holiday, holiday_name"], DIM)
dc = table(m, 40, 230, "dim_customer (SCD2)", ["<b>PK customer_sk</b>", "user_id (natural key)", "is_loyalty, printed_card_number (masked)", "first_order_date, acquisition_app", "valid_from, valid_to, is_current"], DIM)
dr = table(m, 40, 430, "dim_restaurant", ["<b>PK restaurant_sk</b>", "restaurant_id (location)", "first_seen_date, last_seen_date"], DIM)
di = table(m, 40, 560, "dim_item", ["<b>PK item_sk</b>", "item_name, item_category"], DIM)

fl = table(m, 380, 140, "fact_order_line (grain: line item)", [
    "<b>PK order_id, lineitem_id</b>", "FK date_key, customer_sk, restaurant_sk, item_sk",
    "app_name, currency, creation_time_utc, order_hour", "item_price, item_quantity",
    "item_revenue = price × qty", "option_revenue (Σ option_price × qty, &gt;0)",
    "discount_amount (Σ option_price × qty, &lt;0)", "gross_revenue, net_revenue", "is_discounted, is_loyalty"], FACT)
fo = table(m, 380, 400, "fact_order (grain: order)", [
    "<b>PK order_id</b>", "FK date_key, customer_sk, restaurant_sk", "line_count, gross_revenue, discount_amount, net_revenue",
    "is_discounted, is_loyalty, app_name"], FACT)

clv = table(m, 720, 70, "fact_customer_daily_clv  ★ PRIMARY", [
    "<b>PK snapshot_date, customer_sk</b>", "cumulative_revenue (to date)", "cumulative_orders, avg_order_value",
    "days_since_first_order, purchase_frequency", "predicted_clv (historic + projected)",
    "clv_percentile, clv_tier (High 20 / Med 60 / Low 20)", "recency_days, avg_gap_days",
    "spend_change_pct (last N vs prior N)", "r_score, f_score, m_score, rfm_segment",
    "churn_flag (&gt;45 days = at risk)"], FACT)
m.note(720, 330, 250, 150,
       "<b>Why a daily snapshot?</b><br>One row per customer per day lets the dashboard plot each customer's CLV curve, "
       "show tier migrations (Low→High) and back-test churn rules. Built incrementally: today's row = yesterday's row + today's orders "
       "(Iceberg MERGE, partitioned by snapshot_date).", "#E3F2FD", FACT)

a1 = table(m, 1060, 70, "agg_sales_daily", ["date_key, restaurant_sk, item_category, order_hour", "orders, items, gross / net revenue, AOV"], AGG)
a2 = table(m, 1060, 180, "agg_location_performance", ["restaurant_sk, period (week / month)", "revenue, AOV, orders_per_day, retention_rate", "revenue_rank"], AGG)
a3 = table(m, 1060, 310, "agg_loyalty_comparison", ["snapshot_date, is_loyalty", "customers, avg_spend, repeat_rate, avg_clv, AOV"], AGG)
a4 = table(m, 1060, 420, "agg_discount_effectiveness", ["date_key, restaurant_sk, is_discounted", "orders, gross_revenue, discount_amount, net_revenue"], AGG)
m.note(1060, 530, 250, 90, "Aggregates are thin, pre-computed marts so each Power BI page imports a small, fast Athena table (Import mode).", "#F3E5F5", AGG)

for d in (dd, dc, dr, di):
    m.edge(d, fl, "", "#666666", 0, "endArrow=ERmany;startArrow=ERone;endFill=0;startFill=0;")
m.edge(fl, fo, "roll-up", "#666666", 1)
m.edge(fo, clv, "daily accumulate", "#1F4E79")
m.edge(dc, clv, "", "#666666", 0, "endArrow=ERmany;startArrow=ERone;endFill=0;startFill=0;")
for a in (a1, a2, a3, a4):
    m.edge(fo, a, "", "#8C4FFF", 1)

page2 = m.xml(1400, 700)

with open(OUT, "w") as f:
    f.write(f'<mxfile host="app.diagrams.net" type="device">{page1}{page2}</mxfile>')
print("wrote", OUT)
