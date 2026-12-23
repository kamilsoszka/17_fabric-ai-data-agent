# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "2f0ee777-eb2d-44c6-ba57-738ed8857b2d",
# META       "default_lakehouse_name": "lh_ai_agent",
# META       "default_lakehouse_workspace_id": "d06be84c-40b7-41f3-bc6e-b6648abe0a36",
# META       "known_lakehouses": [
# META         {
# META           "id": "2f0ee777-eb2d-44c6-ba57-738ed8857b2d"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from __future__ import annotations

import base64
import hashlib
import json
import time
from typing import Any

import sempy.fabric as fabric

WORKSPACE_ID = "d06be84c-40b7-41f3-bc6e-b6648abe0a36"
SEMANTIC_MODEL_ID = "f5ff099f-f219-4085-a041-c3bc275a7717"
REPORT_NAME = "rp_ai_agent_monitor"

client = fabric.FabricRestClient()


def md5_id(seed: str) -> str:
    return hashlib.md5(seed.encode("utf-8")).hexdigest()[:20]


def b64_enc(obj: str | dict[str, Any]) -> str:
    raw = obj if isinstance(obj, str) else json.dumps(obj, ensure_ascii=False, indent=2)
    return base64.b64encode(raw.encode("utf-8")).decode("ascii")


def b64_dec(s: str) -> str:
    return base64.b64decode(s.encode("ascii")).decode("utf-8")


def wait_lro(resp: Any, label: str, timeout_s: int = 120) -> dict[str, Any]:
    if resp.status_code in (200, 201):
        return resp.json() if resp.text else {}
    if resp.status_code != 202:
        raise RuntimeError(f"{label} failed: HTTP {resp.status_code} | {resp.text[:1000]}")
    op_url = resp.headers.get("Location") or ""
    if op_url.startswith("https://"):
        op_path = "v1/" + op_url.split("/v1/", 1)[-1]
    else:
        op_path = f"v1/operations/{resp.headers.get('x-ms-operation-id')}"
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        time.sleep(2.0)
        st = client.get(op_path)
        if st.status_code != 200:
            continue
        body = st.json()
        status = body.get("status", "")
        if status == "Succeeded":
            try:
                res = client.get(f"{op_path}/result")
                return res.json() if res.status_code == 200 and res.text else body
            except Exception:
                return body
        if status in ("Failed", "Cancelled"):
            raise RuntimeError(f"{label} LRO {status}: {json.dumps(body)[:1000]}")
    raise TimeoutError(f"{label} LRO timeout after {timeout_s}s")


# =====================================================================
# 1/3 Aktualizacja miar TMDL (deduplikacja Latest per test_id + sekundy)
# =====================================================================
print("1/3 Aktualizacja miar DAX w sm_ai_agent_monitor (TMDL)...")
sm_def_resp = client.post(
    f"v1/workspaces/{WORKSPACE_ID}/semanticModels/{SEMANTIC_MODEL_ID}/getDefinition?format=TMDL",
    json={},
)
sm_def = wait_lro(sm_def_resp, "getDefinition(TMDL)")
parts = sm_def.get("definition", {}).get("parts", [])

NEW_MEASURES = {
    "agent_audit_log": [
        (
            "Avg Latency OK s",
            'DIVIDE(CALCULATE(AVERAGE(\'agent_audit_log\'[latency_ms]), \'agent_audit_log\'[status] = "success"), 1000, 0)',
            '0.00" s"',
        ),
    ],
    "agent_eval_results": [
        (
            "Latest Eval Accuracy",
            (
                "DIVIDE("
                "SUMX(VALUES('agent_eval_results'[test_id]), "
                "VAR _m = CALCULATE(MAX('agent_eval_results'[eval_ts_utc])) "
                "RETURN IF(CALCULATE(COUNTROWS(FILTER('agent_eval_results', 'agent_eval_results'[passed] = TRUE())), "
                "'agent_eval_results'[eval_ts_utc] = _m) > 0, 1, 0)), "
                "DISTINCTCOUNT('agent_eval_results'[test_id]), 0)"
            ),
            "0.0%",
        ),
        (
            "Latest Security Block Rate",
            (
                "VAR _secTests = CALCULATETABLE(VALUES('agent_eval_results'[test_id]), 'agent_eval_results'[category] = \"security\") "
                "RETURN DIVIDE("
                "SUMX(_secTests, "
                "VAR _m = CALCULATE(MAX('agent_eval_results'[eval_ts_utc])) "
                "RETURN IF(CALCULATE(COUNTROWS(FILTER('agent_eval_results', 'agent_eval_results'[passed] = TRUE())), "
                "'agent_eval_results'[eval_ts_utc] = _m) > 0, 1, 0)), "
                "COUNTROWS(_secTests), 0)"
            ),
            "0.0%",
        ),
        (
            "Latest Eval Avg Latency s",
            (
                "AVERAGEX(VALUES('agent_eval_results'[test_id]), "
                "VAR _m = CALCULATE(MAX('agent_eval_results'[eval_ts_utc])) "
                "RETURN DIVIDE(CALCULATE(AVERAGE('agent_eval_results'[latency_ms]), "
                "'agent_eval_results'[eval_ts_utc] = _m), 1000, 0))"
            ),
            '0.00" s"',
        ),
    ],
}

updated_parts = []
added = 0
for p in parts:
    path = p["path"]
    if path.startswith("definition/tables/") and path.endswith(".tmdl"):
        tname = path.split("/")[-1].replace(".tmdl", "")
        if tname in NEW_MEASURES:
            txt = b64_dec(p["payload"])
            blocks = []
            for m_name, m_expr, m_fmt in NEW_MEASURES[tname]:
                if f"measure '{m_name}'" not in txt and f"measure {m_name}" not in txt:
                    blocks.append(f"\n\tmeasure '{m_name}' = {m_expr}\n\t\tformatString: {m_fmt}\n")
                    added += 1
            if blocks:
                marker = "\n\tpartition "
                if marker in txt:
                    head, tail = txt.split(marker, 1)
                    txt = head.rstrip() + "\n" + "".join(blocks) + "\n\tpartition " + tail
                else:
                    txt = txt.rstrip() + "\n" + "".join(blocks)
                p = {"path": path, "payload": b64_enc(txt), "payloadType": "InlineBase64"}
    updated_parts.append(p)

if added > 0:
    upd = client.post(
        f"v1/workspaces/{WORKSPACE_ID}/semanticModels/{SEMANTIC_MODEL_ID}/updateDefinition",
        json={"definition": {"format": "TMDL", "parts": updated_parts}},
    )
    wait_lro(upd, "updateDefinition(TMDL)")
    print(f"TMDL OK (+{added} nowych miar).")
else:
    print("TMDL OK (wszystkie miary już istnieją).")

# =====================================================================
# 2/3 Weryfikacja live wartości KPI z modelu
# =====================================================================
print("\n2/3 Weryfikacja live wartości KPI w sm_ai_agent_monitor:")
check_df = fabric.evaluate_dax(
    workspace=WORKSPACE_ID,
    dataset=SEMANTIC_MODEL_ID,
    dax_string=(
        'EVALUATE ROW('
        '"Latest_Acc", [Latest Eval Accuracy], '
        '"Sec_Block", [Latest Security Block Rate], '
        '"Eval_Lat_s", [Latest Eval Avg Latency s], '
        '"Success_Rate", [Success Rate], '
        '"Avg_Lat_OK_s", [Avg Latency OK s], '
        '"Total_Runs", [Total Runs])'
    ),
)
print(check_df.to_string(index=False))

# =====================================================================
# 3/3 Przebudowany raport PBIR (czysty motyw bez podwójnych ramek)
# =====================================================================
print("\n3/3 Przebudowa raportu PBIR rp_ai_agent_monitor...")
PAGE_ID = md5_id("rp_ai_agent_monitor:page:overview")

clean_dark_theme = {
    "name": "FabricAIAgentDarkV2",
    "dataColors": ["#2563EB", "#10B981", "#38BDF8", "#F59E0B", "#EF4444", "#8B5CF6", "#64748B"],
    "background": "#0F172A",
    "foreground": "#F8FAFC",
    "tableAccent": "#2563EB",
    "textClasses": {
        "callout": {"fontSize": 26, "fontFace": "Segoe UI Semibold", "color": "#F8FAFC"},
        "title": {"fontSize": 11, "fontFace": "Segoe UI Semibold", "color": "#CBD5E1"},
        "header": {"fontSize": 10, "fontFace": "Segoe UI Semibold", "color": "#94A3B8"},
        "label": {"fontSize": 10, "fontFace": "Segoe UI", "color": "#94A3B8"},
    },
    "visualStyles": {
        "page": {
            "*": {
                "background": [{"color": {"solid": {"color": "#0F172A"}}, "transparency": 0}],
            }
        },
        "tableEx": {
            "*": {
                "columnHeaders": [{
                    "fontColor": {"solid": {"color": "#94A3B8"}},
                    "backColor": {"solid": {"color": "#0F172A"}},
                    "outline": "BottomOnly",
                    "wordWrap": False,
                }],
                "values": [{
                    "fontColorPrimary": {"solid": {"color": "#E2E8F0"}},
                    "backColorPrimary": {"solid": {"color": "#1E293B"}},
                    "fontColorSecondary": {"solid": {"color": "#E2E8F0"}},
                    "backColorSecondary": {"solid": {"color": "#162032"}},
                    "wordWrap": False,
                }],
                "grid": [{
                    "gridHorizontal": True,
                    "gridHorizontalColor": {"solid": {"color": "#263348"}},
                    "gridVertical": False,
                    "outlineColor": {"solid": {"color": "#334155"}},
                    "rowPadding": 4,
                }],
            }
        },
    },
}


def lit(val: str) -> dict[str, Any]:
    return {"expr": {"Literal": {"Value": val}}}


def solid(hex_color: str) -> dict[str, Any]:
    return {"solid": {"color": lit(f"'{hex_color}'")}}


def measure_field(table: str, measure: str) -> dict[str, Any]:
    return {
        "field": {"Measure": {"Expression": {"SourceRef": {"Entity": table}}, "Property": measure}},
        "queryRef": f"{table}.{measure}",
        "nativeQueryRef": measure,
    }


def column_field(table: str, column: str) -> dict[str, Any]:
    return {
        "field": {"Column": {"Expression": {"SourceRef": {"Entity": table}}, "Property": column}},
        "queryRef": f"{table}.{column}",
        "nativeQueryRef": column,
    }


def container_objs(title: str, border_hex: str = "#334155", show_header: bool = True) -> dict[str, Any]:
    objs: dict[str, Any] = {
        "title": [{
            "properties": {
                "show": lit("true"),
                "text": lit(f"'{title}'"),
                "fontColor": solid("#CBD5E1"),
                "fontSize": lit("11D"),
                "bold": lit("true"),
            }
        }],
        "background": [{"properties": {"show": lit("true"), "color": solid("#1E293B"), "transparency": lit("0D")}}],
        "border": [{"properties": {"show": lit("true"), "color": solid(border_hex), "radius": lit("8D")}}],
        "padding": [{"properties": {"top": lit("8D"), "bottom": lit("8D"), "left": lit("12D"), "right": lit("12D")}}],
    }
    if not show_header:
        objs["visualHeader"] = [{"properties": {"show": lit("false")}}]
    return objs


def make_kpi_card(seed: str, x: int, y: int, w: int, h: int, table: str, measure: str, title: str, accent: str) -> dict[str, Any]:
    vid = md5_id(seed)
    return {
        "path": f"definition/pages/{PAGE_ID}/visuals/{vid}/visual.json",
        "payload": b64_enc({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.7.0/schema.json",
            "name": vid,
            "position": {"x": x, "y": y, "z": 1000, "width": w, "height": h, "tabOrder": 1000},
            "visual": {
                "visualType": "cardVisual",
                "query": {"queryState": {"Data": {"projections": [measure_field(table, measure)]}}},
                "objects": {
                    "outline": [
                        {"properties": {"show": lit("false")}},
                        {"selector": {"id": "default"}, "properties": {"show": lit("false")}},
                    ],
                    "fillCustom": [
                        {"properties": {"show": lit("false")}},
                        {"selector": {"id": "default"}, "properties": {"show": lit("false")}},
                    ],
                    "accentBar": [
                        {"properties": {"show": lit("true"), "position": lit("'Top'"), "width": lit("3D"), "color": solid(accent)}},
                        {"selector": {"id": "default"}, "properties": {"show": lit("true"), "position": lit("'Top'"), "width": lit("3D"), "color": solid(accent)}},
                    ],
                    "label": [
                        {"properties": {"show": lit("false")}},
                        {"selector": {"id": "default"}, "properties": {"show": lit("false")}},
                    ],
                    "value": [
                        {"properties": {"fontColor": solid("#F8FAFC"), "fontSize": lit("26D"), "labelDisplayUnits": lit("1D"), "bold": lit("true")}},
                        {"selector": {"id": "default"}, "properties": {"fontColor": solid("#F8FAFC"), "fontSize": lit("26D"), "labelDisplayUnits": lit("1D"), "bold": lit("true")}},
                    ],
                },
                "visualContainerObjects": container_objs(title, border_hex="#334155", show_header=False),
                "drillFilterOtherVisuals": True,
            },
        }),
        "payloadType": "InlineBase64",
    }


def make_chart(seed: str, visual_type: str, x: int, y: int, w: int, h: int, cat_tbl: str, cat_col: str, val_tbl: str, val_measure: str, title: str, bar_color: str) -> dict[str, Any]:
    vid = md5_id(seed)
    return {
        "path": f"definition/pages/{PAGE_ID}/visuals/{vid}/visual.json",
        "payload": b64_enc({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.7.0/schema.json",
            "name": vid,
            "position": {"x": x, "y": y, "z": 2000, "width": w, "height": h, "tabOrder": 2000},
            "visual": {
                "visualType": visual_type,
                "query": {
                    "queryState": {
                        "Category": {"projections": [column_field(cat_tbl, cat_col)]},
                        "Y": {"projections": [measure_field(val_tbl, val_measure)]},
                    }
                },
                "objects": {
                    "categoryAxis": [{"properties": {"show": lit("true"), "showAxisTitle": lit("false"), "labelColor": solid("#94A3B8"), "fontSize": lit("10D")}}],
                    "valueAxis": [{"properties": {"show": lit("false"), "showAxisTitle": lit("false"), "gridlineShow": lit("false")}}],
                    "labels": [{"properties": {"show": lit("true"), "color": solid("#F8FAFC"), "fontSize": lit("10D")}}],
                    "dataPoint": [{"properties": {"fill": solid(bar_color)}}],
                },
                "visualContainerObjects": container_objs(title, border_hex="#334155", show_header=False),
                "drillFilterOtherVisuals": True,
            },
        }),
        "payloadType": "InlineBase64",
    }


def make_table(seed: str, x: int, y: int, w: int, h: int, table: str, columns: list[str], title: str) -> dict[str, Any]:
    vid = md5_id(seed)
    return {
        "path": f"definition/pages/{PAGE_ID}/visuals/{vid}/visual.json",
        "payload": b64_enc({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.7.0/schema.json",
            "name": vid,
            "position": {"x": x, "y": y, "z": 3000, "width": w, "height": h, "tabOrder": 3000},
            "visual": {
                "visualType": "tableEx",
                "query": {"queryState": {"Values": {"projections": [column_field(table, c) for c in columns]}}},
                "visualContainerObjects": container_objs(title, border_hex="#334155", show_header=True),
                "drillFilterOtherVisuals": True,
            },
        }),
        "payloadType": "InlineBase64",
    }


def make_header(seed: str, x: int, y: int, w: int, h: int, heading: str, subtitle: str) -> dict[str, Any]:
    vid = md5_id(seed)
    return {
        "path": f"definition/pages/{PAGE_ID}/visuals/{vid}/visual.json",
        "payload": b64_enc({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.7.0/schema.json",
            "name": vid,
            "position": {"x": x, "y": y, "z": 500, "width": w, "height": h, "tabOrder": 500},
            "visual": {
                "visualType": "textbox",
                "objects": {
                    "general": [{
                        "properties": {
                            "paragraphs": [
                                {"textRuns": [{"value": heading, "textStyle": {"fontWeight": "bold", "fontSize": "18pt", "color": "#F8FAFC"}}]},
                                {"textRuns": [{"value": subtitle, "textStyle": {"fontSize": "9.5pt", "color": "#94A3B8"}}]},
                            ]
                        }
                    }]
                },
                "visualContainerObjects": {
                    "background": [{"properties": {"show": lit("false")}}],
                    "border": [{"properties": {"show": lit("false")}}],
                    "visualHeader": [{"properties": {"show": lit("false")}}],
                },
            },
        }),
        "payloadType": "InlineBase64",
    }


VER_OBJ = {"visual": "2.7.0", "report": "3.1.0", "page": "2.1.0"}

pbir_parts = [
    {
        "path": "definition.pbir",
        "payload": b64_enc({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json",
            "version": "4.0",
            "datasetReference": {"byConnection": {"connectionString": f"semanticmodelid={SEMANTIC_MODEL_ID}"}},
        }),
        "payloadType": "InlineBase64",
    },
    {
        "path": "definition/version.json",
        "payload": b64_enc({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json",
            "version": "2.0.0",
        }),
        "payloadType": "InlineBase64",
    },
    {
        "path": "definition/report.json",
        "payload": b64_enc({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/3.1.0/schema.json",
            "themeCollection": {
                "baseTheme": {"name": "CY25SU12", "reportVersionAtImport": VER_OBJ, "type": "SharedResources"},
                "customTheme": {"name": "dark_theme.json", "reportVersionAtImport": VER_OBJ, "type": "RegisteredResources"},
            },
            "resourcePackages": [{
                "name": "RegisteredResources",
                "type": "RegisteredResources",
                "items": [{"name": "dark_theme.json", "path": "dark_theme.json", "type": "CustomTheme"}],
            }],
            "settings": {
                "useStylableVisualContainerHeader": True,
                "exportDataMode": "AllowSummarized",
                "defaultDrillFilterOtherVisuals": True,
            },
        }),
        "payloadType": "InlineBase64",
    },
    {
        "path": "StaticResources/RegisteredResources/dark_theme.json",
        "payload": b64_enc(clean_dark_theme),
        "payloadType": "InlineBase64",
    },
    {
        "path": "definition/pages/pages.json",
        "payload": b64_enc({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.0.0/schema.json",
            "pageOrder": [PAGE_ID],
            "activePageName": PAGE_ID,
        }),
        "payloadType": "InlineBase64",
    },
    {
        "path": f"definition/pages/{PAGE_ID}/page.json",
        "payload": b64_enc({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.1.0/schema.json",
            "name": PAGE_ID,
            "displayName": "Agent Monitor",
            "displayOption": "FitToPage",
            "height": 720,
            "width": 1280,
            "objects": {"background": [{"properties": {"color": solid("#0F172A"), "transparency": lit("0D")}}]},
        }),
        "payloadType": "InlineBase64",
    },
    make_header(
        "hdr_v2", 24, 12, 1229, 60,
        "Governed Text-to-DAX AI Agent Monitor",
        "sm_analytics_core (read-only)  ·  Gemini 3.5 Flash-Lite  ·  Direct Lake OneLake (lh_ai_agent)  ·  Golden QA: 11/12 v1 → 12/12 v2",
    ),
    make_kpi_card("kpi_acc_v2", 24, 82, 233, 102, "agent_eval_results", "Latest Eval Accuracy", "Golden QA (Latest)", "#10B981"),
    make_kpi_card("kpi_sec_v2", 273, 82, 233, 102, "agent_eval_results", "Latest Security Block Rate", "Security Block Rate", "#10B981"),
    make_kpi_card("kpi_lat_v2", 522, 82, 233, 102, "agent_eval_results", "Latest Eval Avg Latency s", "Avg Eval Latency", "#2563EB"),
    make_kpi_card("kpi_suc_v2", 771, 82, 233, 102, "agent_audit_log", "Success Rate", "Run Success Rate (All)", "#2563EB"),
    make_kpi_card("kpi_run_v2", 1020, 82, 233, 102, "agent_audit_log", "Total Runs", "Total Agent Runs", "#2563EB"),
    make_chart("cht_lat_v2", "clusteredBarChart", 24, 200, 606, 218, "agent_eval_results", "category", "agent_eval_results", "Latest Eval Avg Latency s", "Avg Latency (s) by Category — Latest", "#2563EB"),
    make_chart("cht_acc_v2", "clusteredColumnChart", 646, 200, 607, 218, "agent_eval_results", "category", "agent_eval_results", "Latest Eval Accuracy", "Accuracy (%) by Category — Latest", "#10B981"),
    make_table(
        "tbl_eval_v2", 24, 434, 1229, 266,
        "agent_eval_results",
        ["test_id", "category", "passed", "status", "model", "latency_ms", "total_tokens", "eval_ts_utc", "failure_reason"],
        "Golden QA Evaluation Log — Full History (v1 Baseline + v2 Q10 Fix)",
    ),
]

items = fabric.list_items(workspace=WORKSPACE_ID)
existing = items[(items["Display Name"] == REPORT_NAME) & (items["Type"] == "Report")]

if len(existing) == 0:
    create_resp = client.post(
        f"v1/workspaces/{WORKSPACE_ID}/reports",
        json={
            "displayName": REPORT_NAME,
            "description": "Governed Text-to-DAX AI Agent Monitoring (PBIR v2, dark theme)",
            "definition": {"format": "PBIR", "parts": pbir_parts},
        },
    )
    created = wait_lro(create_resp, "createReport(PBIR v2)")
    report_id = created.get("id") or fabric.resolve_item_id(item=REPORT_NAME, item_type="Report", workspace=WORKSPACE_ID)
else:
    report_id = str(existing["Id"].iloc[0])
    upd_rep = client.post(
        f"v1/workspaces/{WORKSPACE_ID}/reports/{report_id}/updateDefinition",
        json={"definition": {"format": "PBIR", "parts": pbir_parts}},
    )
    wait_lro(upd_rep, "updateReportDefinition(PBIR v2)")

print("\n=== GOTOWE (v2) ===")
print(f"URL: https://app.fabric.microsoft.com/groups/{WORKSPACE_ID}/reports/{report_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
