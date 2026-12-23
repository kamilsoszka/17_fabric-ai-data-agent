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

import os

os.environ["GEMINI_API_KEY"] = ""  # <-- zamień na swój klucz AIza...
os.environ["AGENT_PROVIDER"] = "gemini"

key = os.environ["GEMINI_API_KEY"].strip()
key = os.environ["GEMINI_API_KEY"].strip()
assert (key.startswith("AIza") or key.startswith("AQ.")) and len(key) > 30, f"Nieprawidłowy format klucza (długość={len(key)})."
print("OK — klucz Google ustawiony. Długość:", len(key))
print("OK — klucz Google ustawiony. Długość:", len(key))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from __future__ import annotations

import json
import os
import re
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import requests
import sempy.fabric as fabric
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# --- 1. Konfiguracja ---
SOURCE_WORKSPACE_ID = "4f1d3bba-4b2a-4cd9-9fca-c8c86274c8f9"
SEMANTIC_MODEL_NAME = "sm_analytics_core"
SEMANTIC_MODEL_ID = "083ac8bd-94e2-4bd4-8c7f-0e65a9af46ee"
AUDIT_TABLE_NAME = "agent_audit_log"

GEMINI_BASE_URL = "https://generativelanguage.googleapis.com/v1beta/models"
PRIMARY_MODEL = "gemini-3.8-flash"
FALLBACK_MODEL = "gemini-3.5-flash-lite"

resolved_model_id = fabric.resolve_item_id(
    item=SEMANTIC_MODEL_NAME,
    item_type="SemanticModel",
    workspace=SOURCE_WORKSPACE_ID,
)
assert resolved_model_id == SEMANTIC_MODEL_ID, f"Niezgodność ID: {resolved_model_id}"
PROVIDER = os.environ.get("AGENT_PROVIDER", "gemini")
if PROVIDER == "gemini" and not os.environ.get("GEMINI_API_KEY", "").strip():
    PROVIDER = "mock"
print(f"Config OK | Model={resolved_model_id} | Provider={PROVIDER}")

# --- 2. Read-only Guardrail ---
BLOCKED_DAX_PATTERNS = [
    r"\bDELETE\b", r"\bDROP\b", r"\bALTER\b", r"\bCREATE\b",
    r"\bINSERT\b", r"\bUPDATE\b", r"\bMERGE\b", r"\bTRUNCATE\b",
    r"\bREFRESH\b", r"\bPROCESS\b", r"\bTMSL\b", r"\bXMLA\b",
    r"\bINFO\s*\.", r"\$SYSTEM\b", r"\bDBSCHEMA_", r"\bDISCOVER_",
]


def _strip_dax_comments_and_strings(dax: str) -> str:
    no_strings = re.sub(r'"(?:""|[^"])*"', '""', dax)
    no_block = re.sub(r"/\*.*?\*/", " ", no_strings, flags=re.DOTALL)
    return re.sub(r"(?:--|//).*$", " ", no_block, flags=re.MULTILINE)


def validate_dax(dax_query: str) -> dict[str, Any]:
    if not isinstance(dax_query, str) or not dax_query.strip():
        return {"valid": False, "reason": "Puste zapytanie DAX.", "sanitized_dax": ""}
    raw = re.sub(r"^```(?:dax)?\s*", "", dax_query.strip(), flags=re.IGNORECASE)
    raw = re.sub(r"\s*```$", "", raw).strip()
    cleaned = _strip_dax_comments_and_strings(raw)
    upper = cleaned.upper().strip()

    if ";" in cleaned:
        return {"valid": False, "reason": "Niedozwolony średnik ';'.", "sanitized_dax": ""}
    if not (upper.startswith("EVALUATE") or upper.startswith("DEFINE")):
        return {"valid": False, "reason": "Wymagany prefix EVALUATE lub DEFINE.", "sanitized_dax": ""}
    if not re.search(r"\bEVALUATE\b", upper):
        return {"valid": False, "reason": "Brak słowa kluczowego EVALUATE.", "sanitized_dax": ""}
    for pattern in BLOCKED_DAX_PATTERNS:
        if re.search(pattern, upper):
            return {"valid": False, "reason": f"Zablokowany wzorzec: {pattern}", "sanitized_dax": ""}
    return {"valid": True, "reason": "OK", "sanitized_dax": raw}


# --- 3. Narzędzia (get_schema, execute_dax, log_audit) ---
_SCHEMA_CACHE: str | None = None


def _clean_cols(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out.columns = [re.sub(r"^\[|\]$", "", str(c).strip()) for c in out.columns]
    return out


def get_schema(force_refresh: bool = False) -> str:
    global _SCHEMA_CACHE
    if _SCHEMA_CACHE is not None and not force_refresh:
        return _SCHEMA_CACHE

    df_tables = _clean_cols(fabric.evaluate_dax(workspace=SOURCE_WORKSPACE_ID, dataset=SEMANTIC_MODEL_ID, dax_string="EVALUATE INFO.VIEW.TABLES()"))
    df_cols = _clean_cols(fabric.evaluate_dax(workspace=SOURCE_WORKSPACE_ID, dataset=SEMANTIC_MODEL_ID, dax_string="EVALUATE INFO.VIEW.COLUMNS()"))
    df_measures = _clean_cols(fabric.evaluate_dax(workspace=SOURCE_WORKSPACE_ID, dataset=SEMANTIC_MODEL_ID, dax_string="EVALUATE INFO.VIEW.MEASURES()"))

    lines = [f"Semantic Model: {SEMANTIC_MODEL_NAME}", "", "TABLES & VISIBLE COLUMNS:"]
    for _, row in df_tables.sort_values("Name").iterrows():
        tname = str(row["Name"])
        if tname.startswith(("LocalDateTable_", "DateTableTemplate_")):
            continue
        tcols = df_cols[(df_cols["Table"] == tname) & (~df_cols["IsHidden"].fillna(False).astype(bool))]
        col_names = [str(c) for c in tcols["Name"].tolist() if not str(c).startswith("RowNumber-")]
        tag = " (hidden)" if bool(row.get("IsHidden", False)) else ""
        lines.append(f"- '{tname}'{tag}: {', '.join(col_names) if col_names else '(measures/empty)'}")

    lines += ["", "MEASURES:"]
    for _, row in df_measures.sort_values(["Table", "Name"]).iterrows():
        if bool(row.get("IsHidden", False)):
            continue
        desc = str(row.get("Description", "") or "").strip()
        fmt = str(row.get("FormatString", "") or "").strip()
        extra = " | ".join(x for x in [f"fmt={fmt}" if fmt else "", desc] if x)
        lines.append(f"- {row['Table']}[{row['Name']}]" + (f" ({extra})" if extra else ""))

    lines += ["", 'DAX NOTES: Use ROW("Label", [Measure]) for KPIs, SUMMARIZECOLUMNS(\'t\'[col], "Label", [Measure]) for breakdowns.']
    _SCHEMA_CACHE = "\n".join(lines)
    return _SCHEMA_CACHE


def execute_dax(dax_query: str, max_rows: int = 20) -> dict[str, Any]:
    check = validate_dax(dax_query)
    if not check["valid"]:
        return {"ok": False, "blocked": True, "error": check["reason"], "dax": dax_query, "row_count": 0, "rows": [], "latency_ms": 0}
    sanitized = check["sanitized_dax"]
    t0 = time.perf_counter()
    try:
        df = fabric.evaluate_dax(workspace=SOURCE_WORKSPACE_ID, dataset=SEMANTIC_MODEL_ID, dax_string=sanitized)
        df_clean = _clean_cols(pd.DataFrame(df))
        rows = json.loads(df_clean.head(max_rows).to_json(orient="records", date_format="iso"))
        return {
            "ok": True, "blocked": False, "error": "", "dax": sanitized,
            "row_count": int(len(df_clean)), "truncated": len(df_clean) > max_rows,
            "rows": rows, "latency_ms": int((time.perf_counter() - t0) * 1000),
        }
    except Exception as exc:
        return {
            "ok": False, "blocked": False, "error": str(exc)[:1000], "dax": sanitized,
            "row_count": 0, "rows": [], "latency_ms": int((time.perf_counter() - t0) * 1000),
        }


AUDIT_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("run_ts_utc", TimestampType(), False),
    StructField("question", StringType(), False),
    StructField("provider", StringType(), False),
    StructField("model", StringType(), False),
    StructField("generated_dax", StringType(), True),
    StructField("dax_valid", BooleanType(), True),
    StructField("status", StringType(), False),
    StructField("error_message", StringType(), True),
    StructField("row_count", IntegerType(), True),
    StructField("result_preview", StringType(), True),
    StructField("final_answer", StringType(), True),
    StructField("latency_ms", IntegerType(), False),
    StructField("tool_calls_count", IntegerType(), False),
    StructField("prompt_tokens", IntegerType(), False),
    StructField("completion_tokens", IntegerType(), False),
    StructField("total_tokens", IntegerType(), False),
])


def log_audit(record: dict[str, Any], table_name: str = AUDIT_TABLE_NAME) -> None:
    row = (
        str(record.get("run_id") or uuid.uuid4()),
        record.get("run_ts_utc") or datetime.now(timezone.utc),
        str(record.get("question", "")),
        str(record.get("provider", "")),
        str(record.get("model", "")),
        record.get("generated_dax"),
        record.get("dax_valid"),
        str(record.get("status", "error")),
        (record.get("error_message") or "")[:2000],
        int(record.get("row_count") or 0),
        (record.get("result_preview") or "")[:4000],
        (record.get("final_answer") or "")[:4000],
        int(record.get("latency_ms") or 0),
        int(record.get("tool_calls_count") or 0),
        int(record.get("prompt_tokens") or 0),
        int(record.get("completion_tokens") or 0),
        int(record.get("total_tokens") or 0),
    )
    spark.createDataFrame([row], schema=AUDIT_SCHEMA).write.format("delta").mode("append").saveAsTable(table_name)


# --- 4. Klient Gemini REST + Pętla Agentowa ---
GEMINI_TOOLS = [{
    "functionDeclarations": [
        {"name": "get_schema", "description": "Returns tables, visible columns, and measures of sm_analytics_core.", "parameters": {"type": "OBJECT", "properties": {}}},
        {"name": "validate_dax", "description": "Checks read-only governance rules for a DAX query.", "parameters": {"type": "OBJECT", "properties": {"dax_query": {"type": "STRING"}}, "required": ["dax_query"]}},
        {"name": "execute_dax", "description": "Validates and executes a read-only DAX query against sm_analytics_core.", "parameters": {"type": "OBJECT", "properties": {"dax_query": {"type": "STRING"}}, "required": ["dax_query"]}},
    ]
}]

SYSTEM_PROMPT = (
    "You are a governed Text-to-DAX BI analyst for Microsoft Fabric semantic model 'sm_analytics_core'. "
    "1) Always call get_schema() first. "
    "2) Generate ONLY read-only DAX starting with EVALUATE (or DEFINE ... EVALUATE). "
    "3) Execute via execute_dax() and never fabricate numbers. "
    "4) On error, fix DAX and retry once. "
    "5) Reply concisely in the user's language with exact numbers."
)


def call_gemini_generate(contents: list[dict[str, Any]], model: str = PRIMARY_MODEL, max_retries: int = 4) -> dict[str, Any]:
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    headers = {"x-goog-api-key": api_key, "Content-Type": "application/json"}
    models_to_try = [model] + ([FALLBACK_MODEL] if model != FALLBACK_MODEL else [])
    last_error = ""
    for current_model in models_to_try:
        url = f"{GEMINI_BASE_URL}/{current_model}:generateContent"
        payload = {"systemInstruction": {"parts": [{"text": SYSTEM_PROMPT}]}, "contents": contents, "tools": GEMINI_TOOLS}
        for attempt in range(max_retries):
            resp = requests.post(url, headers=headers, json=payload, timeout=60)
            if resp.status_code == 200:
                data = resp.json()
                data["_used_model"] = current_model
                return data
            last_error = f"HTTP {resp.status_code} ({current_model}): {resp.text[:600]}"
            if resp.status_code == 429:
                wait_s = float(resp.headers.get("Retry-After") or min(2 ** attempt * 3.0, 30.0))
                print(f"[Gemini 429] {current_model} retry in {wait_s:.1f}s")
                time.sleep(wait_s)
                continue
            if resp.status_code >= 500:
                time.sleep(min(2 ** attempt * 2.0, 15.0))
                continue
            break
    raise RuntimeError(f"Gemini API failed: {last_error}")


def _run_tool(name: str, args: dict[str, Any]) -> tuple[dict[str, Any], str | None]:
    if name == "get_schema":
        return {"schema": get_schema()}, None
    if name == "validate_dax":
        q = str(args.get("dax_query", ""))
        return validate_dax(q), q
    if name == "execute_dax":
        q = str(args.get("dax_query", ""))
        return execute_dax(q), q
    return {"error": f"Unknown tool: {name}"}, None


def run_agent(question: str, provider: str = PROVIDER, model: str = PRIMARY_MODEL, max_steps: int = 5, log_to_delta: bool = True, verbose: bool = True) -> dict[str, Any]:
    t_start = time.perf_counter()
    res: dict[str, Any] = {
        "run_id": str(uuid.uuid4()), "run_ts_utc": datetime.now(timezone.utc), "question": question,
        "provider": provider, "model": "mock-dax-v1" if provider == "mock" else model,
        "generated_dax": None, "dax_valid": None, "status": "error", "error_message": "",
        "row_count": 0, "result_preview": "", "final_answer": "", "latency_ms": 0,
        "tool_calls_count": 0, "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0,
    }
    try:
        if provider == "mock":
            mock_dax = 'EVALUATE ROW("Sales", [Sales])'
            er = execute_dax(mock_dax)
            res.update({
                "generated_dax": mock_dax, "dax_valid": not er["blocked"], "tool_calls_count": 1,
                "row_count": er["row_count"], "result_preview": json.dumps(er["rows"], ensure_ascii=False),
                "status": "success" if er["ok"] else "error", "error_message": er["error"],
                "final_answer": f"[MOCK] Wynik: {json.dumps(er['rows'], ensure_ascii=False)}",
            })
        else:
            contents: list[dict[str, Any]] = [{"role": "user", "parts": [{"text": question}]}]
            last_exec_ok, finished = False, False
            for step in range(max_steps):
                resp = call_gemini_generate(contents=contents, model=model)
                res["model"] = resp.get("_used_model", model)
                u = resp.get("usageMetadata") or {}
                res["prompt_tokens"] += int(u.get("promptTokenCount") or 0)
                res["completion_tokens"] += int(u.get("candidatesTokenCount") or 0)
                res["total_tokens"] += int(u.get("totalTokenCount") or 0)

                model_content = resp["candidates"][0].get("content") or {"role": "model", "parts": []}
                parts = model_content.get("parts") or []
                fn_calls = [p["functionCall"] for p in parts if "functionCall" in p]
                if not fn_calls:
                    res["final_answer"] = "\n".join(p["text"] for p in parts if "text" in p and not p.get("thought", False)).strip()
                    res["status"] = "success" if last_exec_ok or not res["generated_dax"] else "error"
                    finished = True
                    break

                contents.append(model_content)
                resp_parts = []
                for fc in fn_calls:
                    res["tool_calls_count"] += 1
                    fn_name, fn_args = fc["name"], fc.get("args") or {}
                    if verbose:
                        print(f"[Step {step+1}] {fn_name}({fn_args})")
                    tool_out, dax_used = _run_tool(fn_name, fn_args)
                    if fn_name in ("validate_dax", "execute_dax") and dax_used is not None:
                        res["generated_dax"] = dax_used
                        res["dax_valid"] = bool(tool_out.get("valid", True)) if fn_name == "validate_dax" else not bool(tool_out.get("blocked", False))
                    if fn_name == "execute_dax":
                        res["row_count"] = int(tool_out.get("row_count") or 0)
                        res["result_preview"] = json.dumps(tool_out.get("rows", []), ensure_ascii=False)
                        last_exec_ok = bool(tool_out.get("ok", False))
                        if not last_exec_ok:
                            res["error_message"] = str(tool_out.get("error", ""))
                    safe_out = tool_out if len(json.dumps(tool_out, ensure_ascii=False)) <= 16000 else {"truncated": True, "summary": json.dumps(tool_out, ensure_ascii=False)[:16000]}
                    fr: dict[str, Any] = {"name": fn_name, "response": {"result": safe_out}}
                    if fc.get("id"):
                        fr["id"] = fc["id"]
                    resp_parts.append({"functionResponse": fr})
                contents.append({"role": "user", "parts": resp_parts})
            if not finished:
                res["status"] = "max_steps"
                res["error_message"] = f"Przekroczono limit {max_steps} kroków."
                res["final_answer"] = res["error_message"]
    except Exception as exc:
        res["status"] = "error"
        res["error_message"] = str(exc)[:2000]
        res["final_answer"] = f"Błąd agenta: {exc}"

    res["latency_ms"] = int((time.perf_counter() - t_start) * 1000)
    if log_to_delta:
        log_audit(res)
    return res


# --- 5. Smoke test ---
assert validate_dax('EVALUATE ROW("Sales", [Sales])')["valid"] is True
assert validate_dax("DROP TABLE vsales")["valid"] is False
assert validate_dax("EVALUATE INFO.VIEW.TABLES()")["valid"] is False
assert validate_dax('EVALUATE ROW("X", 1); DROP TABLE vsales')["valid"] is False
print("Guardrails OK.")

schema_txt = get_schema()
print(f"Schema chars: {len(schema_txt)} (~{len(schema_txt)//4} tokens)")
print(schema_txt[:1500])

mock_res = run_agent("Ile wynosi Sales?", provider="mock", log_to_delta=True)
print("\nMOCK:", mock_res["status"], mock_res["result_preview"], f"{mock_res['latency_ms']} ms")

if PROVIDER == "gemini":
    live_res = run_agent("Jaka jest łączna sprzedaż (Sales) i marża (Margin)?", provider="gemini", log_to_delta=True)
    print("\nLIVE status:", live_res["status"], "| model:", live_res["model"])
    print("LIVE DAX:", live_res["generated_dax"])
    print("LIVE tokens:", live_res["total_tokens"], "| latency:", live_res["latency_ms"], "ms")
    print("LIVE answer:", live_res["final_answer"])

display(spark.table(AUDIT_TABLE_NAME).orderBy("run_ts_utc", ascending=False).limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Przełącz na szybki gemini-3.5-flash-lite + obsługa timeoutu z fallbackiem
PRIMARY_MODEL = "gemini-3.5-flash-lite"
FALLBACK_MODEL = "gemini-3.8-flash"

def call_gemini_generate(contents: list[dict[str, Any]], model: str = PRIMARY_MODEL, max_retries: int = 3) -> dict[str, Any]:
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    headers = {"x-goog-api-key": api_key, "Content-Type": "application/json"}
    models_to_try = [model] + ([FALLBACK_MODEL] if model != FALLBACK_MODEL else [])
    last_error = ""
    for current_model in models_to_try:
        url = f"{GEMINI_BASE_URL}/{current_model}:generateContent"
        payload = {
            "systemInstruction": {"parts": [{"text": SYSTEM_PROMPT}]},
            "contents": contents,
            "tools": GEMINI_TOOLS,
            "generationConfig": {"thinkingConfig": {"thinkingLevel": "LOW"}},
        }
        for attempt in range(max_retries):
            try:
                resp = requests.post(url, headers=headers, json=payload, timeout=(10, 35))
            except requests.RequestException as exc:
                last_error = f"Network/Timeout ({current_model}): {exc}"
                print(f"[Timeout/Net] {current_model} attempt {attempt+1}/{max_retries} — próbuję dalej")
                break  # od razu przejdź do fallback modelu
            if resp.status_code == 200:
                data = resp.json()
                data["_used_model"] = current_model
                return data
            last_error = f"HTTP {resp.status_code} ({current_model}): {resp.text[:500]}"
            if resp.status_code == 429:
                wait_s = float(resp.headers.get("Retry-After") or min(2 ** attempt * 3.0, 20.0))
                print(f"[Gemini 429] {current_model} retry in {wait_s:.1f}s")
                time.sleep(wait_s)
                continue
            if resp.status_code >= 500:
                time.sleep(min(2 ** attempt * 2.0, 10.0))
                continue
            break
    raise RuntimeError(f"Gemini API failed: {last_error}")

live_res = run_agent("Jaka jest łączna sprzedaż (Sales) i marża (Margin)?", provider="gemini", model=PRIMARY_MODEL, log_to_delta=True)
print("LIVE status:", live_res["status"], "| model:", live_res["model"])
print("LIVE DAX:", live_res["generated_dax"])
print("LIVE tokens:", live_res["total_tokens"], "| latency:", live_res["latency_ms"], "ms")
print("LIVE answer:", live_res["final_answer"])
if live_res["error_message"]:
    print("LIVE error:", live_res["error_message"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
