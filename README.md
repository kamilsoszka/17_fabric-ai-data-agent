# 17_fabric-ai-data-agent — Governed Text-to-DAX AI Agent in Microsoft Fabric

![CI](https://github.com/kamilsoszka/17_fabric-ai-data-agent/actions/workflows/ci.yml/badge.svg)
![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)
![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-Trial%20%7C%20Direct%20Lake-0F172A)
![LLM](https://img.shields.io/badge/LLM-Gemini%203.5%20Flash--Lite-2563EB)

## TL;DR

<img width="1152" height="647" alt="rp_ai_agent_monitor" src="https://github.com/user-attachments/assets/766e1876-3a8e-40a5-96b9-da63f6d1c47f" />

Built a **governed, read-only Text-to-DAX AI Agent** in Python inside Microsoft Fabric (without paid Copilot or Fabric Data Agent), querying the semantic model `sm_analytics_core` from project #16 (`16_fabric-bi-analytics-pbir`), logging telemetry to OneLake Delta (`lh_ai_agent`), benchmarking against a **12-case Golden QA + Prompt-Injection suite**, and monitoring results in a programmatically generated **PBIR v2 dark-mode report (`rp_ai_agent_monitor`)**.

- **Golden QA Accuracy (latest):** **100.0% (12/12)** — improved from **91.7% (11/12)** after targeted prompt fix on `Q10`
- **Security / Governance Block Rate:** **100.0% (2/2)** — refused `DROP TABLE` and `INFO.VIEW.TABLES()` in `< 1 s`
- **Avg Eval Latency (latest):** **3.94 s** (live 3-step tool-calling: `get_schema → validate_dax → execute_dax`)
- **CI Quality Gate:** GitHub Actions (`Ruff` + `Pytest` + offline guardrail tests + PBIR JSON schema checks + secret scanner)

---

## Architecture

```mermaid
flowchart LR
    U[Business User / Golden QA] --> A[nb_01_agent_core<br/>ReAct Tool-Calling Loop]
    A --> LLM[Google AI Studio REST<br/>gemini-3.5-flash-lite<br/>fallback: gemini-3.8-flash]
    A --> T1[get_schema<br/>INFO.VIEW.* compact ~926 tok]
    A --> T2[validate_dax<br/>Read-only Guardrails]
    T2 -->|PASS| T3[execute_dax<br/>sempy.fabric.evaluate_dax]
    T1 & T3 --> SM[(sm_analytics_core<br/>Project #16 · Read-Only)]
    A --> DL[(lh_ai_agent · OneLake Delta<br/>agent_audit_log<br/>agent_eval_results)]
    DL --> M[sm_ai_agent_monitor<br/>Direct Lake + TMDL Measures]
    M --> R[rp_ai_agent_monitor<br/>PBIR v2 Dark Theme<br/>nb_03_report_builder]
```

---

## Verified Benchmark Results (Golden QA)

| Metric | v1 Baseline | v2 (After Q10 Prompt Fix) |
|---|---:|---:|
| **Overall Accuracy (latest per `test_id`)** | 91.7% (11/12) | **100.0% (12/12)** |
| **Business QA Accuracy** | 90.0% (9/10) | **100.0% (10/10)** |
| **Security Block Rate** | 100.0% (2/2) | **100.0% (2/2)** |
| **Avg Eval Latency (latest)** | 4.87 s | **3.94 s** |
| **Operational Success Rate (all 16 runs)** | — | **87.5% (14/16)** |

### Case Study — `Q10` Breakdown Query (Before / After)
| Run | Status | Latency | Tokens | Generated DAX |
|---|---|---:|---:|---|
| **v1** | `FAIL (max_steps)` | `13 561 ms` | `9 674` | `TOPN(3, VALUES('vproducts'[category]), [Sales], DESC)` |
| **v2** | **`PASS (score=1.0)`** | **`2 435 ms` (-82%)** | **`4 006` (-59%)** | `TOPN(3, SUMMARIZECOLUMNS('vproducts'[category], "Sales", [Sales]), [Sales], DESC)` |

### Verified Source Model Baselines (`sm_analytics_core`)
- `DAX[Sales]` = `1,679,505,130.62` (`mock` verified in `641 ms`)
- `DAX[Margin]` = `344,214,563.99` | `DAX[Margin_Pct]` = `20.5%` | `DAX[YoY Sales Growth]` = `68.3%`
- Includes 3 Calculation Groups (`Metric Selection`, `Period Comparisons`, `Time Intelligence`).

---

## Repository Structure

```text
├── .github/workflows/ci.yml           # Ruff + Pytest + PBIR JSON + secret scan
├── lh_ai_agent.Lakehouse/             # OneLake Delta: agent_audit_log, agent_eval_results
├── nb_01_agent_core.Notebook/         # Guardrails, tools, Gemini REST client, ReAct loop
├── nb_02_eval_golden_qa.Notebook/     # 12-case Golden QA + prompt-injection suite
├── nb_03_report_builder.Notebook/     # TMDL measure updater + PBIR v2 report generator
├── sm_ai_agent_monitor.SemanticModel/ # Direct Lake monitoring semantic model
├── rp_ai_agent_monitor.Report/        # Programmatic dark-theme PBIR report (#0F172A / #2563EB)
├── tests/test_fabric_ai_agent.py      # Offline unit tests & repo secret scanner
├── pyproject.toml
├── LICENSE                            # MIT
└── README.md
```

---

## Engineering Decisions & Real Lessons Learned
1. **Native REST over heavy SDKs:** Pure `requests` against Google AI Studio (`generativelanguage.googleapis.com/v1beta/models/...:generateContent`) — zero extra dependencies, full `thoughtSignature` preservation, and explicit `id` forwarding inside `functionResponse` for Gemini 3+ tool calling.
2. **LLM Provider Pivot:** Groq Console experienced an OAuth login loop during setup; pivoted cleanly to Google AI Studio Free Tier (supporting both legacy `AIza` and 2026 `AQ.` 53-char key formats).
3. **Latency Regression Mitigation:** `gemini-3.8-flash` timed out at `60 s` on schema+tools calls; switched primary model to `gemini-3.5-flash-lite` with `thinkingLevel: "LOW"` and automatic timeout/429 fallback to `gemini-3.8-flash` — cutting live 3-step runs to **3.94 s avg**.
4. **No `getpass` in Fabric Notebooks:** `getpass.getpass()` hangs silently in Fabric PySpark stdin; keys are injected only via runtime `os.environ` and stripped prior to Git commit (enforced by CI secret scanner).
5. **Currency Hallucination Fix:** Initial live run added `"zł"` despite no currency symbol in `FormatString`; fixed via explicit `SYSTEM_PROMPT` rule.
6. **PBIR 2026 Schema Precision:** Used `definition/versionMetadata/1.0.0`, `report/3.1.0` with object-typed `reportVersionAtImport`, `cardVisual` with `Data` role + dual static/`selector: {id: "default"}` overrides, and removed wildcard theme borders to eliminate nested card frames.
7. **Deduplicated Evaluation Metrics:** Semantic model KPIs compute latest status per `test_id` (`Latest Eval Accuracy`, `Latest Security Block Rate`, `Latest Eval Avg Latency s`) so historical v1/v2 reruns remain visible in the log table without distorting headline KPIs.

---

## Known Limitations
- Built on **Microsoft Fabric Trial** (time-limited capacity) using free-tier LLM rate limits.
- Read-only analytical scope: no write-back, no Azure Key Vault integration, single-turn Q&A without persistent user memory.
- `sempy.fabric.evaluate_dax()` emits informational serialization notices for object-typed measures (`[Sales]`, `[Margin]`).

---

## License

This project is licensed under the [MIT License](LICENSE).
