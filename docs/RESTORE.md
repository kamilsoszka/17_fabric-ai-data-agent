# Restore & Rebuild Guide

## Rebuild Workspace from GitHub
1. Create a new Microsoft Fabric workspace named `17_fabric-ai-data-agent`.
2. Go to **Workspace settings → Git integration → GitHub** and connect `kamilsoszka/17_fabric-ai-data-agent` (branch: `main`).
3. Click **Sync** to import all Fabric items:
   - `lh_ai_agent` (Lakehouse)
   - `nb_01_agent_core`, `nb_02_eval_golden_qa`, `nb_03_report_builder` (Notebooks)
   - `sm_ai_agent_monitor` (SemanticModel)
   - `rp_ai_agent_monitor` (Report)
4. Verify source semantic model ID (`sm_analytics_core`) or update `SOURCE_WORKSPACE_ID` / `SEMANTIC_MODEL_ID` in `nb_01_agent_core` and `nb_02_eval_golden_qa`.
5. Run `nb_01_agent_core` once (`mock` or live `gemini`) to initialize Delta table `agent_audit_log`.
6. Run `nb_02_eval_golden_qa` to populate Delta table `agent_eval_results`.
7. If workspace/model IDs changed after restore, rebind `sm_ai_agent_monitor` to the new `lh_ai_agent`, update `WORKSPACE_ID` and `SEMANTIC_MODEL_ID` in `nb_03_report_builder`, and run it to recreate TMDL measures and `rp_ai_agent_monitor`.

## Rollback
- All notebooks, TMDL definitions, and PBIR JSON files are versioned in Git (`main`).
- Roll back changes by reverting the commit on GitHub and clicking **Update all** in Fabric **Source control**.
- Delta tables (`agent_audit_log`, `agent_eval_results`) support point-in-time recovery via `RESTORE TABLE ... TO VERSION AS OF <n>`.
