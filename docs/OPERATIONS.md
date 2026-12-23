# Operations Runbook

## Prerequisites
- Microsoft Fabric workspace with read-only access to `sm_analytics_core` (`083ac8bd-94e2-4bd4-8c7f-0e65a9af46ee`, workspace `16_fabric-bi-analytics-pbir`).
- Free Google AI Studio API key (`GEMINI_API_KEY`, format `AQ.` or `AIza`). Never commit API keys to Git.

## Standard Workflow
1. Open `nb_01_agent_core` (default lakehouse: `lh_ai_agent`).
2. Temporarily inject `os.environ["GEMINI_API_KEY"]` in runtime (remove/clear before committing to Git).
3. Run the notebook and confirm new audit entries appear in `lh_ai_agent.agent_audit_log`.
4. To run regression benchmarks, open `nb_02_eval_golden_qa`, temporarily set `GEMINI_API_KEY`, execute, and verify `lh_ai_agent.agent_eval_results`.
5. To add/refresh TMDL KPI measures and rebuild `rp_ai_agent_monitor`, run `nb_03_report_builder` (idempotent — safe to re-run).

## Rate Limits & Fallback Policy
- Primary model: `gemini-3.5-flash-lite` (`thinkingLevel: "LOW"`, fast tool-calling, ~`3.94 s` avg eval latency).
- Fallback model: `gemini-3.8-flash` (used automatically on HTTP `429`, `5xx`, or `ReadTimeout`).
- `SLEEP_BETWEEN_TESTS_S = 2.0` throttles Golden QA runs to stay within free-tier RPM limits.

## Security & Secret Rotation
- Delete/rotate `GEMINI_API_KEY` immediately in Google AI Studio if exposed in logs, tracebacks, or screenshots.
- GitHub Actions CI (`pytest`) scans the repository for `AIza...`, `AQ....`, and `gsk_...` patterns on every push and pull request.
