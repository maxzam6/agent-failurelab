# FailureLab dashboard

The Dashboard connects to the local FastAPI Host. Sign in with the Operator Bearer configured in that Host. The browser holds it in memory until disconnect or reload.

For viewing existing runs, start the Host and run `npm ci` then `npm run dev` in this directory. The proxy defaults to `http://127.0.0.1:18441`. Set `FAILURELAB_HOST` to use another loopback port.

## Real-model runs

Start a dedicated local Host on a newly provisioned PostgreSQL 17.11 Sandbox with the current migrations. Configure the following on the **Host** process.

- `FAILURELAB_DASHBOARD_SCENARIO` selects either `CANARY_R1` or `ROLLBACK_R3`.
- `FAILURELAB_DASHBOARD_RUNS` specifies the artifact directory outside the source tree.
- `DEEPSEEK_API_KEY` supplies the model credential.
- R1 uses an empty database and environment `autonomous-canary-isolated`.
- R3 uses a freshly restored Version Regression database with Consumer v2 at generation 2 and zero Sandbox operations. Configure the reviewed Prepare and execution entry points with `FAILURELAB_DASHBOARD_PREPARE_SCRIPT`, `FAILURELAB_DASHBOARD_EXECUTE_SCRIPT`, and the corresponding `_SHA256` settings.

Once the page shows **READY**, click **Start real model**. A run reserves that Sandbox profile once. For R3, use **Review R3 proposal** and the original **Approve** or **Reject** actions. An approval from this Dashboard continues with the formal Grant, the existing Dispatcher and independent verification. An expired Proposal or uncertain execution requires a new decision outside the run.

The artifact directory holds run traces and worker logs. A fresh database is required for another run.
