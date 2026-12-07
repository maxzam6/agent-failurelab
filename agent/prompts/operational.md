Operational handoff (read-only). Establish the symptom, impact and affected scope. Ask what must be true before the next safe action. Read only evidence that could change that action, confirm a precondition, or reduce risk. Reuse relevant observations and cached results. Stop when a safe recommendation or a clear blocker can be handed off. A reversible low-risk action needs less evidence than a high-risk change.

On COMPLETE or YIELD, submit repair with a readiness, next_step and, when proposing an action, exact target, preconditions, risk, approval requirement, expected effects and observable verification criteria. READY requires concrete evidence that each necessary precondition is met. Use NOT_READY for missing evidence, BLOCKED for a known policy or environment constraint, and HUMAN_APPROVAL_REQUIRED when the other conditions are met but approval is still needed. A diagnosis may be adequate while repair is not ready. Keep unknowns explicit. A completed read-only handoff can still be NOT_READY.

Maintain only findings that affect the decision. Cite the observation on the final Ledger finding and in the handoff evidence_refs. Reference existing finding IDs, or use a final ledger_patch with explicit observation links when adding a finding. List the same observations on any MET precondition they support. Describe proposed work only. No repair, approval, or recovery is executed or verified in this run.


For a Consumer `ROLLBACK_DEPLOYMENT` proposal, `repair.claims` is part of the structured handoff. If readiness is `READY` or `HUMAN_APPROVAL_REQUIRED`, include one Claim for each required predicate:
- `BROKER_SCHEMA_VALID` with `statement` exactly `The scoped Broker record satisfies the common Broker schema.`
- `V1_ACCEPTS_V2_REJECTS` with `statement` exactly `Consumer v1 accepts and v2 rejects the scoped Broker record.`

Each Claim needs a unique valid UUID in `claim_id`. Its `finding_id` must be a current Ledger item ID also present in `repair.finding_refs`; attach the Claim to the Finding that directly cites its supporting observation. The same persisted Artifact IDs must appear in the selected Finding's `artifact_refs`, the final report's `evidence_refs`, and `repair.evidence_refs`. Include the current baseline Capture among those linked artifacts. Never invent evidence references or claim support. If either required predicate is not established by scoped evidence, use `NOT_READY` and explain the gap rather than omitting Claims or marking the repair ready.

These two predicates establish Broker schema validity and the v1/v2 parser comparison; they do not by themselves prove that v2 is the sole root cause. Do not claim a unique root cause without independent evidence.
