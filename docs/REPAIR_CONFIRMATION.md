# Repair Prepare confirmation contract

`prepare_repair()` runs deterministic evidence and authority checks through
read-only snapshots. The default host path may append one confirmation Batch
only when every hard blocker has passed and at least one pending Finding remains.
A BLOCKED or PREPARED response performs no confirmation audit writes. Use
`publish_confirmation=False` for an entirely read-only assessment. An eligible
read-only assessment returns CONFIRMATION_REQUIRED without a published Batch.
Confirmation submission is the explicit write boundary. Inspection and
revalidation use read-only snapshots, including when the confirmed Ledger has
advanced.

A Batch identity binds the Task, Action, Investigation Execution, report,
operation fingerprint and exact source digest. Repeated eligible Prepare on
the same source returns the same Batch. A changed source makes the old Batch
unusable. Publishing a Batch never grants Repair execution or invokes approval.

## RESOLVED evidence

A RESOLVED disposition needs a registered deterministic proof for the exact
Finding. The current Consumer rollback rule supports the record-level question
`Does the scoped Broker record pass schema validation and parse in v1 but not v2?`
with the partial Finding text
`Schema validation passed for the scoped record; parser comparison is pending.`.
The original Finding must cite the trusted Schema verification. Submit that
verification and the matching Parser comparison, with the original Broker
record optional in the attestation refs. Both analyses are recomputed from the
same trusted stored record, for this Task, Execution and operation. A successful
transaction writes the verified result text and evidence into a new revision.
On inspection, Runtime recomputes the same proof against the revision and
persisted artifacts, in addition to the full Prepare hard checks.

An arbitrary OPEN/HYPOTHESIS question, blank or broader Finding text, an
unrelated observation, or a status-only edit cannot serve as this proof.
A permitted residual risk disposition keeps the original status and evidence
history. A required RESOLVED disposition must have a registered proof, and
cannot be replaced by an acknowledgment. The LLM supplies explanations, while
the Runtime decides eligibility from evidence and deterministic checks.

The confirmation read budget and action scope are unchanged. Its alert tool is
the Sandbox Registry's `list_active_alerts`. Diagnostic reads remain separate
from decisive rollback evidence, including when retained with an attestation.
R3 remains subject to human approval and Prepare returns NOT_GRANTED.
