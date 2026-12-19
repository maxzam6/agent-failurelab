import { StrictMode, useEffect, useState, type FormEvent } from "react";
import { createRoot } from "react-dom/client";
import "./style.css";

type Status = "PENDING" | "RUNNING" | "COMPLETE" | "BLOCKED" | "FAILED" | "VERIFIED";
type Lab = {
  scenario?: "CANARY_R1" | "ROLLBACK_R3";
  status: string;
  reason?: string;
  usage?: { requests: number; input_tokens: number; output_tokens: number };
  proposal?: { task_id: string; proposal_id: string; expires_at: string };
};
type Activity = { id: string; at: string; kind: string; actor?: string; detail: Record<string, unknown> };
type Task = { task_id: string; agent: string; phase: string; status: Status; updated_at: string;
  timeline: { phase: string; status: Status }[]; activity?: Activity[];
  approval?: { proposal_id: string; status: string; expires_at: string } | null };
type Proposal = {
  binding: { proposal_id: string; version: string };
  status: string; expires_at: string;
  authoritative_operation: { operation: string; action_id: string; actual_risk: string;
    contract_id: string; contract_version: string; target: Record<string, unknown>;
    expected_effects: unknown; side_effects: unknown; operation_fingerprint: string };
  proposal: { preparation: unknown; capture_binding: unknown };
};
const stamp = (value: string) => new Date(value).toLocaleString();
const human = (value: string) => value.toLowerCase().replaceAll("_", " ");
function Badge({ value }: { value: string }) {
  return <span className={"badge " + value.toLowerCase()}>{value.replaceAll("_", " ")}</span>;
}
function Data({ value }: { value: unknown }) {
  return <pre>{JSON.stringify(value, null, 2)}</pre>;
}
async function api<T>(path: string, token: string, body?: object, signal?: AbortSignal): Promise<T> {
  const response = await fetch(path, {
    signal,
    cache: "no-store",
    headers: { Authorization: "Bearer " + token, ...(body ? { "Content-Type": "application/json" } : {}) },
    ...(body && { method: "POST", body: JSON.stringify(body) }),
  });
  if (!response.ok) {
    const payload = await response.json().catch(() => ({}));
    throw new Error(typeof payload.detail === "string" ? payload.detail : "Host returned HTTP " + response.status);
  }
  return response.json();
}

function App() {
  const [token, setToken] = useState("");
  const [lab, setLab] = useState<Lab>();
  const [tasks, setTasks] = useState<Task[]>([]);
  const [selected, setSelected] = useState("");
  const [task, setTask] = useState<Task>();
  const [proposal, setProposal] = useState<Proposal>();
  const [reason, setReason] = useState("");
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState(false);
  const [refresh, setRefresh] = useState(0);

  useEffect(() => {
    if (!token) return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    const request = <T,>(path: string) => api<T>(path, token, undefined, controller.signal);
    async function poll() {
      try {
        const [list, session] = await Promise.all([
          request<Task[]>("/dashboard/tasks"),
          request<Lab>("/dashboard/lab"),
        ]);
        if (controller.signal.aborted) return;
        setLab(session);
        setTasks(list);
        const id = selected || list[0]?.task_id;
        if (id && !selected) { setSelected(id); return; }
        if (id) {
          const current = await request<Task>("/dashboard/tasks/" + id);
          if (controller.signal.aborted) return;
          setTask(current);
          if (current.approval) {
            try {
              const detail = await request<Proposal>("/tasks/" + id + "/repair-proposals/" + current.approval.proposal_id);
              if (!controller.signal.aborted) setProposal(detail);
            } catch (err) {
              if (controller.signal.aborted) return;
              setProposal(undefined);
              throw err;
            }
          } else setProposal(undefined);
        } else { setTask(undefined); setProposal(undefined); }
        if (!controller.signal.aborted) setError("");
      } catch (err) {
        if (!controller.signal.aborted) {
          setError((err as Error).message);
          setProposal(undefined);
        }
      } finally {
        if (!controller.signal.aborted) timer = setTimeout(poll, 2500);
      }
    }
    void poll();
    return () => { controller.abort(); clearTimeout(timer); };
  }, [token, selected, refresh]);

  function connect(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const field = event.currentTarget.elements.namedItem("credential") as HTMLInputElement;
    setToken(field.value.trim());
    field.value = "";
  }
  function disconnect() {
    setToken(""); setTasks([]); setTask(undefined); setSelected("");
    setError(""); setProposal(undefined); setReason(""); setNotice(""); setLab(undefined);
  }
  async function startRun() {
    if (!lab?.scenario || busy) return;
    setBusy(true);
    setNotice("");
    try {
      setLab(await api<Lab>("/dashboard/lab/start", token, { scenario: lab.scenario }));
    } catch (err) {
      setNotice((err as Error).message);
    } finally {
      setBusy(false);
      setRefresh(value => value + 1);
    }
  }

  async function decide(action: "APPROVED" | "REJECTED" | "revoke") {
    if (!task || !proposal || !reason.trim() || busy) return;
    setBusy(true);
    try {
      const path = "/tasks/" + task.task_id + "/repair-proposals/" + proposal.binding.proposal_id;
      const result = await api<{ outcome: string; reason: string; grant_id?: string }>(
        path + (action === "revoke" ? "/revoke" : "/decision"), token,
        action === "revoke" ? { reason: reason.trim() } :
          { version: proposal.binding.version, decision: action, reason: reason.trim() },
      );
      setNotice([result.outcome, result.reason, result.grant_id && "Grant " + result.grant_id].filter(Boolean).join(" · "));
      if (action === "APPROVED" && result.reason === "HUMAN_APPROVED" && result.grant_id &&
          lab?.proposal?.proposal_id === proposal.binding.proposal_id && lab.proposal.task_id === task.task_id) {
        try {
          setLab(await api<Lab>("/dashboard/lab/continue", token, { grant_id: result.grant_id }));
          setNotice("Proposal approved. Follow execution in the timeline.");
        } catch (err) {
          setNotice("Approved · check execution status before taking further action. " + (err as Error).message);
        }
      }
      setReason("");
    } catch (err) {
      setNotice((err as Error).message);
    } finally {
      setBusy(false);
      setRefresh(value => value + 1);
    }
  }
  const current = task?.task_id === selected ? task : undefined;
  const awaiting = current?.approval?.status === "PENDING";
  const proposalMatches = !!proposal && current?.approval?.proposal_id === proposal.binding.proposal_id;
  const canDecide = proposalMatches && awaiting && (proposal?.status === "PENDING" || proposal?.status === "PREPARED") && Date.parse(proposal.expires_at) > Date.now();

  return <main>
    <header><div><p className="brand">FailureLab</p><h1>Operations dashboard</h1></div>
      {token && <button className="secondary" onClick={disconnect}>Disconnect</button>}</header>
    {!token ? <section className="panel"><h2>Connect to the local Host</h2>
      <form onSubmit={connect} className="flex flex-wrap gap-3 mt-4">
        <input name="credential" aria-label="Operator Bearer token" type="password" autoComplete="off" required placeholder="Operator Bearer token" />
        <button>Connect</button>
      </form></section> : <>
      {error && <p className="alert" role="alert">{error}</p>}
      <section className="panel" aria-labelledby="lab">
        <div className="section-head">
          <h2 id="lab">Run a real-model test</h2>
          {lab && <Badge value={lab.status} />}
        </div>
        {lab?.scenario ? <>
          <p className="muted">{lab.scenario === "CANARY_R1" ? "R1 · Restore Canary collection" : "R3 · Version Regression rollback"}</p>
          {lab.usage && <p className="muted" aria-live="polite">
            {lab.usage.requests} model calls · {lab.usage.input_tokens.toLocaleString()} input tokens · {lab.usage.output_tokens.toLocaleString()} output tokens
          </p>}
          {lab.status === "READY" && <button className="mt-3" disabled={busy} onClick={() => void startRun()}>Start real model</button>}
          {lab.status === "AWAITING_APPROVAL" && lab.proposal && <button className="mt-3" onClick={() => {
            setSelected(lab.proposal!.task_id); setReason(""); setNotice("");
          }}>Review R3 proposal</button>}
          {lab.reason && <p className="alert">{lab.reason.includes(" ") ? lab.reason : human(lab.reason)}</p>}
        </> : <p className="muted">Connect to a local acceptance Host with a fresh Sandbox to enable live runs.</p>}
        {notice && <p role="status" className="notice">{notice}</p>}
      </section>
      <section className="panel" aria-labelledby="overview"><div className="section-head">
        <h2 id="overview">Task overview</h2>
        <select aria-label="Task" value={selected} onChange={event => {
          setSelected(event.target.value); setTask(undefined); setProposal(undefined); setReason(""); setNotice("");
        }}>
          {!tasks.length && <option value="">No scoped tasks</option>}
          {tasks.map(item => <option key={item.task_id} value={item.task_id}>{item.task_id}</option>)}
        </select>
      </div>
      {current ? <dl className="overview">
        <div><dt>Task ID</dt><dd className="mono">{current.task_id}</dd></div>
        <div><dt>Agent</dt><dd>{current.agent}</dd></div>
        <div><dt>Phase</dt><dd>{current.phase}</dd></div>
        <div><dt>Status</dt><dd><Badge value={current.status} /></dd></div>
        <div><dt>Updated</dt><dd>{stamp(current.updated_at)}</dd></div>
      </dl> : <p className="muted">Select a task visible to this operator.</p>}</section>
      {current && <>
        <section className="panel"><h2>Execution timeline</h2><ol className="timeline">
          {current.timeline.map(item => <li key={item.phase}><span>{item.phase}</span><Badge value={item.status} /></li>)}
        </ol></section>
        <div className="lower">
          <section className="panel"><h2>Activity &amp; errors</h2>
            {!current.activity?.length && <p className="muted">No persisted activity.</p>}
            <ol className="activity">{current.activity?.map(entry => <li key={entry.id}>
              <div><strong>{human(entry.kind)}</strong><time dateTime={entry.at}>{stamp(entry.at)}</time></div>
              <p className="muted mono">{[entry.actor, entry.id].filter(Boolean).join(" · ")}</p>
              {Object.values(entry.detail).some(value => value != null) && <Data value={entry.detail} />}
            </li>)}</ol>
          </section>
          <section className="panel approval"><h2>Human approval center</h2>
            {!current.approval && <p className="muted">No human approval proposal for this task.</p>}
            {current.approval && <>
              <p role={awaiting ? "alert" : undefined} className={awaiting ? "alert" : "muted"}>
                {awaiting ? "Operator decision required" : current.approval.status} · expires {stamp(current.approval.expires_at)}
              </p>
              {proposal && proposalMatches && <>
                <dl className="details">
                  <div><dt>Operation</dt><dd>{proposal.authoritative_operation.operation}</dd></div>
                  <div><dt>Action</dt><dd>{proposal.authoritative_operation.action_id}</dd></div>
                  <div><dt>Risk</dt><dd><Badge value={proposal.authoritative_operation.actual_risk} /></dd></div>
                  <div><dt>EffectContract</dt><dd>{proposal.authoritative_operation.contract_id} · {proposal.authoritative_operation.contract_version}</dd></div>
                </dl>
                <details open><summary>Target and effects</summary><Data value={{
                  target: proposal.authoritative_operation.target, expected_effects: proposal.authoritative_operation.expected_effects,
                  side_effects: proposal.authoritative_operation.side_effects,
                }} /></details>
                <details><summary>Evidence and blockers</summary><Data value={proposal.proposal} /></details>
                {(canDecide || current.approval.status === "APPROVED") && <>
                  <label htmlFor="reason">Decision reason</label>
                  <textarea id="reason" value={reason} onChange={event => setReason(event.target.value)} />
                  <div className="flex flex-wrap gap-2">
                    {canDecide && <>
                      <button disabled={busy || !reason.trim()} onClick={() => void decide("APPROVED")}>Approve</button>
                      <button className="secondary" disabled={busy || !reason.trim()} onClick={() => void decide("REJECTED")}>Reject</button>
                    </>}
                    {current.approval.status === "APPROVED" && <button className="secondary" disabled={busy || !reason.trim()} onClick={() => void decide("revoke")}>Revoke</button>}
                  </div>
                </>}
              </>}
            </>}
          </section>
        </div>
      </>}
    </>}
  </main>;
}

createRoot(document.getElementById("root")!).render(<StrictMode><App /></StrictMode>);
