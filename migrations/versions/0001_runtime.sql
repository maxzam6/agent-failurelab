CREATE SCHEMA runtime;
REVOKE ALL ON SCHEMA runtime FROM PUBLIC;

CREATE TABLE runtime.tasks (
	task_id UUID NOT NULL,
	requested_by TEXT NOT NULL,
	objective TEXT NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE DEFAULT clock_timestamp() NOT NULL,
	PRIMARY KEY (task_id)
)

;

CREATE TABLE runtime.plan_versions (
	plan_version_id UUID NOT NULL,
	task_id UUID NOT NULL,
	version_no INTEGER NOT NULL,
	status TEXT DEFAULT 'DRAFT' NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE DEFAULT clock_timestamp() NOT NULL,
	PRIMARY KEY (plan_version_id),
	UNIQUE (task_id, version_no),
	CHECK (version_no > 0),
	CHECK (status IN ('DRAFT','ACTIVE','SUPERSEDED')),
	FOREIGN KEY(task_id) REFERENCES runtime.tasks (task_id) ON DELETE RESTRICT
)

;
CREATE UNIQUE INDEX uq_active_plan ON runtime.plan_versions (task_id) WHERE status = 'ACTIVE';

CREATE TABLE runtime.action_nodes (
	action_node_id UUID NOT NULL,
	plan_version_id UUID NOT NULL,
	action_type TEXT NOT NULL,
	goal TEXT NOT NULL,
	description TEXT NOT NULL,
	required_state JSONB NOT NULL,
	preconditions JSONB NOT NULL,
	declared_effects JSONB NOT NULL,
	current_status_snapshot TEXT DEFAULT 'READY' NOT NULL,
	latest_execution_id UUID,
	snapshot_updated_at TIMESTAMP WITH TIME ZONE,
	status_summary TEXT,
	active_execution_id UUID,
	writer_token UUID,
	lease_expires_at TIMESTAMP WITH TIME ZONE,
	lease_generation INTEGER DEFAULT '0' NOT NULL,
	PRIMARY KEY (action_node_id),
	UNIQUE (plan_version_id, action_node_id),
	CHECK (current_status_snapshot IN ('READY','RUNNING','PAUSED','SUCCEEDED','FAILED','UNKNOWN','BLOCKED')),
	CHECK (lease_generation >= 0),
	CHECK ((active_execution_id IS NULL AND writer_token IS NULL AND lease_expires_at IS NULL) OR (active_execution_id IS NOT NULL AND writer_token IS NOT NULL AND lease_expires_at IS NOT NULL)),
	FOREIGN KEY(plan_version_id) REFERENCES runtime.plan_versions (plan_version_id) ON DELETE RESTRICT
)

;

CREATE TABLE runtime.action_ledgers (
	action_node_id UUID NOT NULL,
	revision INTEGER DEFAULT '0' NOT NULL,
	items JSONB DEFAULT '[]'::jsonb NOT NULL,
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT clock_timestamp() NOT NULL,
	PRIMARY KEY (action_node_id),
	CHECK (revision >= 0),
	CHECK (jsonb_typeof(items) = 'array'),
	FOREIGN KEY(action_node_id) REFERENCES runtime.action_nodes (action_node_id) ON DELETE RESTRICT
)

;

CREATE TABLE runtime.action_node_dependencies (
	plan_version_id UUID NOT NULL,
	action_node_id UUID NOT NULL,
	depends_on_id UUID NOT NULL,
	PRIMARY KEY (plan_version_id, action_node_id, depends_on_id),
	FOREIGN KEY(plan_version_id, action_node_id) REFERENCES runtime.action_nodes (plan_version_id, action_node_id) ON DELETE RESTRICT,
	FOREIGN KEY(plan_version_id, depends_on_id) REFERENCES runtime.action_nodes (plan_version_id, action_node_id) ON DELETE RESTRICT,
	CHECK (action_node_id <> depends_on_id)
)

;
CREATE INDEX ix_dependency_predecessor ON runtime.action_node_dependencies (plan_version_id, depends_on_id);

CREATE TABLE runtime.result_blocks (
	execution_id UUID NOT NULL,
	action_node_id UUID NOT NULL,
	execution_no INTEGER NOT NULL,
	execution_status TEXT DEFAULT 'RUNNING' NOT NULL,
	input_refs JSONB DEFAULT '[]'::jsonb NOT NULL,
	output_refs JSONB DEFAULT '[]'::jsonb NOT NULL,
	observed_effects JSONB DEFAULT '{}'::jsonb NOT NULL,
	started_at TIMESTAMP WITH TIME ZONE DEFAULT clock_timestamp() NOT NULL,
	completed_at TIMESTAMP WITH TIME ZONE,
	end_reason TEXT,
	status_summary TEXT,
	PRIMARY KEY (execution_id),
	UNIQUE (action_node_id, execution_no),
	UNIQUE (action_node_id, execution_id),
	CHECK (execution_no > 0),
	CHECK (execution_status IN ('RUNNING','SUCCEEDED','FAILED','UNKNOWN')),
	CHECK ((completed_at IS NULL AND end_reason IS NULL AND execution_status = 'RUNNING') OR (completed_at IS NOT NULL AND end_reason IS NOT NULL AND end_reason IN ('YIELDED','COMPLETED') AND execution_status <> 'RUNNING')),
	CHECK (completed_at IS NULL OR completed_at >= started_at),
	FOREIGN KEY(action_node_id) REFERENCES runtime.action_nodes (action_node_id) ON DELETE RESTRICT
)

;
CREATE UNIQUE INDEX uq_unfinished_execution ON runtime.result_blocks (action_node_id) WHERE completed_at IS NULL;

CREATE TABLE runtime.artifacts (
	artifact_id UUID NOT NULL,
	execution_id UUID NOT NULL,
	artifact_type TEXT NOT NULL,
	source TEXT NOT NULL,
	producer_id TEXT NOT NULL,
	producer_kind TEXT NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE DEFAULT clock_timestamp() NOT NULL,
	content JSONB NOT NULL,
	"references" JSONB NOT NULL,
	supersedes_artifact_id UUID,
	PRIMARY KEY (artifact_id),
	CHECK (artifact_type IN ('TOOL_INVOCATION','OBSERVATION','EVIDENCE','HYPOTHESIS','INFERENCE','DECISION','CONCLUSION','OTHER')),
	CHECK (producer_kind IN ('AGENT','TOOL','RUNTIME','EXTERNAL_SYSTEM')),
	CHECK (jsonb_typeof("references") = 'array'),
	FOREIGN KEY(execution_id) REFERENCES runtime.result_blocks (execution_id) ON DELETE RESTRICT,
	FOREIGN KEY(supersedes_artifact_id) REFERENCES runtime.artifacts (artifact_id) ON DELETE RESTRICT
)

;
CREATE INDEX ix_artifacts_execution_time ON runtime.artifacts (execution_id, created_at, artifact_id);

CREATE TABLE runtime.ledger_revisions (
	action_node_id UUID NOT NULL,
	revision INTEGER NOT NULL,
	update_id UUID NOT NULL,
	execution_id UUID NOT NULL,
	base_revision INTEGER NOT NULL,
	request_payload JSONB NOT NULL,
	diff JSONB NOT NULL,
	items JSONB NOT NULL,
	modified_by TEXT NOT NULL,
	artifact_refs JSONB NOT NULL,
	created_at TIMESTAMP WITH TIME ZONE DEFAULT clock_timestamp() NOT NULL,
	PRIMARY KEY (action_node_id, revision),
	UNIQUE (update_id),
	CHECK (revision = base_revision + 1 AND base_revision >= 0),
	FOREIGN KEY(action_node_id, execution_id) REFERENCES runtime.result_blocks (action_node_id, execution_id) ON DELETE RESTRICT,
	FOREIGN KEY(action_node_id) REFERENCES runtime.action_ledgers (action_node_id) ON DELETE RESTRICT
)

;
ALTER TABLE runtime.action_nodes ADD CONSTRAINT fk_latest_execution FOREIGN KEY(action_node_id, latest_execution_id) REFERENCES runtime.result_blocks (action_node_id, execution_id);
ALTER TABLE runtime.action_nodes ADD CONSTRAINT fk_active_execution FOREIGN KEY(action_node_id, active_execution_id) REFERENCES runtime.result_blocks (action_node_id, execution_id);
CREATE FUNCTION runtime.reject_history_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'append-only history' USING ERRCODE = '23514'; END $$;
CREATE TRIGGER immutable_artifacts BEFORE UPDATE OR DELETE ON runtime.artifacts FOR EACH ROW EXECUTE FUNCTION runtime.reject_history_change();
CREATE TRIGGER immutable_revisions BEFORE UPDATE OR DELETE ON runtime.ledger_revisions FOR EACH ROW EXECUTE FUNCTION runtime.reject_history_change();
CREATE TRIGGER preserve_dependencies BEFORE DELETE ON runtime.action_node_dependencies FOR EACH ROW EXECUTE FUNCTION runtime.reject_history_change();
CREATE TRIGGER preserve_results BEFORE DELETE ON runtime.result_blocks FOR EACH ROW EXECUTE FUNCTION runtime.reject_history_change();
CREATE FUNCTION runtime.guard_result() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF OLD.completed_at IS NOT NULL OR (NEW.execution_id,NEW.action_node_id,NEW.execution_no,NEW.started_at) IS DISTINCT FROM (OLD.execution_id,OLD.action_node_id,OLD.execution_no,OLD.started_at) THEN
  RAISE EXCEPTION 'immutable execution history' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER guard_result BEFORE UPDATE ON runtime.result_blocks FOR EACH ROW EXECUTE FUNCTION runtime.guard_result();
CREATE FUNCTION runtime.guard_definition() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE pid uuid; state text;
BEGIN
 pid := NEW.plan_version_id;
 SELECT status INTO state FROM runtime.plan_versions WHERE plan_version_id=pid FOR UPDATE;
 IF TG_OP='UPDATE' AND NEW.plan_version_id IS DISTINCT FROM OLD.plan_version_id THEN
  RAISE EXCEPTION 'cannot move plan member' USING ERRCODE='23514';
 END IF;
 IF state <> 'DRAFT' THEN
  IF TG_TABLE_NAME='action_node_dependencies' OR TG_OP='INSERT' THEN
   RAISE EXCEPTION 'published plan is immutable' USING ERRCODE='23514';
  END IF;
  IF (to_jsonb(NEW) - ARRAY['current_status_snapshot','latest_execution_id','snapshot_updated_at','status_summary','active_execution_id','writer_token','lease_expires_at','lease_generation'])
    IS DISTINCT FROM (to_jsonb(OLD) - ARRAY['current_status_snapshot','latest_execution_id','snapshot_updated_at','status_summary','active_execution_id','writer_token','lease_expires_at','lease_generation']) THEN
   RAISE EXCEPTION 'published definition is immutable' USING ERRCODE='23514';
  END IF;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER guard_action BEFORE INSERT OR UPDATE OF plan_version_id,action_node_id,action_type,goal,description,required_state,preconditions,declared_effects ON runtime.action_nodes FOR EACH ROW EXECUTE FUNCTION runtime.guard_definition();
CREATE TRIGGER guard_edge BEFORE INSERT OR UPDATE ON runtime.action_node_dependencies FOR EACH ROW EXECUTE FUNCTION runtime.guard_definition();
CREATE TRIGGER preserve_actions BEFORE DELETE ON runtime.action_nodes FOR EACH ROW EXECUTE FUNCTION runtime.reject_history_change();
CREATE TRIGGER preserve_plans BEFORE DELETE ON runtime.plan_versions FOR EACH ROW EXECUTE FUNCTION runtime.reject_history_change();
CREATE FUNCTION runtime.guard_plan() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE cyclic boolean;
BEGIN
 IF TG_OP='INSERT' THEN
  IF NEW.status <> 'DRAFT' THEN RAISE EXCEPTION 'new plan must be draft' USING ERRCODE='23514'; END IF;
 ELSE
  IF (NEW.plan_version_id,NEW.task_id,NEW.version_no,NEW.created_at) IS DISTINCT FROM (OLD.plan_version_id,OLD.task_id,OLD.version_no,OLD.created_at) THEN
   RAISE EXCEPTION 'plan identity is immutable' USING ERRCODE='23514';
  END IF;
  IF NOT (OLD.status='DRAFT' AND NEW.status='ACTIVE' OR OLD.status='ACTIVE' AND NEW.status='SUPERSEDED') THEN
   RAISE EXCEPTION 'invalid plan transition' USING ERRCODE='23514';
  END IF;
 END IF;
 IF NEW.status='ACTIVE' THEN
  WITH RECURSIVE paths(node, trail, cycle) AS (
   SELECT action_node_id, ARRAY[action_node_id], false FROM runtime.action_nodes WHERE plan_version_id=NEW.plan_version_id
   UNION ALL
   SELECT d.depends_on_id, p.trail || d.depends_on_id, d.depends_on_id=ANY(p.trail)
   FROM paths p JOIN runtime.action_node_dependencies d ON d.action_node_id=p.node
   WHERE d.plan_version_id=NEW.plan_version_id AND NOT p.cycle
  ) SELECT EXISTS(SELECT 1 FROM paths WHERE cycle) INTO cyclic;
  IF cyclic THEN RAISE EXCEPTION 'plan contains a cycle' USING ERRCODE='23514'; END IF;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER guard_plan BEFORE INSERT OR UPDATE ON runtime.plan_versions FOR EACH ROW EXECUTE FUNCTION runtime.guard_plan();
