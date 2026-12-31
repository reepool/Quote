"""Schema and migration owner for ``research.db``."""

from __future__ import annotations

import sqlite3

from research.repositories.schemas.common import (
    RESEARCH_LEGACY_VIEW_NAME,
    RESEARCH_TABLE_NAMES,
    DomainSchemaOwner,
    ensure_column,
    ensure_columns,
    exec_ddl_statements,
    rename_column_if_needed,
)

RESEARCH_SCHEMA_DDL = """\
CREATE TABLE IF NOT EXISTS business_profile_semantic_runs (
    run_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    source_document_id TEXT NOT NULL,
    field_family TEXT NOT NULL,
    status TEXT NOT NULL,
    bundle_hash TEXT NOT NULL,
    fact_catalog_version TEXT,
    product_catalog_version TEXT,
    evidence_count INTEGER NOT NULL DEFAULT 0,
    fact_count INTEGER NOT NULL DEFAULT 0,
    activity_count INTEGER NOT NULL DEFAULT 0,
    relationship_count INTEGER NOT NULL DEFAULT 0,
    error_code TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    started_at TEXT NOT NULL,
    completed_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_business_profile_semantic_runs_scope ON business_profile_semantic_runs( instrument_id, source_document_id, field_family, status, updated_at );
CREATE TABLE IF NOT EXISTS business_profile_semantic_artifacts (
    artifact_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    source_document_id TEXT NOT NULL,
    document_hash TEXT NOT NULL,
    report_period TEXT NOT NULL,
    field_family TEXT NOT NULL,
    evidence_scope_hash TEXT NOT NULL,
    input_hash TEXT NOT NULL,
    response_hash TEXT NOT NULL,
    prompt_version TEXT NOT NULL,
    schema_version TEXT NOT NULL,
    model_profile TEXT,
    actual_model TEXT,
    response_json TEXT NOT NULL,
    evidence_ids_json TEXT NOT NULL DEFAULT '[]',
    usage_json TEXT NOT NULL DEFAULT '{}',
    authority_json TEXT NOT NULL DEFAULT '{}',
    received_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(
        instrument_id, source_document_id, field_family, input_hash,
        prompt_version, schema_version, response_hash
    )
);
CREATE INDEX IF NOT EXISTS idx_business_profile_semantic_artifacts_replay ON business_profile_semantic_artifacts( instrument_id, source_document_id, field_family, input_hash, prompt_version, schema_version, received_at );
CREATE TABLE IF NOT EXISTS business_profile_semantic_artifact_events (
    event_id TEXT PRIMARY KEY,
    artifact_id TEXT NOT NULL,
    status TEXT NOT NULL,
    unit_catalog_version TEXT,
    runtime_version TEXT,
    reason_code TEXT,
    saved_input_tokens INTEGER NOT NULL DEFAULT 0,
    saved_output_tokens INTEGER NOT NULL DEFAULT 0,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    FOREIGN KEY (artifact_id)
        REFERENCES business_profile_semantic_artifacts(artifact_id)
);
CREATE INDEX IF NOT EXISTS idx_business_profile_semantic_artifact_events ON business_profile_semantic_artifact_events(artifact_id, created_at);
CREATE TABLE IF NOT EXISTS business_profile_unit_catalog_versions (
    catalog_version TEXT PRIMARY KEY,
    parent_catalog_version TEXT,
    reason TEXT NOT NULL,
    rule_ids_json TEXT NOT NULL DEFAULT '[]',
    committed_at TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS business_profile_unit_rules (
    rule_event_id TEXT PRIMARY KEY,
    rule_id TEXT NOT NULL,
    normalized_lexeme TEXT NOT NULL,
    source_unit TEXT NOT NULL,
    status TEXT NOT NULL,
    dimension TEXT,
    canonical_unit TEXT,
    multiplier TEXT,
    numerator_json TEXT NOT NULL DEFAULT '[]',
    denominator_json TEXT NOT NULL DEFAULT '[]',
    primitive_rule_ids_json TEXT NOT NULL DEFAULT '[]',
    proposal_json TEXT NOT NULL DEFAULT '{}',
    proof_json TEXT NOT NULL DEFAULT '{}',
    proposal_input_hash TEXT NOT NULL,
    proof_hash TEXT,
    catalog_version TEXT,
    supersedes_rule_id TEXT,
    observation_count INTEGER NOT NULL DEFAULT 1,
    independent_model_count INTEGER NOT NULL DEFAULT 0,
    reconciliation_pass_count INTEGER NOT NULL DEFAULT 0,
    affected_fact_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    UNIQUE(rule_id, status, proposal_input_hash)
);
CREATE INDEX IF NOT EXISTS idx_business_profile_unit_rules_lookup ON business_profile_unit_rules( normalized_lexeme, status, created_at );
CREATE TABLE IF NOT EXISTS business_profile_unit_rule_observations (
    observation_id TEXT PRIMARY KEY,
    rule_id TEXT NOT NULL,
    artifact_id TEXT,
    source_document_id TEXT,
    context_hash TEXT NOT NULL,
    model_identity TEXT,
    reconciliation_status TEXT,
    created_at TEXT NOT NULL,
    UNIQUE(rule_id, context_hash),
    FOREIGN KEY (artifact_id)
        REFERENCES business_profile_semantic_artifacts(artifact_id)
);
CREATE TABLE IF NOT EXISTS business_profile_unit_rule_notifications (
    notification_id TEXT PRIMARY KEY,
    rule_id TEXT NOT NULL,
    lifecycle_status TEXT NOT NULL,
    impact_window TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    delivery_status TEXT NOT NULL,
    telegram_message_id TEXT,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(rule_id, lifecycle_status, impact_window, payload_hash)
);
CREATE TABLE IF NOT EXISTS business_profile_readiness_blockers (
    blocker_id TEXT PRIMARY KEY,
    blocker_type TEXT NOT NULL,
    instrument_id TEXT,
    target_type TEXT,
    target_id TEXT,
    status TEXT NOT NULL DEFAULT 'open',
    details_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(blocker_type, target_type, target_id, status)
);
CREATE TABLE IF NOT EXISTS business_profile_exceptions (
    exception_id TEXT PRIMARY KEY,
    target_type TEXT NOT NULL,
    target_id TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    field_family TEXT NOT NULL,
    tier TEXT NOT NULL,
    reason_codes_json TEXT NOT NULL,
    retry_count INTEGER NOT NULL DEFAULT 0,
    next_retry_at TEXT,
    gate_signature TEXT NOT NULL,
    gate_manifest_hash TEXT NOT NULL,
    evidence_references_json TEXT NOT NULL DEFAULT '[]',
    ranked_choices_json TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'open',
    resolved_at TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(target_type, target_id, gate_signature)
);
CREATE INDEX IF NOT EXISTS idx_business_profile_exceptions_queue ON business_profile_exceptions( status, tier, field_family, next_retry_at, updated_at );
CREATE INDEX IF NOT EXISTS idx_business_profile_exceptions_target ON business_profile_exceptions(instrument_id, target_type, target_id);
CREATE TABLE IF NOT EXISTS business_profile_announcement_frontier (
    frontier_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    source TEXT NOT NULL,
    announcement_id TEXT NOT NULL,
    title TEXT NOT NULL,
    published_at TEXT,
    report_period TEXT,
    document_type TEXT NOT NULL,
    index_payload_hash TEXT NOT NULL,
    source_url TEXT,
    status TEXT NOT NULL,
    supersedes_frontier_id TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    first_seen_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    processed_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(source, announcement_id, instrument_id)
);
CREATE INDEX IF NOT EXISTS idx_business_profile_frontier_queue ON business_profile_announcement_frontier( status, published_at, exchange, instrument_id );
CREATE TABLE IF NOT EXISTS business_profile_operation_state (
    state_key TEXT PRIMARY KEY,
    state_value_json TEXT NOT NULL DEFAULT '{}',
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS business_profile_work_items (
    work_id TEXT PRIMARY KEY,
    frontier_id TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    source TEXT NOT NULL,
    announcement_id TEXT NOT NULL,
    report_period TEXT NOT NULL,
    document_type TEXT NOT NULL,
    policy TEXT NOT NULL,
    processing_identity_hash TEXT NOT NULL,
    stage TEXT NOT NULL,
    status TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    next_attempt_at TEXT,
    lease_owner TEXT,
    lease_expires_at TEXT,
    checkpoint_path TEXT NOT NULL,
    last_error TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    completed_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(frontier_id, policy, processing_identity_hash)
);
CREATE INDEX IF NOT EXISTS idx_business_profile_work_queue ON business_profile_work_items( stage, status, next_attempt_at, lease_expires_at, created_at );
CREATE INDEX IF NOT EXISTS idx_business_profile_work_instrument ON business_profile_work_items( instrument_id, report_period, policy, status, updated_at );
CREATE TABLE IF NOT EXISTS business_profile_publication_manifests (
    manifest_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    stage TEXT NOT NULL,
    status TEXT NOT NULL,
    processing_identity_json TEXT NOT NULL DEFAULT '{}',
    provenance_json TEXT NOT NULL DEFAULT '{}',
    descendant_ids_json TEXT NOT NULL DEFAULT '{}',
    failure_reason TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_business_profile_publication_manifests_scope ON business_profile_publication_manifests(instrument_id, stage, status, updated_at);
CREATE TABLE IF NOT EXISTS company_profiles (
    instrument_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    company_name TEXT NOT NULL,
    short_name TEXT NOT NULL,
    exchange TEXT NOT NULL,
    market TEXT,
    listed_date TEXT,
    industry_raw TEXT,
    sector_raw TEXT,
    status TEXT,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    profile_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_company_profiles_exchange_source ON company_profiles(exchange, source, updated_at);
CREATE TABLE IF NOT EXISTS business_profile_evidence (
    evidence_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    source_document_id TEXT NOT NULL,
    source_institution TEXT,
    source_tier TEXT NOT NULL,
    document_type TEXT,
    title TEXT,
    source_url TEXT,
    document_hash TEXT NOT NULL,
    report_period TEXT,
    publish_date TEXT,
    data_available_date TEXT NOT NULL,
    availability_quality TEXT NOT NULL,
    page_number INTEGER,
    table_name TEXT,
    section_path TEXT,
    evidence_text_hash TEXT NOT NULL,
    extraction_method TEXT NOT NULL,
    parser_version TEXT,
    ocr_status TEXT,
    confidence REAL NOT NULL,
    review_status TEXT NOT NULL,
    reviewed_by TEXT,
    reviewed_at TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_business_profile_evidence_instrument_period ON business_profile_evidence(instrument_id, report_period, data_available_date);
CREATE INDEX IF NOT EXISTS idx_business_profile_evidence_review ON business_profile_evidence(review_status, updated_at);
CREATE INDEX IF NOT EXISTS idx_business_profile_evidence_asof_v2 ON business_profile_evidence( instrument_id, review_status, data_available_date, evidence_id );
CREATE TABLE IF NOT EXISTS company_business_profile_events (
    event_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    event_date TEXT,
    event_date_quality TEXT,
    prior_regime_id TEXT,
    resulting_regime_id TEXT,
    materiality TEXT,
    description TEXT,
    evidence_id TEXT NOT NULL,
    data_available_date TEXT NOT NULL,
    confidence REAL NOT NULL,
    review_status TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    lineage_hash TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (evidence_id) REFERENCES business_profile_evidence(evidence_id)
);
CREATE INDEX IF NOT EXISTS idx_company_business_profile_events_asof ON company_business_profile_events( instrument_id, data_available_date, event_date, review_status );
CREATE INDEX IF NOT EXISTS idx_company_business_profile_events_review ON company_business_profile_events(review_status, materiality, updated_at);
CREATE INDEX IF NOT EXISTS idx_company_business_profile_events_identity_v2 ON company_business_profile_events( instrument_id, review_status, data_available_date, event_type, event_date );
CREATE TABLE IF NOT EXISTS company_business_profile_regimes (
    regime_id TEXT PRIMARY KEY,
    regime_key TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    regime_name TEXT NOT NULL,
    regime_type TEXT NOT NULL,
    valid_from TEXT,
    valid_to TEXT,
    knowledge_from TEXT NOT NULL,
    knowledge_to TEXT,
    trigger_event_id TEXT,
    evidence_id TEXT NOT NULL,
    data_available_date TEXT NOT NULL,
    confidence REAL NOT NULL,
    review_status TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    lineage_hash TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (evidence_id) REFERENCES business_profile_evidence(evidence_id)
);
CREATE INDEX IF NOT EXISTS idx_company_business_profile_regimes_asof ON company_business_profile_regimes( instrument_id, knowledge_from, knowledge_to, valid_from, valid_to, review_status );
CREATE INDEX IF NOT EXISTS idx_company_business_profile_regimes_key ON company_business_profile_regimes(instrument_id, regime_key, version);
CREATE INDEX IF NOT EXISTS idx_company_business_profile_regimes_identity_v2 ON company_business_profile_regimes( instrument_id, review_status, regime_key, knowledge_from, knowledge_to, valid_from, valid_to, version );
CREATE TABLE IF NOT EXISTS company_business_segments (
    record_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    report_period TEXT NOT NULL,
    segment_id TEXT NOT NULL,
    segment_name_raw TEXT NOT NULL,
    segment_name_normalized TEXT,
    segment_type TEXT NOT NULL,
    revenue REAL,
    revenue_share REAL,
    segment_cost REAL,
    cost_share REAL,
    segment_profit REAL,
    profit_share REAL,
    gross_margin REAL,
    segment_assets REAL,
    currency TEXT,
    consolidation_scope TEXT,
    geography TEXT,
    source_document_id TEXT,
    evidence_id TEXT NOT NULL,
    data_available_date TEXT NOT NULL,
    extraction_method TEXT,
    confidence REAL NOT NULL,
    review_status TEXT NOT NULL,
    valid_from TEXT,
    valid_to TEXT,
    business_regime_id TEXT,
    knowledge_from TEXT,
    knowledge_to TEXT,
    supersedes_record_id TEXT,
    version INTEGER NOT NULL DEFAULT 1,
    lineage_hash TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (evidence_id) REFERENCES business_profile_evidence(evidence_id)
);
CREATE INDEX IF NOT EXISTS idx_company_business_segments_asof ON company_business_segments(instrument_id, data_available_date, review_status);
CREATE INDEX IF NOT EXISTS idx_company_business_segments_period ON company_business_segments(instrument_id, report_period, segment_type);
CREATE INDEX IF NOT EXISTS idx_company_business_segments_identity_v2 ON company_business_segments( instrument_id, review_status, segment_id, segment_type, consolidation_scope, report_period, knowledge_from, knowledge_to, version );
CREATE INDEX IF NOT EXISTS idx_company_business_segments_supersession_v2 ON company_business_segments(supersedes_record_id, review_status);
CREATE TABLE IF NOT EXISTS company_operating_facts (
    record_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    report_period TEXT NOT NULL,
    segment_id TEXT,
    project_id TEXT,
    fact_type TEXT NOT NULL,
    value_raw REAL,
    unit_raw TEXT,
    value_normalized REAL,
    unit_normalized TEXT,
    fact_scope TEXT,
    currency TEXT,
    equity_basis TEXT,
    evidence_id TEXT NOT NULL,
    data_available_date TEXT NOT NULL,
    confidence REAL NOT NULL,
    review_status TEXT NOT NULL,
    valid_from TEXT,
    valid_to TEXT,
    business_regime_id TEXT,
    knowledge_from TEXT,
    knowledge_to TEXT,
    supersedes_record_id TEXT,
    version INTEGER NOT NULL DEFAULT 1,
    lineage_hash TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (evidence_id) REFERENCES business_profile_evidence(evidence_id)
);
CREATE INDEX IF NOT EXISTS idx_company_operating_facts_asof ON company_operating_facts(instrument_id, data_available_date, review_status);
CREATE INDEX IF NOT EXISTS idx_company_operating_facts_type ON company_operating_facts(instrument_id, report_period, fact_type);
CREATE INDEX IF NOT EXISTS idx_company_operating_facts_identity_v2 ON company_operating_facts( instrument_id, review_status, fact_type, segment_id, project_id, fact_scope, unit_normalized, report_period, knowledge_from, knowledge_to, version );
CREATE INDEX IF NOT EXISTS idx_company_operating_facts_supersession_v2 ON company_operating_facts(supersedes_record_id, review_status);
CREATE TABLE IF NOT EXISTS company_value_chain_roles (
    record_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    report_period TEXT NOT NULL,
    segment_id TEXT,
    role TEXT NOT NULL,
    materiality TEXT,
    revenue_share REAL,
    mapping_basis TEXT NOT NULL,
    evidence_id TEXT NOT NULL,
    data_available_date TEXT NOT NULL,
    confidence REAL NOT NULL,
    review_status TEXT NOT NULL,
    valid_from TEXT,
    valid_to TEXT,
    business_regime_id TEXT,
    knowledge_from TEXT,
    knowledge_to TEXT,
    supersedes_record_id TEXT,
    version INTEGER NOT NULL DEFAULT 1,
    lineage_hash TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (evidence_id) REFERENCES business_profile_evidence(evidence_id)
);
CREATE INDEX IF NOT EXISTS idx_company_value_chain_roles_asof ON company_value_chain_roles(instrument_id, data_available_date, review_status);
CREATE INDEX IF NOT EXISTS idx_company_value_chain_roles_identity_v2 ON company_value_chain_roles( instrument_id, review_status, segment_id, role, knowledge_from, knowledge_to, valid_from, valid_to, version );
CREATE INDEX IF NOT EXISTS idx_company_value_chain_roles_supersession_v2 ON company_value_chain_roles(supersedes_record_id, review_status);
CREATE TABLE IF NOT EXISTS company_business_activities (
    activity_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    report_period TEXT NOT NULL,
    subject_scope TEXT NOT NULL,
    action TEXT NOT NULL,
    object_type TEXT NOT NULL,
    object_raw TEXT NOT NULL,
    object_id TEXT,
    segment_id TEXT,
    geography TEXT,
    value REAL,
    unit TEXT,
    share REAL,
    evidence_id TEXT NOT NULL,
    run_id TEXT,
    data_available_date TEXT NOT NULL,
    extraction_method TEXT NOT NULL,
    confidence REAL NOT NULL,
    review_status TEXT NOT NULL,
    valid_from TEXT,
    valid_to TEXT,
    business_regime_id TEXT,
    knowledge_from TEXT NOT NULL,
    knowledge_to TEXT,
    supersedes_activity_id TEXT,
    version INTEGER NOT NULL DEFAULT 1,
    lineage_hash TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (evidence_id) REFERENCES business_profile_evidence(evidence_id)
);
CREATE INDEX IF NOT EXISTS idx_company_business_activities_asof ON company_business_activities( instrument_id, review_status, report_period, knowledge_from, knowledge_to );
CREATE INDEX IF NOT EXISTS idx_company_business_activities_identity ON company_business_activities( instrument_id, action, object_type, object_id, segment_id, version );
CREATE INDEX IF NOT EXISTS idx_company_business_activities_supersession ON company_business_activities(supersedes_activity_id, review_status);
CREATE TABLE IF NOT EXISTS company_supply_chain_relationships (
    relationship_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    report_period TEXT NOT NULL,
    relationship_type TEXT NOT NULL,
    direction TEXT NOT NULL,
    counterparty_name_raw TEXT,
    counterparty_name_normalized TEXT,
    counterparty_entity_id TEXT,
    resolution_basis TEXT,
    anonymous INTEGER NOT NULL DEFAULT 0,
    scope_type TEXT NOT NULL,
    scope_id TEXT NOT NULL,
    object_raw TEXT,
    object_id TEXT,
    disclosed_value REAL,
    disclosed_unit TEXT,
    disclosed_share REAL,
    evidence_id TEXT NOT NULL,
    run_id TEXT,
    data_available_date TEXT NOT NULL,
    confidence REAL NOT NULL,
    review_status TEXT NOT NULL,
    valid_from TEXT,
    valid_to TEXT,
    business_regime_id TEXT,
    knowledge_from TEXT NOT NULL,
    knowledge_to TEXT,
    supersedes_relationship_id TEXT,
    version INTEGER NOT NULL DEFAULT 1,
    lineage_hash TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (evidence_id) REFERENCES business_profile_evidence(evidence_id)
);
CREATE INDEX IF NOT EXISTS idx_company_supply_chain_relationships_asof ON company_supply_chain_relationships( instrument_id, review_status, valid_from, valid_to, knowledge_from, knowledge_to );
CREATE INDEX IF NOT EXISTS idx_company_supply_chain_relationships_identity ON company_supply_chain_relationships( instrument_id, relationship_type, counterparty_name_normalized, scope_id, version );
CREATE INDEX IF NOT EXISTS idx_company_supply_chain_relationships_entity ON company_supply_chain_relationships(counterparty_entity_id, review_status);
CREATE INDEX IF NOT EXISTS idx_company_supply_chain_relationships_supersession ON company_supply_chain_relationships( supersedes_relationship_id, review_status );
CREATE TABLE IF NOT EXISTS company_commodity_exposures (
    exposure_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    report_period TEXT NOT NULL,
    scope_type TEXT NOT NULL,
    scope_id TEXT NOT NULL,
    commodity_id TEXT NOT NULL,
    exposure_role TEXT NOT NULL,
    direction TEXT NOT NULL,
    materiality TEXT,
    mapping_basis TEXT NOT NULL,
    price_series_id TEXT,
    spread_definition_id TEXT,
    lag_days INTEGER,
    pass_through_score REAL,
    hedge_adjustment REAL,
    evidence_id TEXT NOT NULL,
    data_available_date TEXT NOT NULL,
    confidence REAL NOT NULL,
    review_status TEXT NOT NULL,
    effective_from TEXT,
    effective_to TEXT,
    business_regime_id TEXT,
    knowledge_from TEXT,
    knowledge_to TEXT,
    fact_ids_json TEXT NOT NULL DEFAULT '[]',
    mapping_ids_json TEXT NOT NULL DEFAULT '[]',
    assumption_ids_json TEXT NOT NULL DEFAULT '[]',
    direction_rule_id TEXT,
    build_policy_version TEXT,
    build_policy_hash TEXT,
    component_lineage_hash TEXT,
    legacy_compatibility_status TEXT,
    supersedes_exposure_id TEXT,
    version INTEGER NOT NULL DEFAULT 1,
    lineage_hash TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (evidence_id) REFERENCES business_profile_evidence(evidence_id)
);
CREATE INDEX IF NOT EXISTS idx_company_commodity_exposures_asof ON company_commodity_exposures(instrument_id, data_available_date, review_status);
CREATE INDEX IF NOT EXISTS idx_company_commodity_exposures_commodity ON company_commodity_exposures(commodity_id, exposure_role, review_status);
CREATE INDEX IF NOT EXISTS idx_company_commodity_exposures_identity_v2 ON company_commodity_exposures( instrument_id, review_status, scope_type, scope_id, commodity_id, exposure_role, knowledge_from, knowledge_to, effective_from, effective_to, version );
CREATE INDEX IF NOT EXISTS idx_company_commodity_exposures_supersession_v2 ON company_commodity_exposures(supersedes_exposure_id, review_status);
CREATE TABLE IF NOT EXISTS company_commodity_exposure_facts (
    fact_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    report_period TEXT NOT NULL,
    activity_id TEXT,
    segment_id TEXT,
    exposure_fact_type TEXT NOT NULL,
    object_raw TEXT NOT NULL,
    product_id TEXT,
    value_raw REAL,
    unit_raw TEXT,
    value_normalized REAL,
    unit_normalized TEXT,
    share REAL,
    fact_scope TEXT NOT NULL,
    evidence_id TEXT NOT NULL,
    run_id TEXT,
    data_available_date TEXT NOT NULL,
    confidence REAL NOT NULL,
    review_status TEXT NOT NULL,
    valid_from TEXT,
    valid_to TEXT,
    business_regime_id TEXT,
    knowledge_from TEXT NOT NULL,
    knowledge_to TEXT,
    supersedes_fact_id TEXT,
    version INTEGER NOT NULL DEFAULT 1,
    lineage_hash TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (evidence_id) REFERENCES business_profile_evidence(evidence_id)
);
CREATE INDEX IF NOT EXISTS idx_company_commodity_exposure_facts_asof ON company_commodity_exposure_facts( instrument_id, review_status, report_period, knowledge_from, knowledge_to );
CREATE INDEX IF NOT EXISTS idx_company_commodity_exposure_facts_identity ON company_commodity_exposure_facts( instrument_id, activity_id, exposure_fact_type, product_id, segment_id, fact_scope, version );
CREATE INDEX IF NOT EXISTS idx_company_commodity_exposure_facts_supersession ON company_commodity_exposure_facts(supersedes_fact_id, review_status);
CREATE TABLE IF NOT EXISTS company_commodity_exposure_assumptions (
    assumption_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    scope_type TEXT NOT NULL,
    scope_id TEXT NOT NULL,
    assumption_type TEXT NOT NULL,
    assumption_value REAL NOT NULL,
    unit TEXT NOT NULL,
    method TEXT NOT NULL,
    sample_start TEXT,
    sample_end TEXT,
    evidence_id TEXT,
    run_id TEXT,
    data_available_date TEXT NOT NULL,
    confidence REAL NOT NULL,
    review_status TEXT NOT NULL,
    effective_from TEXT,
    effective_to TEXT,
    knowledge_from TEXT NOT NULL,
    knowledge_to TEXT,
    supersedes_assumption_id TEXT,
    version INTEGER NOT NULL DEFAULT 1,
    lineage_hash TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (evidence_id) REFERENCES business_profile_evidence(evidence_id)
);
CREATE INDEX IF NOT EXISTS idx_company_commodity_exposure_assumptions_asof ON company_commodity_exposure_assumptions( instrument_id, review_status, effective_from, effective_to, knowledge_from, knowledge_to );
CREATE UNIQUE INDEX IF NOT EXISTS idx_company_commodity_exposure_assumptions_identity ON company_commodity_exposure_assumptions( instrument_id, scope_type, scope_id, assumption_type, version );
CREATE INDEX IF NOT EXISTS idx_company_commodity_exposure_assumptions_supersession ON company_commodity_exposure_assumptions( supersedes_assumption_id, review_status );
CREATE TABLE IF NOT EXISTS business_profile_review_audit (
    audit_id TEXT PRIMARY KEY,
    operation_id TEXT NOT NULL,
    record_type TEXT NOT NULL,
    record_id TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    decision TEXT NOT NULL,
    prior_status TEXT NOT NULL,
    new_status TEXT NOT NULL,
    prior_version INTEGER,
    new_version INTEGER,
    prior_updated_at TEXT NOT NULL,
    new_updated_at TEXT NOT NULL,
    record_lineage_hash TEXT,
    reviewer TEXT NOT NULL,
    reason TEXT NOT NULL,
    evidence_references_json TEXT NOT NULL DEFAULT '[]',
    replacement_record_id TEXT,
    prior_audit_hash TEXT,
    audit_hash TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    reviewed_at TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_business_profile_review_audit_record ON business_profile_review_audit(record_type, record_id, reviewed_at);
CREATE INDEX IF NOT EXISTS idx_business_profile_review_audit_instrument ON business_profile_review_audit(instrument_id, reviewed_at);
CREATE TRIGGER IF NOT EXISTS business_profile_review_audit_no_update
BEFORE UPDATE ON business_profile_review_audit
BEGIN
    SELECT RAISE(ABORT, 'business_profile_review_audit is immutable');
END;
CREATE TRIGGER IF NOT EXISTS business_profile_review_audit_no_delete
BEFORE DELETE ON business_profile_review_audit
BEGIN
    SELECT RAISE(ABORT, 'business_profile_review_audit is immutable');
END;
CREATE TABLE IF NOT EXISTS shareholder_snapshots (
    instrument_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    coverage_status TEXT NOT NULL,
    holder_count INTEGER,
    holder_count_report_date TEXT,
    top_holders_report_date TEXT,
    top_holders_count INTEGER,
    top_holders_total_ratio REAL,
    control_owner_name TEXT,
    control_owner_ratio REAL,
    schema_version TEXT NOT NULL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    snapshot_json TEXT NOT NULL,
    row_hash TEXT,
    row_version INTEGER NOT NULL DEFAULT 1,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_shareholder_snapshots_exchange_source ON shareholder_snapshots(exchange, source, updated_at);
CREATE TABLE IF NOT EXISTS shareholder_control_changes (
    instrument_id TEXT NOT NULL,
    change_key TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    change_date TEXT NOT NULL,
    actual_controller_name TEXT,
    direct_controller_name TEXT,
    control_type TEXT,
    control_holding_shares REAL,
    control_holding_ratio REAL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, change_key),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_shareholder_control_changes_date ON shareholder_control_changes(instrument_id, change_date);
CREATE TABLE IF NOT EXISTS announcement_scan_state (
    purpose_key TEXT NOT NULL,
    source TEXT NOT NULL,
    scope_key TEXT NOT NULL,
    scope_json TEXT NOT NULL,
    committed_cursor_kind TEXT,
    committed_cursor_value TEXT,
    max_published_at TEXT,
    last_scan_started_at TEXT,
    last_scan_completed_at TEXT,
    pages_scanned INTEGER NOT NULL DEFAULT 0,
    requests_made INTEGER NOT NULL DEFAULT 0,
    announcements_seen INTEGER NOT NULL DEFAULT 0,
    selected_announcements INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    is_complete INTEGER NOT NULL DEFAULT 0,
    stop_reason TEXT,
    attempts_json TEXT NOT NULL DEFAULT '[]',
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (purpose_key, source, scope_key)
);
CREATE INDEX IF NOT EXISTS idx_announcement_scan_state_updated ON announcement_scan_state(purpose_key, source, updated_at);
CREATE TABLE IF NOT EXISTS announcement_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    purpose_key TEXT NOT NULL,
    source TEXT NOT NULL,
    announcement_key TEXT NOT NULL,
    source_announcement_id TEXT NOT NULL,
    instrument_id TEXT NOT NULL DEFAULT '',
    symbol TEXT,
    exchange TEXT,
    market TEXT,
    published_at TEXT,
    published_at_raw TEXT,
    title TEXT NOT NULL,
    attachments_json TEXT NOT NULL DEFAULT '[]',
    selection_reasons_json TEXT NOT NULL DEFAULT '[]',
    diagnostics_json TEXT NOT NULL DEFAULT '[]',
    raw_payload_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id),
    UNIQUE(purpose_key, announcement_key, instrument_id)
);
CREATE INDEX IF NOT EXISTS idx_announcement_audit_lookup ON announcement_audit( purpose_key, source, published_at, instrument_id );
CREATE TABLE IF NOT EXISTS announcement_audit_context (
    purpose_key TEXT NOT NULL,
    source TEXT NOT NULL,
    announcement_key TEXT NOT NULL,
    instrument_id TEXT NOT NULL DEFAULT '',
    scope_key TEXT NOT NULL,
    source_event_key TEXT NOT NULL DEFAULT '',
    window_index INTEGER,
    search_start_date TEXT,
    search_end_date TEXT,
    search_basis TEXT,
    context_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (
        purpose_key, announcement_key, instrument_id, scope_key
    ),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_announcement_audit_context_event ON announcement_audit_context( purpose_key, source_event_key, instrument_id, scope_key );
CREATE TABLE IF NOT EXISTS shareholder_change_manifest (
    instrument_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    content_hash TEXT,
    top_holders_hash TEXT,
    holder_count_hash TEXT,
    ownership_hash TEXT,
    latest_report_date TEXT,
    coverage_scope_json TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'unknown',
    last_checked_at TEXT,
    last_changed_at TEXT,
    pending_recheck_until TEXT,
    last_announcement_time TEXT,
    reasons_json TEXT NOT NULL DEFAULT '[]',
    metadata_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_shareholder_change_manifest_status ON shareholder_change_manifest(status, pending_recheck_until, updated_at);
CREATE INDEX IF NOT EXISTS idx_shareholder_change_manifest_exchange ON shareholder_change_manifest(exchange, last_checked_at);
CREATE TABLE IF NOT EXISTS analyst_forecasts (
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    as_of_date TEXT NOT NULL,
    rating_summary TEXT,
    report_count INTEGER,
    institution_count INTEGER,
    buy_count INTEGER,
    overweight_count INTEGER,
    neutral_count INTEGER,
    underperform_count INTEGER,
    sell_count INTEGER,
    eps_fy1 REAL,
    eps_fy2 REAL,
    net_profit_fy1 REAL,
    net_profit_fy2 REAL,
    pe_fy1 REAL,
    pe_fy2 REAL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    forecast_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, as_of_date, source, source_mode),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_analyst_forecasts_instrument ON analyst_forecasts(instrument_id, as_of_date, updated_at);
CREATE TABLE IF NOT EXISTS research_reports (
    report_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    publish_date TEXT NOT NULL,
    report_title TEXT NOT NULL,
    institution_name TEXT,
    analyst_name TEXT,
    rating TEXT,
    rating_change TEXT,
    target_price REAL,
    report_url TEXT,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    report_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_research_reports_instrument ON research_reports(instrument_id, publish_date, updated_at);
CREATE TABLE IF NOT EXISTS sentiment_events (
    event_id TEXT PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    event_date TEXT NOT NULL,
    event_type TEXT NOT NULL,
    event_subtype TEXT,
    title TEXT,
    sentiment_score REAL,
    severity TEXT,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    details_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_sentiment_events_instrument ON sentiment_events(instrument_id, event_date, updated_at);
CREATE TABLE IF NOT EXISTS risk_snapshots (
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    as_of_date TEXT NOT NULL,
    benchmark_instrument_id TEXT,
    volatility_20d REAL,
    volatility_60d REAL,
    beta_60d REAL,
    max_drawdown_252d REAL,
    average_turnover_20d REAL,
    average_amount_20d REAL,
    liability_to_asset REAL,
    current_ratio REAL,
    operating_cf_to_net_income REAL,
    negative_event_count_30d INTEGER,
    risk_score REAL,
    risk_level TEXT,
    calc_method TEXT NOT NULL,
    calc_version TEXT NOT NULL,
    parameter_hash TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    details_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, as_of_date, calc_method, calc_version, parameter_hash),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_risk_snapshots_instrument ON risk_snapshots(instrument_id, as_of_date, updated_at);
CREATE TABLE IF NOT EXISTS technical_indicator_latest (
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    period TEXT NOT NULL,
    as_of_date TEXT NOT NULL,
    adjustment TEXT NOT NULL,
    applied_adjustment TEXT NOT NULL,
    calc_method TEXT NOT NULL,
    calc_version TEXT NOT NULL,
    parameter_hash TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    missing_reason TEXT,
    signal TEXT NOT NULL,
    trend_score REAL,
    close_price REAL,
    pct_change_1d REAL,
    pct_change_20d REAL,
    sma20 REAL,
    sma60 REAL,
    ema12 REAL,
    ema26 REAL,
    macd REAL,
    macd_signal REAL,
    macd_hist REAL,
    rsi14 REAL,
    adx REAL,
    plus_di REAL,
    minus_di REAL,
    stoch_k REAL,
    stoch_d REAL,
    cci REAL,
    williams_r REAL,
    boll_upper REAL,
    boll_middle REAL,
    boll_lower REAL,
    atr14 REAL,
    volume_ratio REAL,
    distance_to_sma20 REAL,
    distance_to_sma60 REAL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    summary_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, period, adjustment, calc_method, calc_version, parameter_hash),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_technical_indicator_latest_exchange ON technical_indicator_latest(exchange, period, adjustment, updated_at);
CREATE INDEX IF NOT EXISTS idx_technical_indicator_latest_as_of ON technical_indicator_latest(as_of_date, updated_at);
CREATE TABLE IF NOT EXISTS industry_taxonomy (
    taxonomy_system TEXT NOT NULL,
    taxonomy_version TEXT NOT NULL DEFAULT '',
    industry_code TEXT NOT NULL,
    industry_name TEXT NOT NULL,
    industry_level INTEGER NOT NULL DEFAULT 1,
    parent_code TEXT,
    sw_index_code TEXT,
    aliases_json TEXT NOT NULL DEFAULT '{}',
    source_classification TEXT,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    is_active INTEGER NOT NULL DEFAULT 1,
    row_hash TEXT,
    row_version INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (taxonomy_system, taxonomy_version, industry_code)
);
CREATE INDEX IF NOT EXISTS idx_industry_taxonomy_source ON industry_taxonomy(source, updated_at);
CREATE TABLE IF NOT EXISTS industry_source_files (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    artifact_kind TEXT NOT NULL,
    url TEXT NOT NULL,
    parser_version TEXT NOT NULL,
    status TEXT NOT NULL,
    etag TEXT,
    last_modified TEXT,
    content_length INTEGER,
    sha256 TEXT NOT NULL DEFAULT '',
    row_count INTEGER NOT NULL DEFAULT 0,
    max_source_update_time TEXT,
    raw_headers_json TEXT NOT NULL DEFAULT '{}',
    metadata_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(source, source_mode, artifact_kind, sha256),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_industry_source_files_latest ON industry_source_files(source, source_mode, artifact_kind, updated_at);
CREATE TABLE IF NOT EXISTS industry_classification_history (
    row_hash TEXT NOT NULL PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    taxonomy_system TEXT NOT NULL,
    taxonomy_version TEXT NOT NULL DEFAULT '',
    official_industry_code TEXT NOT NULL,
    official_start_date TEXT,
    official_update_time TEXT,
    source_file_id INTEGER,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    classification_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (source_file_id) REFERENCES industry_source_files(id),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_industry_classification_history_symbol ON industry_classification_history(symbol, official_update_time);
CREATE INDEX IF NOT EXISTS idx_industry_classification_history_exchange ON industry_classification_history(exchange, official_industry_code);
CREATE TABLE IF NOT EXISTS industry_official_classifications (
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    taxonomy_system TEXT NOT NULL,
    taxonomy_version TEXT NOT NULL DEFAULT '',
    official_industry_code TEXT NOT NULL,
    official_start_date TEXT,
    official_update_time TEXT,
    mapped_industry_code TEXT,
    mapped_industry_name TEXT,
    mapped_industry_level INTEGER,
    mapped_parent_code TEXT,
    mapping_status TEXT NOT NULL DEFAULT 'unmapped',
    mapping_confidence TEXT,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    classification_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, taxonomy_system, taxonomy_version),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_industry_official_code ON industry_official_classifications(official_industry_code, updated_at);
CREATE INDEX IF NOT EXISTS idx_industry_official_mapping_status ON industry_official_classifications(mapping_status, updated_at);
CREATE TABLE IF NOT EXISTS industry_official_code_mappings (
    taxonomy_system TEXT NOT NULL,
    taxonomy_version TEXT NOT NULL DEFAULT '',
    official_industry_code TEXT NOT NULL,
    best_taxonomy_industry_code TEXT,
    mapped_industry_code TEXT,
    mapping_status TEXT NOT NULL DEFAULT 'unmapped',
    mapping_confidence TEXT,
    overlap_count INTEGER NOT NULL DEFAULT 0,
    official_symbol_count INTEGER NOT NULL DEFAULT 0,
    taxonomy_symbol_count INTEGER NOT NULL DEFAULT 0,
    precision REAL NOT NULL DEFAULT 0,
    recall REAL NOT NULL DEFAULT 0,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    built_at TEXT NOT NULL,
    mapping_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (taxonomy_system, taxonomy_version, official_industry_code),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_industry_official_code_mappings_status ON industry_official_code_mappings(mapping_status, updated_at);
CREATE INDEX IF NOT EXISTS idx_industry_official_code_mappings_built_at ON industry_official_code_mappings(built_at, updated_at);
CREATE TABLE IF NOT EXISTS industry_component_sets (
    taxonomy_system TEXT NOT NULL,
    taxonomy_version TEXT NOT NULL DEFAULT '',
    industry_code TEXT NOT NULL,
    component_count INTEGER NOT NULL DEFAULT 0,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    built_at TEXT NOT NULL,
    symbols_json TEXT NOT NULL,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (taxonomy_system, taxonomy_version, industry_code),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_industry_component_sets_built_at ON industry_component_sets(built_at, updated_at);
CREATE TABLE IF NOT EXISTS industry_memberships (
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    taxonomy_system TEXT NOT NULL,
    taxonomy_version TEXT NOT NULL DEFAULT '',
    industry_code TEXT NOT NULL,
    industry_name TEXT NOT NULL,
    industry_level INTEGER NOT NULL DEFAULT 1,
    parent_code TEXT,
    mapping_status TEXT NOT NULL DEFAULT 'reference_only',
    effective_date TEXT,
    source_classification TEXT,
    source_industry_name TEXT,
    sw_l1_code TEXT,
    sw_l1_name TEXT,
    sw_l2_code TEXT,
    sw_l2_name TEXT,
    sw_l3_code TEXT,
    sw_l3_name TEXT,
    sw_l1_index_code TEXT,
    sw_l2_index_code TEXT,
    sw_l3_index_code TEXT,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    data_as_of TEXT NOT NULL,
    membership_json TEXT NOT NULL,
    row_hash TEXT,
    row_version INTEGER NOT NULL DEFAULT 1,
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (instrument_id, taxonomy_system, taxonomy_version),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id),
    FOREIGN KEY (taxonomy_system, taxonomy_version, industry_code)
        REFERENCES industry_taxonomy(taxonomy_system, taxonomy_version, industry_code)
);
CREATE INDEX IF NOT EXISTS idx_industry_memberships_exchange_source ON industry_memberships(exchange, source, updated_at);
CREATE INDEX IF NOT EXISTS idx_industry_memberships_instrument ON industry_memberships(instrument_id, updated_at);
CREATE INDEX IF NOT EXISTS idx_industry_memberships_gap_lookup ON industry_memberships( taxonomy_system, taxonomy_version, mapping_status, exchange, instrument_id );
CREATE TABLE IF NOT EXISTS industry_index_analysis_daily (
    taxonomy_system TEXT NOT NULL,
    taxonomy_version TEXT NOT NULL DEFAULT '',
    sw_index_code TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    sw_index_name TEXT NOT NULL,
    index_type TEXT,
    close_index REAL,
    bargain_volume REAL,
    markup REAL,
    turnover_rate REAL,
    pe REAL,
    pb REAL,
    mean_price REAL,
    bargain_sum_rate REAL,
    negotiable_share_sum REAL,
    average_negotiable_share_sum REAL,
    dividend_yield REAL,
    source TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    raw_payload_json TEXT NOT NULL DEFAULT '{}',
    ingestion_run_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (taxonomy_system, taxonomy_version, sw_index_code, trade_date),
    FOREIGN KEY (ingestion_run_id) REFERENCES ingestion_runs(id)
);
CREATE INDEX IF NOT EXISTS idx_industry_index_analysis_latest ON industry_index_analysis_daily( taxonomy_system, taxonomy_version, trade_date, index_type );
"""

_ROW_META_COLUMNS: tuple[tuple[str, str], ...] = (
    ("row_hash", "row_hash TEXT"),
    ("row_version", "row_version INTEGER NOT NULL DEFAULT 1"),
)

_TAXONOMY_MIGRATIONS: tuple[tuple[str, str], ...] = (
    ("taxonomy_version", "taxonomy_version TEXT NOT NULL DEFAULT ''"),
    *_ROW_META_COLUMNS,
    ("sw_index_code", "sw_index_code TEXT"),
    ("aliases_json", "aliases_json TEXT NOT NULL DEFAULT '{}'"),
)

_MEMBERSHIP_MIGRATIONS: tuple[tuple[str, str], ...] = (
    ("taxonomy_version", "taxonomy_version TEXT NOT NULL DEFAULT ''"),
    ("mapping_status", "mapping_status TEXT NOT NULL DEFAULT 'reference_only'"),
    ("effective_date", "effective_date TEXT"),
    ("sw_l1_code", "sw_l1_code TEXT"),
    ("sw_l1_name", "sw_l1_name TEXT"),
    ("sw_l2_code", "sw_l2_code TEXT"),
    ("sw_l2_name", "sw_l2_name TEXT"),
    ("sw_l3_code", "sw_l3_code TEXT"),
    ("sw_l3_name", "sw_l3_name TEXT"),
    ("sw_l1_index_code", "sw_l1_index_code TEXT"),
    ("sw_l2_index_code", "sw_l2_index_code TEXT"),
    ("sw_l3_index_code", "sw_l3_index_code TEXT"),
    *_ROW_META_COLUMNS,
)

_BITEMPORAL_TABLES: tuple[str, ...] = (
    "company_business_segments",
    "company_operating_facts",
    "company_value_chain_roles",
    "company_commodity_exposures",
)

_BITEMPORAL_COLUMNS: tuple[tuple[str, str], ...] = (
    ("business_regime_id", "business_regime_id TEXT"),
    ("knowledge_from", "knowledge_from TEXT"),
    ("knowledge_to", "knowledge_to TEXT"),
)

_SEGMENT_METRIC_COLUMNS: tuple[tuple[str, str], ...] = (
    ("segment_cost", "segment_cost REAL"),
    ("cost_share", "cost_share REAL"),
    ("profit_share", "profit_share REAL"),
    ("gross_margin", "gross_margin REAL"),
)

_EXPOSURE_LINEAGE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("fact_ids_json", "fact_ids_json TEXT NOT NULL DEFAULT '[]'"),
    ("mapping_ids_json", "mapping_ids_json TEXT NOT NULL DEFAULT '[]'"),
    ("assumption_ids_json", "assumption_ids_json TEXT NOT NULL DEFAULT '[]'"),
    ("direction_rule_id", "direction_rule_id TEXT"),
    ("build_policy_version", "build_policy_version TEXT"),
    ("build_policy_hash", "build_policy_hash TEXT"),
    ("component_lineage_hash", "component_lineage_hash TEXT"),
    ("legacy_compatibility_status", "legacy_compatibility_status TEXT"),
)


def create_research_schema(conn: sqlite3.Connection) -> int:
    """Create all tables, indexes, and triggers owned exclusively by ``research.db``."""
    return exec_ddl_statements(conn, RESEARCH_SCHEMA_DDL)


def migrate_research_schema(conn: sqlite3.Connection) -> None:
    """Apply idempotent additive migrations owned by ``research.db``."""
    ensure_columns(conn, "shareholder_snapshots", _ROW_META_COLUMNS)
    ensure_columns(conn, "industry_taxonomy", _TAXONOMY_MIGRATIONS)
    ensure_columns(conn, "industry_memberships", _MEMBERSHIP_MIGRATIONS)
    for table_name in ("risk_snapshots", "technical_indicator_latest"):
        ensure_columns(conn, table_name, _ROW_META_COLUMNS)
    rename_column_if_needed(
        conn,
        "industry_index_analysis_daily",
        "bargain_amount",
        "bargain_volume",
    )
    for table_name in _BITEMPORAL_TABLES:
        ensure_columns(conn, table_name, _BITEMPORAL_COLUMNS)
    ensure_columns(conn, "company_business_segments", _SEGMENT_METRIC_COLUMNS)
    for table_name in (
        "company_business_segments",
        "company_operating_facts",
        "company_value_chain_roles",
    ):
        ensure_column(conn, table_name, "supersedes_record_id", "supersedes_record_id TEXT")
    ensure_column(
        conn,
        "company_commodity_exposures",
        "supersedes_exposure_id",
        "supersedes_exposure_id TEXT",
    )
    exposure_columns = {
        str(row[1]): row
        for row in conn.execute("PRAGMA table_info(company_commodity_exposures)").fetchall()
    }
    lag_column = exposure_columns.get("lag_days")
    if lag_column is not None and int(lag_column[3] or 0) == 1:
        conn.execute(
            "ALTER TABLE company_commodity_exposures "
            "RENAME COLUMN lag_days TO lag_days_legacy_not_null"
        )
        conn.execute("ALTER TABLE company_commodity_exposures ADD COLUMN lag_days INTEGER")
        conn.execute(
            "UPDATE company_commodity_exposures SET lag_days = lag_days_legacy_not_null"
        )
    ensure_columns(conn, "company_commodity_exposures", _EXPOSURE_LINEAGE_COLUMNS)
    conn.execute(
        f"""
        CREATE VIEW IF NOT EXISTS {RESEARCH_LEGACY_VIEW_NAME} AS
        SELECT * FROM company_commodity_exposures
        WHERE component_lineage_hash IS NULL
           OR json_array_length(fact_ids_json) = 0
           OR json_array_length(mapping_ids_json) = 0
        """
    )
    for table_name in _BITEMPORAL_TABLES:
        conn.execute(
            f"""
            UPDATE {table_name}
            SET knowledge_from = data_available_date
            WHERE knowledge_from IS NULL
              AND data_available_date IS NOT NULL
            """
        )


RESEARCH_SCHEMA_OWNER = DomainSchemaOwner(
    domain="research",
    ddl=RESEARCH_SCHEMA_DDL,
    owned_tables=RESEARCH_TABLE_NAMES,
    migrate_fn=migrate_research_schema,
)

__all__ = [
    "RESEARCH_SCHEMA_DDL",
    "RESEARCH_SCHEMA_OWNER",
    "create_research_schema",
    "migrate_research_schema",
]
