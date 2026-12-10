package migrator

const migration_37 = `ALTER TABLE <SCHEMA_PLACEHOLDER>.sk_analysis_result_control_result_relations ADD COLUMN created_at timestamp NOT NULL DEFAULT timezone('utc', now());
ALTER TABLE <SCHEMA_PLACEHOLDER>.sk_analysis_result_control_result_relations ADD COLUMN modified_at TIMESTAMP;
ALTER TABLE <SCHEMA_PLACEHOLDER>.sk_analysis_result_reagent_relations ADD COLUMN is_processed BOOL NOT NULL DEFAULT FALSE;
ALTER TABLE <SCHEMA_PLACEHOLDER>.sk_analysis_result_reagent_relations ADD COLUMN created_at timestamp NOT NULL DEFAULT timezone('utc', now());
ALTER TABLE <SCHEMA_PLACEHOLDER>.sk_analysis_result_reagent_relations ADD COLUMN modified_at TIMESTAMP;
ALTER TABLE <SCHEMA_PLACEHOLDER>.sk_reagent_control_result_relations ADD COLUMN created_at timestamp NOT NULL DEFAULT timezone('utc', now());
ALTER TABLE <SCHEMA_PLACEHOLDER>.sk_reagent_control_result_relations ADD COLUMN modified_at TIMESTAMP;
`
