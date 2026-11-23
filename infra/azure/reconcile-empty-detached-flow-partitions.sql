DO $reconcile$
DECLARE
    candidate record;
    has_rows boolean;
BEGIN
    FOR candidate IN
        SELECT
            namespace.nspname AS schema_name,
            relation.relname AS table_name,
            CASE
                WHEN relation.relname LIKE 'option_flow_clusters_p%'
                    THEN 'rt.option_flow_clusters'
                WHEN relation.relname LIKE 'option_flow_events_p%'
                    THEN 'rt.option_flow_events'
            END AS policy_relation
        FROM pg_class AS relation
        JOIN pg_namespace AS namespace
          ON namespace.oid = relation.relnamespace
        WHERE namespace.nspname = 'rt'
          AND relation.relkind = 'r'
          AND NOT relation.relispartition
          AND relation.relname ~ '^option_flow_(clusters|events)_p[0-9]{8}$'
        ORDER BY relation.relname
    LOOP
        IF NOT EXISTS (
            SELECT 1
            FROM rt.partition_policies AS policy
            WHERE policy.relation_name = candidate.policy_relation
              AND policy.retention_class = 'ARCHIVE_FIRST'
              AND policy.requires_archive
        ) THEN
            RAISE EXCEPTION
                'detached table % has no ARCHIVE_FIRST policy',
                candidate.table_name;
        END IF;

        EXECUTE format(
            'SELECT EXISTS (SELECT 1 FROM %I.%I LIMIT 1)',
            candidate.schema_name,
            candidate.table_name
        ) INTO has_rows;
        IF has_rows THEN
            RAISE EXCEPTION
                'refusing to drop non-empty detached table %',
                candidate.table_name;
        END IF;

        EXECUTE format(
            'DROP TABLE %I.%I',
            candidate.schema_name,
            candidate.table_name
        );
        RAISE NOTICE 'dropped empty detached table %', candidate.table_name;
    END LOOP;
END
$reconcile$;
