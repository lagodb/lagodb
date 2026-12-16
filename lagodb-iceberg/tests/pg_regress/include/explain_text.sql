-- Text EXPLAIN helper that preserves plan shape while masking unstable
-- PostgreSQL and LagoDB metrics and pure PG15-PG18 EXPLAIN wording
-- differences (InitPlan returns/$N references, EXISTS(SubPlan N) vs.
-- (SubPlan N), and PG18 named WindowAgg lines).
CREATE FUNCTION pg_temp.explain_text(
    query text,
    analyze_plan boolean DEFAULT false,
    verbose_plan boolean DEFAULT false,
    costs boolean DEFAULT false,
    timing boolean DEFAULT false,
    mask_local_memory boolean DEFAULT false
) RETURNS SETOF text
LANGUAGE plpgsql AS $$
DECLARE
    lines text[] := ARRAY[]::text[];
    ln text;
    m text[];
    initplan_vars text[] := ARRAY[]::text[];
    initplan_refs text[] := ARRAY[]::text[];
    offload_indent int := NULL;
    indent int;
    i int;
BEGIN
    SET LOCAL jit = off;
    FOR ln IN
        EXECUTE format(
            'EXPLAIN (ANALYZE %s, VERBOSE %s, COSTS %s, TIMING %s, SUMMARY OFF, BUFFERS OFF) %s',
            analyze_plan::text, verbose_plan::text, costs::text, timing::text, query)
    LOOP
        lines := array_append(lines, ln);
        m := regexp_match(ln, 'InitPlan (\d+) \(returns (\$[0-9]+)\)');
        IF m IS NOT NULL THEN
            initplan_vars := array_append(initplan_vars, m[2]);
            initplan_refs := array_append(initplan_refs, format('(InitPlan %s).col1', m[1]));
        END IF;
    END LOOP;

    FOREACH ln IN ARRAY lines LOOP
        IF ln ~ '^\s*Window: w\d+ AS \(' THEN
            CONTINUE;
        END IF;
        ln := regexp_replace(ln, '\mOVER w\d+\M', 'OVER (?)', 'g');
        ln := regexp_replace(ln, '(InitPlan \d+) \(returns [^)]+\)', '\1');
        ln := regexp_replace(ln, 'EXISTS\(SubPlan (\d+)\)', '(SubPlan \1)', 'g');

        indent := length(ln) - length(ltrim(ln, ' '));
        IF ln ~ '^\s*(->  )?Custom Scan \(LagoDB Query Offload\)' THEN
            offload_indent := indent;
        ELSIF offload_indent IS NOT NULL
          AND (indent <= offload_indent OR ln ~ '^\s*(InitPlan|SubPlan|CTE) ') THEN
            offload_indent := NULL;
        END IF;

        IF offload_indent IS NULL AND array_length(initplan_vars, 1) IS NOT NULL THEN
            FOR i IN 1..array_length(initplan_vars, 1) LOOP
                ln := regexp_replace(
                    ln,
                    '\' || initplan_vars[i] || '(?![0-9])',
                    initplan_refs[i],
                    'g');
            END LOOP;
        END IF;

        IF costs THEN
            ln := regexp_replace(ln, 'cost=\d+\.\d\d\.\.\d+\.\d\d', 'cost=N..N');
            ln := regexp_replace(ln, 'width=\d+', 'width=N');
            ln := regexp_replace(ln, '(Estimated Bytes Read): [1-9][0-9]* bytes', '\1: N bytes');
            ln := regexp_replace(ln, '(Provider Startup Cost): \d+\.\d\d', '\1: N');
        END IF;
        IF analyze_plan THEN
            ln := regexp_replace(ln, 'actual rows=\d+(?:\.\d+)? loops=\d+',
                                 'actual rows=N loops=N');
            ln := regexp_replace(ln, '\m\d+kB', 'NkB', 'g');
            ln := regexp_replace(ln, '(Worker \w+ Peak Memory Bytes): [1-9][0-9]*', '\1: N');
            IF mask_local_memory THEN
                ln := regexp_replace(ln, '(Local Engine Peak Memory Bytes): [1-9][0-9]*',
                                     '\1: N');
            END IF;
            IF timing THEN
                ln := regexp_replace(ln, '\d+\.\d+ ms', 'N ms', 'g');
            END IF;
        END IF;
        RETURN NEXT ln;
    END LOOP;
END;
$$;

-- JSON EXPLAIN helper (as in PostgreSQL join_hash.sql) for physical operator
-- runtime metrics or exact cost comparisons where text EXPLAIN would bloat or
-- mask the asserted properties.
CREATE FUNCTION pg_temp.explain_json(
    query text,
    options text DEFAULT 'ANALYZE, VERBOSE, COSTS OFF, TIMING OFF, SUMMARY OFF'
) RETURNS jsonb
LANGUAGE plpgsql AS $$
DECLARE
    plan jsonb;
    option_list text;
BEGIN
    option_list := CASE
        WHEN options IS NULL OR btrim(options) = '' THEN 'FORMAT JSON'
        ELSE options || ', FORMAT JSON'
    END;
    EXECUTE format('EXPLAIN (%s) %s', option_list, query) INTO plan;
    RETURN plan;
END;
$$;
