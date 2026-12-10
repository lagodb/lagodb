-- Text EXPLAIN helper that preserves plan shape while masking unstable
-- PostgreSQL and LagoDB metrics across PG15-PG18.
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
    ln text;
BEGIN
    SET LOCAL jit = off;
    FOR ln IN
        EXECUTE format(
            'EXPLAIN (ANALYZE %s, VERBOSE %s, COSTS %s, TIMING %s, SUMMARY OFF, BUFFERS OFF) %s',
            analyze_plan::text, verbose_plan::text, costs::text, timing::text, query)
    LOOP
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
            ln := regexp_replace(ln, '(Worker \w+ Peak Memory Bytes): \d+', '\1: N');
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
