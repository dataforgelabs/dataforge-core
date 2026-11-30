-- Persisted on parent-rule save. NULL is explicitly non-unique on Databricks;
-- the extra partition key prevents repeated NULLs forming a single hot group.
CREATE OR REPLACE FUNCTION meta.u_unique_validation_expression(in_attribute text)
RETURNS text LANGUAGE plpgsql AS $function$
BEGIN
    IF meta.u_lakehouse_platform() = 'databricks' THEN
        RETURN in_attribute || ' IS NOT NULL AND COUNT(1) OVER (PARTITION BY '
            || in_attribute || ', CASE WHEN ' || in_attribute
            || ' IS NULL THEN monotonically_increasing_id() END) = 1';
    END IF;
    RETURN 'COUNT(1) OVER (PARTITION BY ' || in_attribute || ') = 1';
END;
$function$;
