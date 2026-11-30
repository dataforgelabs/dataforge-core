-- Core-only installations use Databricks. Cloud deployment replaces this literal.
CREATE OR REPLACE FUNCTION meta.u_lakehouse_platform()
RETURNS text
LANGUAGE sql
IMMUTABLE PARALLEL SAFE
AS $function$ SELECT 'databricks'::text $function$;
