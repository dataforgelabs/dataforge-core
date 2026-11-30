-- Core-only configuration has no catalog; cloud deployment installs its literal.
CREATE OR REPLACE FUNCTION meta.u_datalake_database()
RETURNS text
LANGUAGE sql
IMMUTABLE PARALLEL SAFE
AS $function$ SELECT NULL::text $function$;
