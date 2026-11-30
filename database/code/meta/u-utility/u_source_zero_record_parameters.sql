-- Persist the creation/import default without replacing an explicit choice.
CREATE OR REPLACE FUNCTION meta.u_source_zero_record_parameters(in_parameters jsonb, in_default boolean)
RETURNS jsonb
LANGUAGE sql IMMUTABLE
AS $function$
    SELECT COALESCE(NULLIF(in_parameters, 'null'::jsonb), '{}'::jsonb)
        || jsonb_build_object('process_zero_record_inputs',
            COALESCE(NULLIF(in_parameters->'process_zero_record_inputs', 'null'::jsonb), to_jsonb(in_default)));
$function$;
