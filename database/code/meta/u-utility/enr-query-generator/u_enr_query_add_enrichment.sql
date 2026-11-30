CREATE OR REPLACE FUNCTION meta.u_enr_query_add_enrichment(in_enr meta.enrichment)
 RETURNS int -- returns meta.query_element.id
 LANGUAGE plpgsql
AS $function$
DECLARE
v_element_id int;
v_parent_element_ids int[] := ARRAY[]::int[];
v_agg meta.enrichment_aggregation;
v_parameter meta.enrichment_parameter;
v_parameter_expression text;
v_unique_raw_name text;
v_expression text;
v_ret_element_id int;
v_sub_source_id int;
v_ss_query text;
v_table_alias text = 'T' || in_enr.source_id;
v_transform_list text;
v_sibling_enrichment_dependencies int[];
v_error text;
v_managed_history boolean;
v_managed_type text;
v_row_delete_expression text;
v_managed_value_alias text;

BEGIN

SELECT e.id INTO v_element_id
FROM elements e
WHERE e.type = 'enrichment' AND e.attribute_id = in_enr.enrichment_id AND e.container_source_id = in_enr.source_id;

IF v_element_id IS NOT NULL THEN
    -- enrichment already has been added - return element id
    RETURN v_element_id;
END IF;

RAISE DEBUG 'Adding enrichment %', to_json(in_enr);
v_error = meta.u_validate_expression_parameters(in_enr);
PERFORM meta.u_assert(v_error = '', 'Invalid rule: ' || v_error);
IF in_enr.validation_type_code IN ('R','L') AND in_enr.validation_config IS NULL THEN
    RAISE EXCEPTION 'Generated validation requires configuration and parameter mappings';
END IF;
IF in_enr.validation_config IS NOT NULL THEN
    PERFORM meta.u_assert(in_enr.rule_type_code = 'V'
        AND in_enr.validation_type_code = meta.u_validation_config_type(in_enr.validation_config)
        AND in_enr.keep_current_flag AND in_enr.window_function_flag AND NOT in_enr.unique_flag,
        'Invalid generated validation settings');
    PERFORM meta.u_assert(meta.u_validation_expression_matches(in_enr.source_id,in_enr.validation_config,
        (SELECT json_agg(to_jsonb(ep)||jsonb_build_object('id',ep.enrichment_parameter_id))
         FROM meta.enrichment_parameter ep WHERE ep.parent_enrichment_id=in_enr.enrichment_id),in_enr.validation_type_code,
         meta.u_construct_enrichment_expression(in_enr.enrichment_id)),
        'Validation expression does not match its mappings; re-save the rule');
END IF;
v_expression := in_enr.expression_parsed;
PERFORM meta.u_assert( v_expression IS NOT NULL, 'expression_parsed is NULL for enrichment=' || to_json(in_enr));

-- Managed values are resolved before dependent rules. The latest append-only
-- event overrides the calculated value; an explicit NULL remains distinct from
-- clearing an override. Delete/restore events derive a separate read-only
-- steward-delete flag, leaving approval independent and user-editable.
SELECT s.managed_data_history_flag
INTO v_managed_history
FROM meta.source s
WHERE s.source_id = in_enr.source_id;

IF in_enr.rule_type_code = 'O' AND COALESCE(v_managed_history, false) THEN
    SELECT at.hive_ddl_type
    INTO v_managed_type
    FROM meta.attribute_type at
    WHERE lower(at.hive_type) = lower(in_enr.datatype);
    v_managed_type := COALESCE(v_managed_type, in_enr.datatype);
    v_managed_value_alias := 'MDV_' || in_enr.enrichment_id;

    v_row_delete_expression := 'MDR_' || in_enr.source_id || '.s_key IS NOT NULL';

    v_expression := format(
        'CASE %s WHEN %s.s_key IS NOT NULL THEN CASE WHEN %s.explicit_null THEN CAST(NULL AS %s) ELSE CAST(%s.value_text AS %s) END ELSE (%s) END',
        CASE
            WHEN lower(in_enr.attribute_name) = 's_override_delete_flag'
            THEN 'WHEN ' || v_row_delete_expression || ' THEN true'
            ELSE ''
        END,
        v_managed_value_alias,
        v_managed_value_alias,
        v_managed_type,
        v_managed_value_alias,
        v_managed_type,
        v_expression
    );
END IF;
-- Process aggregate parameters
-- a.expression := AVG(P_<parameter_id1> + P_<parameter_id2> + ... 
-- + A_<aggregation_id1> + A_<aggregation_id2> ...
FOR v_agg IN 
    SELECT * 
    FROM meta.enrichment_aggregation a
    WHERE a.enrichment_id = in_enr.enrichment_id
    LOOP
        -- Attribute from another source: add parent TRANSIT element
        v_parent_element_ids := v_parent_element_ids || meta.u_enr_query_add_transit(v_agg, in_enr.source_id); 
        -- update expression
        -- this assumes that transit element will be on earlier CTE level
        -- if enrichment and transit are going to be on the same level, replace T.TA_... expression with transit element expression
        v_expression := replace(v_expression,'A<' || v_agg.enrichment_aggregation_id || '>', 
        v_table_alias || '.TA_' || v_agg.enrichment_id || '_' || v_agg.enrichment_aggregation_id );

    END LOOP;
-- Process enrichment_parameters 
FOR v_parameter IN 
    SELECT *
    FROM meta.enrichment_parameter p
    WHERE p.parent_enrichment_id  = in_enr.enrichment_id AND p.aggregation_id IS NULL
    LOOP
        IF  v_parameter.source_id = in_enr.source_id AND v_parameter.self_relation_container IS NULL  THEN
                    v_parent_element_ids := v_parent_element_ids || meta.u_enr_query_add_this_source_element(v_parameter);

            v_parameter_expression := v_table_alias || '.' || meta.u_enr_query_get_enrichment_parameter_name(v_parameter);

            -- DBR 18 can move a pass-through alias into the COUNT window while
            -- leaving its shuffle/sort partitioned by the now-unavailable alias.
            -- For canonical coupled uniqueness only, use the identical raw value.
            -- Keep the parent dependency above and the saved rule mappings intact.
            IF meta.u_lakehouse_platform() = 'databricks'
               AND in_enr.rule_type_code = 'V' AND in_enr.validation_type_code = 'U'
               AND in_enr.expression_parsed IN ('COUNT(1) OVER (PARTITION BY P<1>) = 1',
                   meta.u_unique_validation_expression('P<1>')) THEN
                IF v_parameter.enrichment_parameter_id = 1 AND v_parameter.type = 'enrichment'
                   AND in_enr.parent_enrichment_id = v_parameter.enrichment_id
                   AND COALESCE(cardinality(v_parameter.source_relation_ids), 0) = 0
                   AND (SELECT count(*) FROM meta.enrichment_parameter
                        WHERE parent_enrichment_id = in_enr.enrichment_id) = 1 THEN
                    SELECT ra.column_alias INTO v_unique_raw_name
                    FROM meta.enrichment parent
                    JOIN meta.enrichment_parameter rp ON rp.parent_enrichment_id = parent.enrichment_id
                    JOIN meta.raw_attribute ra ON ra.raw_attribute_id = rp.raw_attribute_id
                        AND ra.source_id = parent.source_id
                    JOIN elements pe ON pe.type = 'enrichment' AND pe.attribute_id = parent.enrichment_id
                        AND pe.container_source_id = in_enr.source_id
                    WHERE parent.enrichment_id = v_parameter.enrichment_id
                        AND parent.source_id = in_enr.source_id AND parent.active_flag AND parent.unique_flag
                        AND parent.rule_type_code = 'E' AND NOT parent.window_function_flag
                        AND parent.validation_config IS NULL
                        AND NULLIF(parent.cast_datatype, '') IS NULL
                        AND parent.datatype = ra.data_type
                        AND parent.datatype_schema IS NOT DISTINCT FROM ra.datatype_schema
                        AND rp.type = 'raw' AND rp.source_id = in_enr.source_id
                        AND rp.self_relation_container IS NULL AND rp.aggregation_id IS NULL
                        AND COALESCE(cardinality(rp.source_relation_ids), 0) = 0
                        AND btrim(parent.expression_parsed) = 'P<' || rp.enrichment_parameter_id || '>'
                        AND (SELECT count(*) FROM meta.enrichment_parameter
                             WHERE parent_enrichment_id = parent.enrichment_id) = 1
                        AND NOT EXISTS(SELECT 1 FROM meta.enrichment_aggregation
                                       WHERE enrichment_id = parent.enrichment_id)
                        -- The actual compiled parent must also be a raw reference;
                        -- this excludes persisted values, overrides and implicit casts.
                        AND pe.expression = v_table_alias || '.' || ra.column_alias
                        AND pe.data_type IS NULL;
                    IF v_unique_raw_name IS NOT NULL THEN
                        v_parameter_expression := v_table_alias || '.' || v_unique_raw_name;
                    END IF;
                END IF;
            END IF;

            v_expression := replace(v_expression,'P<' || v_parameter.enrichment_parameter_id || '>',
                v_parameter_expression);
        ELSEIF (v_parameter.source_id <> in_enr.source_id OR v_parameter.self_relation_container IS NOT NULL) THEN
            -- Attribute from another source: add parent TRANSIT element
            v_parent_element_ids := v_parent_element_ids || meta.u_enr_query_add_transit(v_parameter, in_enr.source_id); 
            -- update expression
            -- this assumes that transit element will be on earlier CTE level
            -- if enrichment and transit are going to be on the same level, replace T.TP_... expression with transit element expression
            v_expression := replace(v_expression,'P<' || v_parameter.enrichment_parameter_id || '>', 
            v_table_alias ||  '.TP_' || v_parameter.parent_enrichment_id || '_' || v_parameter.enrichment_parameter_id  );
        END IF;
    END LOOP;

    IF in_enr.rule_type_code = 'S' THEN
        -- generate sub-source query and update the expression
        v_sub_source_id := meta.u_get_enrichment_sub_source(in_enr);
        v_ss_query := meta.u_enr_query_generate_query(v_sub_source_id, 'sub-source');
        IF v_ss_query != '' THEN -- don't generate query when no rule exist in sub-source
            IF EXISTS(SELECT 1 FROM elements e WHERE e.type like 'transit%' AND v_sub_source_id = ANY(e.container_source_ids) ) THEN
                -- sub-source transits exist, generate TRANSFORM expression
                v_transform_list := COALESCE((SELECT string_agg( 'X.' || e.alias, ', ') 
                    FROM elements e WHERE e.container_source_id = v_sub_source_id AND e.type = 'raw'), '');

                -- Add sub-source transits
                v_transform_list := v_transform_list || COALESCE(', ' || (SELECT string_agg( 
                        CASE WHEN e.container_source_id = in_enr.source_id 
                            THEN e.expression || ' ' || e.alias --this is the transit origin source
                            ELSE v_table_alias || '.' || e.alias -- pass-through
                        END 
                        ,', ') 
                    FROM elements e WHERE e.type like 'transit%' AND v_sub_source_id = ANY(e.container_source_ids)
                ),'');

                v_expression := '(' || replace(v_ss_query, 'FROM input', 
                    format('FROM inline(TRANSFORM(%s, X -> struct(%s)))', v_expression, v_transform_list)) || ')';

                -- find all sibling sub-source rules that contain attributes used by enrichments in this sub-source
                -- in other words, scan all enrichment parameters in this sub-source, get list of their sources,
                -- keep ones that are sibling sub-source, return list of sub-source enrichments for those sub-sources
                -- TODO: make this recursive, allowing multiple sub-source traversal

                SELECT COALESCE(array_agg(meta.u_enr_query_add_enrichment(se)),'{}'::int[])
                INTO v_sibling_enrichment_dependencies
                FROM meta.enrichment e -- sub-source enrichments
                JOIN meta.enrichment_parameter ep ON e.enrichment_id = ep.parent_enrichment_id
                JOIN meta.source s ON ep.source_id = s.source_id AND s.connection_type = 'sub_source' -- enrichment parameters pointing to sub-sources
                JOIN meta.enrichment se ON se.enrichment_id = s.sub_source_enrichment_id -- parent enrichments of those sub-sources
                WHERE e.source_id = v_sub_source_id AND se.source_id = in_enr.source_id AND se.enrichment_id != in_enr.enrichment_id;

                RAISE DEBUG 'Adding sibling sub-source enrichment parents % to enrichment %', v_sibling_enrichment_dependencies, in_enr;

                v_parent_element_ids := v_parent_element_ids || v_sibling_enrichment_dependencies;

            ELSE -- no sub-source transits, generate simple inline        
                v_expression := '(' || replace(v_ss_query, 'FROM input', format('FROM inline(%s)', v_expression)) || ')';
            END IF;
        END IF;

    END IF;

-- We now have now added all parents of enrichment
-- Inserting the enrichment record

    WITH cte AS (
    INSERT INTO elements ( type, expression, alias, attribute_id, parent_ids, data_type, container_source_id)
    VALUES ( 'enrichment', v_expression, in_enr.attribute_name, in_enr.enrichment_id, v_parent_element_ids,
            --Check for explicit casts or numeric/decimal types that need to be cast to 38,12
     CASE WHEN NULLIF(in_enr.cast_datatype,'') IS NOT NULL THEN 
        (SELECT at.hive_ddl_type FROM meta.attribute_type at WHERE at.hive_type = in_enr.cast_datatype)
     WHEN in_enr.datatype = 'decimal' THEN
        (SELECT at.hive_ddl_type FROM meta.attribute_type at WHERE at.hive_type = in_enr.datatype)
     END
     , in_enr.source_id )
    RETURNING id )
    SELECT id INTO v_ret_element_id
    FROM cte;

RETURN v_ret_element_id;        
END;

$function$;
