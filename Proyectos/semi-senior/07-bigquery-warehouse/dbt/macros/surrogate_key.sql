{% macro generate_surrogate_key(columns) -%}
    TO_HEX(SHA256(CONCAT(
        {%- for col in columns -%}
            COALESCE(CAST({{ col }} AS STRING), '_null_')
            {%- if not loop.last %}, '|', {% endif -%}
        {%- endfor -%}
    )))
{%- endmacro %}
