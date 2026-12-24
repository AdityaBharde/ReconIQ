{% macro key(column) -%}
    to_hex(md5(to_utf8(cast({{ column }} as varchar))))
{%- endmacro %}
