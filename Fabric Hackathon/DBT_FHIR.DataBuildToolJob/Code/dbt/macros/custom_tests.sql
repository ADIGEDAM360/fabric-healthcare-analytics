-- ── Great Expectations Test 1: Value Between (Age & Amount) ───────────
{% test expect_column_values_to_be_between(model, column_name, min_value, max_value) %}
SELECT *
FROM {{ model }}
WHERE {{ column_name }} IS NOT NULL
  AND ({{ column_name }} < '{{ min_value }}' OR {{ column_name }} > '{{ max_value }}')
{% endtest %}

-- ── Great Expectations Test 2: State Code Length / Format ─────────────
{% test expect_column_state_code(model, column_name) %}
SELECT *
FROM {{ model }}
WHERE {{ column_name }} IS NOT NULL
  AND LEN(TRIM({{ column_name }})) != 2
{% endtest %}
