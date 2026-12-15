{{
    config(
        materialized='view',
    )
}}

-- One row per non-deleted occurrence of an AD ad broadcast in a slot of the dbt var ad_sponsorship_rules (see
-- macros/sponsorship_slot.sql): a sponsorship, left out of analytics.publicites. The same spot broadcast elsewhere
-- stays an ad. For the audit of the rule only (a view): publicites applies the macro itself.
SELECT
    o.id AS occurrence_id,
    o.ad_id,
    o.channel_name,
    o.occurrence_date
FROM {{ source('advertising', 'ad_occurrence') }} o
JOIN {{ source('advertising', 'ad') }} a ON a.id = o.ad_id
WHERE a.fragment_type = 'AD'
  AND o.deleted_at IS NULL
  AND {{ sponsorship_slot('o.channel_name', 'o.occurrence_date') }}
