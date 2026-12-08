-- AI pipeline SLA: at least 99% of reviews with text must be enriched.
-- Returns one row (= failure) only when coverage drops below 99%.
select
    count_if(has_text)                 as reviews_with_text,
    count_if(has_text and is_enriched) as enriched,
    round(100.0 * count_if(has_text and is_enriched) / count_if(has_text), 2) as coverage_pct
from {{ ref('fct_reviews') }}
having count_if(has_text and is_enriched) < 0.99 * count_if(has_text)