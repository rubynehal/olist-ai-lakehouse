select
    r.review_id,
    r.order_id,
    o.customer_id,
    cast(date_format(r.review_creation_date, 'yyyyMMdd') as int) as review_date_key,
    r.review_score,
    r.review_comment_title,
    r.review_comment_message,
    (r.review_comment_title is not null or r.review_comment_message is not null) as has_text,
    e.review_en,
    e.sentiment,
    e.sentiment_score,
    e.complaint_topic,
    e.prompt_version,
    e.review_id is not null as is_enriched
from {{ source('silver', 'order_reviews') }} r
left join {{ source('silver', 'reviews_enriched') }} e
    using (review_id, order_id)
left join {{ source('silver', 'orders') }} o
    using (order_id)