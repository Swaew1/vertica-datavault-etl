INSERT INTO dwh.s_auth_history (
    hk_l_user_group_activity,
    user_id_from,
    event,
    event_dt,
    load_dt,
    load_src
)
SELECT
    luga.hk_l_user_group_activity,
    gl.user_id_from,
    gl.event,
    gl.datetime AS event_dt,
    now() AS load_dt,
    's3' AS load_src
FROM staging.group_log AS gl
LEFT JOIN dwh.h_groups AS hg
    ON gl.group_id = hg.group_id
LEFT JOIN dwh.h_users AS hu
    ON gl.user_id = hu.user_id
LEFT JOIN dwh.l_user_group_activity AS luga
    ON hg.hk_group_id = luga.hk_group_id
   AND hu.hk_user_id = luga.hk_user_id
WHERE luga.hk_l_user_group_activity IS NOT NULL;