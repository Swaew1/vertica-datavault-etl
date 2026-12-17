INSERT INTO dwh.l_user_group_activity (hk_l_user_group_activity,hk_user_id,hk_group_id,load_dt,load_src)
SELECT DISTINCT
    hash(hu.hk_user_id, hg.hk_group_id) AS hk_l_user_group_activity,
    hu.hk_user_id,
    hg.hk_group_id,
    now() AS load_dt,
    's3' AS load_src
FROM staging.group_log AS gl
LEFT JOIN dwh.h_users AS hu
    ON gl.user_id = hu.user_id
LEFT JOIN dwh.h_groups AS hg
    ON gl.group_id = hg.group_id
WHERE hu.hk_user_id IS NOT NULL
  AND hg.hk_group_id IS NOT NULL;