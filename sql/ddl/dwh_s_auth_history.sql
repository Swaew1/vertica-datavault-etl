CREATE TABLE dwh.s_auth_history (
	hk_l_user_group_activity int NOT NULL CONSTRAINT fk_s_auth_history_l_user_group_activity REFERENCES dwh.l_user_group_activity(hk_l_user_group_activity),
	user_id_from int, 
	event varchar(10), 
	event_dt datetime, 
	load_dt datetime, 
	load_src varchar(20)
)
ORDER BY load_dt
segmented BY hk_l_user_group_activity ALL nodes 
PARTITION BY load_dt::date
GROUP BY calendar_hierarchy_day(load_dt::date, 3, 2);