'''
select *
from (select row_number() over
(PARTITION BY procedureid order by companyid,procedureid,
 cast(concat(year,'-',month,'-',day) as date) desc)
 as rownum,* from companyassignments) as a
where a.rownum = 1
'''

'''select p.id as procedureid,name as procedure_name, companyid,p.year,p.month,p.day from procedures  p inner join companyassignments_cleaned ca on p.id = ca.procedureid 

'''

'''select c.id as companyid,
c.name as company_name,
abbreviation, procedureid,procedure_name,ca.year,ca.month,ca.day from companies c left join companyassignments_pname ca on c.id =ca.companyid '''


'''
select 
 null as training_status,
procedure_name as parent,
procedure_name as activity_title,
 null as activity_code,
 null as activity_locale,
 null as external_id,
 null as facilitator_full_name,
 null as facilitator_last_name,
 null as facilitator_first_name,
 null as facilitator_uid,
trainingdate as training_start_date ,
trainingdate as training_end_date,
 null as est_duration,
 null as session_duration_sec,
result as user_score,
1 as passing_score,
 null as delivery_method,
trainingdate as subscription_activation_date ,
 null as subscription_cached_percent,
 null as subscription_cached_date ,
 null as subscription_group_key,
 null as subscription_start_date,
 null as subscription_end_date,
 null as subscription_credit_date ,
 null as subscription_status,
 null as subscription_type,
 null as goal_id,
 null as lp_goal_name ,
 null as lp_php_class,
 null as lp_plan_type,
 null as lp_archived,
 null as lp_status ,
 null as student_key,
 null as transcript_key,
 null as goal_key,
 null as subscription_key,
 null as course_req_key,
 null as course_type,
 null as credit_for_goal_key,
 null as course_key,
ca.procedureid as parent_key,
 null as facilitator_student_key,
 null as r_change_date,
 null as studentid,
 null as user_id,
 null as position_title,
 null as date_of_hire,
 null as date_of_termination,
abbreviation as user_worksite,
 null as user_groups,
 null as status_groups,
 null as pay_type_groups,
 null as time_type_groups,
 null as emp_type_groups,
 null as region_groups,
 null as sub_region_groups,
 null as div_groups,
 null as buss_unit_groups,
 null as dept_groups,
 null as job_code_groups,
 null as job_title_groups,
 null as job_class_groups,
 null as shift_groups,
 null as dynamic_groups,
 null as user_archived,
 null as user_validated,
 null as supervisor_full_name,
 null as pay_rate,
 null as supervisorid,
 null as supervisor_key,
 null as worksiteid,
 null as worksite_key,
 null as s_change_date,
t.year,
t.month,
t.day from traininglog t inner join companyassignments_completed ca on t.procedureid=ca.procedureid 
'''