Create database movies;

use movies;

Create table if not exists Movie_Bookings(
  booking_id string,
  customer_id string,
  movie_id string,
  booking_date timestamp,
  status string,
  ticket_count int,
  ticket_price numeric(10,2)
);

Create or replace stream Change_Data_Stream
on table Movie_Bookings

--The below stream will capture cdc events happening on the movie_bookings table..


select * from CHANGE_DATA_STREAM


create table if not exists movie_data_cdc_events(
booking_id string,
  customer_id string,
  movie_id string,
  booking_date timestamp,
  status string,
  ticket_count int,
  ticket_price numeric(10,2),
  change_type string,
  isupdate boolean,
  change_timestamp timestamp
)

desc stream change_data_stream

--To insert the cdc events into a table via a task..

Create task if not exists Load_Change_Data 
Warehouse='Compute_wh'
Schedule='1 minutes'

as 

Insert into movie_data_cdc_events 

select BOOKING_ID,CUSTOMER_ID,MOVIE_ID,
BOOKING_DATE,STATUS,TICKET_COUNT,
TIKCET_PRICE,METADATA$ACTION,METADATA$ISUPDATE,
current_timestamp()

from change_data_stream



select * from movie_data_cdc_events

--To create a dynamic table which refreshes based on the refresh of the downstream dynamic tables' refresh

create or replace dynamic table  movie_data_latest_changes
target_lag=downstream
warehouse="COMPUTE_WH"

as
select booking_id,customer_id,movie_id,
booking_date,status,ticket_count,
tikcet_price,max(change_timestamp) latest_timestamp

from movie_data_cdc_events

where change_type in ('INSERT','DELETE')

Group by booking_id,customer_id,movie_id,
booking_date,status,ticket_count,
tikcet_price

select * from movie_data_latest_changes

--To create a dyanamic table which refers the above dynamic table and performs aggregation to determine revenue,tickets_sold etc

create or replace dynamic table movie_profits_cancellations
warehouse="COMPUTE_WH"
target_lag=downstream
as 

select movie_id,
count(customer_id) no_of_bookings,
sum(Case when status='completed' then ticket_count else 0 end) total_tickets_sold,
sum(Case when status='completed' then tikcet_price * ticket_count
else 0 end) total_revenue,
sum(case when status='cancelled' then 1 else 0 end) total_no_of_cancellations
from  movie_data_latest_changes

group by movie_id


show dynamic tables

--This gives us an idea about the tasks which are currently running
select * from table(information_schema.task_history(task_name =>'Load_Change_Data'))
order by scheduled_time desc;

select * from table(information_schema.task_history(task_name =>'load_movie_profits'))
order by scheduled_time desc;


--To refresh the dynamic table movie_profits_cancellations through a task, which in turn will trigger 
--refresh of movie_data_latest_changes dynamic table.
create task if not exists load_movie_profits 
warehouse='COMPUTE_WH'
schedule='2 minutes'

as 

ALTER DYNAMIC TABLE movie_profits_cancellations REFRESH

show tasks
select * from movie_bookings

select * from CHANGE_DATA_STREAM

select * from movie_data_cdc_events

select * from movie_data_latest_changes;

select * from movie_profits_cancellations;



--Once, we insert the data in our raw movie_bookings table , we will have data coming in our stream which will in 
--turn populate the movie_data_cdc_events table through a scheduled task.
insert into movie_bookings 
values('b001','c001','m011','2025-09-20 14:18:34','booked',2,'70.50'),
('b002','c054','m011','2025-09-20 14:34:33','booked',1,'35.25'),
('b003','c001','m045','2025-09-21 14:18:34','booked',3,'105.50'),
('b004','c025','m023','2025-09-21 20:18:34','booked',5,'300.50'),
('b005','c025','m011','2025-09-21 22:56:34','booked',2,'70.50')


--This will add one 'INSERT' and 'DELETE' type cdc records in our stream and movie_data_cdc_events table
update  movie_bookings

set status='completed' where booking_id='b005'




alter task load_movie_profits suspend;

alter task load_change_data suspend;