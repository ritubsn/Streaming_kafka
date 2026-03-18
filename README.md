## Setup
#### Run
```bash
cd ~/Streaming_kafka/workshop
docker compose build
docker compose up -d
```


## Question 1 Redpanda version
```bash 
docker exec -it workshop-redpanda-1 rpk version
 ```

## Question 2 Sending data to Redpanda
#### Create topic
```bash
docker exec -it workshop-redpanda-1 rpk topic create green-trips 
```
#### Run Producer
```bash
python src/producers/producer_green.py
```

## Question 3 Consumer - trip distance
#### Run Consumer
```bash
python src/consumers/consumer_green.py
```

## PyFlink
## Question 4 Tumbling window - pickup location
#### Create PostgreSQL tables first
```bash
docker exec -it workshop-postgres-1 psql -U postgres -d postgres -c "
DROP TABLE IF EXISTS q4_pu_window;
CREATE TABLE q4_pu_window (
    window_start TIMESTAMP,
    pulocationid INTEGER,
    num_trips BIGINT
);
"
```
#### Create the Flink job
###### "~/Streaming_kafka/workshop/src/job/q4_green_trips.py"

#### Submit the job
```bash
docker exec -it workshop-jobmanager-1 flink run -py /opt/src/job/q4_green_trips.py
```

#### Query the result
```bash
docker exec -it workshop-postgres-1 psql -U postgres -d postgres -c "
SELECT pulocationid, num_trips
FROM q4_pu_window
ORDER BY num_trips DESC
LIMIT 3;
"
```


### Question 5 Session window - longest streak
#### Create the PostgreSQL tabl
```bash 
docker exec -it workshop-postgres-1 psql -U postgres -d postgres -c "
DROP TABLE IF EXISTS q5_session_window;
CREATE TABLE q5_session_window (
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    pulocationid INTEGER,
    num_trips BIGINT
);
"
```

#### Create the Flink job file
##### ~/Streaming_kafka/workshop/src/job/q5_green_trips.py

#### Run the Flink job
```bash 
docker exec -it workshop-jobmanager-1 flink run -py /opt/src/job/q5_green_trips.py
 ```
#### Query the result
```bash
docker exec -it workshop-postgres-1 psql -U postgres -d postgres -c "
SELECT pulocationid, num_trips
FROM q5_session_window
ORDER BY num_trips DESC
LIMIT 5;
"
```

### Question 6 Tumbling window - largest tip
#### Create the Postgres table
```bash
docker exec -it workshop-postgres-1 psql -U postgres -d postgres -c "
DROP TABLE IF EXISTS q6_tip_window;
CREATE TABLE q6_tip_window (
    window_start TIMESTAMP,
    total_tip DOUBLE PRECISION
);
"
```
#### Create the Flink job
##### ~/Streaming_kafka/workshop/src/job/q6_green_trips.py

#### Run the job
```bash 
docker exec -it workshop-jobmanager-1 flink run -py /opt/src/job/q6_green_trips.py
```
#### Query the result
```bash 
docker exec -it workshop-postgres-1 psql -U postgres -d postgres -c "
SELECT window_start, total_tip
FROM q6_tip_window
ORDER BY total_tip DESC
LIMIT 5;
"
```
