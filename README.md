Target 
- produce 20M data per minute 
- API search in 20M data with search function with java spring 
- consume 20M data per minute and batch processing (kafka + batch update or spring batch)
to update to the database (postgree or mongodb or cassandra)
- consume with Flink 
- set up APM with kibana
- so sánh hiệu năng + ảnh hưởng lên performance của postgres khi quét 20M dữ liệu của cronjob xử lý theo batch và Debezium (CDC)
- imple SSTable, LSM tree của cassandra 
- impl websocket + SSE, see how it works in real project


30/5/2026 : done setup kibana + sink postgree + elastic search 
![img.png](img.png)
![img_1.png](img_1.png)
![img_2.png](img_2.png)

step 1 : docker compose up -d
step 2 : mvn clean && mvn package
step 3 : docker cp target/FlinkCommerce-1.0-SNAPSHOT.jar flink-jobmanager:/tmp/FlinkCommerce.jar
step 4 : submit job
- run with 1 job
docker exec -it flink-jobmanager flink run -c FlinkCommerce.DataStreamJob /tmp/FlinkCommerce.jar
- run with 3 parallel:
docker exec -it flink-jobmanager flink run -p 3 -c FlinkCommerce.DataStreamJob /tmp/FlinkCommerce.jar

- create topic in kafka :
docker exec -it broker kafka-topics --create   --topic financial_transactions   --bootstrap-server broker:29092   --partitions 1   --replication-factor 1

- run ui-kafka :
docker run -d --name kafka-ui   -p 8080:8080   --network flinkcommerce_default   -e KAFKA_CLUSTERS_0_NAME=Local-Cluster   -e KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=broker:29092   provectuslabs/kafka-ui:latest



kibana : http://localhost:5601/
flink : http://localhost:8081/#/overview
ui-kafka : http://localhost:8080/


gen data :
- cd SalesTransactionGenerator/
- python3 -m venv env
- source env/bin/activate
- pip install -r requirements.txt
- python3 main.py


producer.producer 2M message to kafka with 6 partition in 2 minute
![img_3.png](img_3.png)

200 record/second to elastic and database 
![img_4.png](img_4.png)
![img_5.png](img_5.png)
![img_6.png](img_6.png)


2/6/2026
first time : 
1M records, Flink get from kafka, sink to elastic serch, postgres consume 20p
![img_7.png](img_7.png)
![img_8.png](img_8.png)
![img_9.png](img_9.png)

next time 
1M record, 7 minute, optimize batch + date time 
![img_10.png](img_10.png)


batch producer with java to kafka, 20M record in 40s, 400k record per second
11GB data, total 33M data
![img_11.png](img_11.png)
![img_12.png](img_12.png)