CREATE TABLE myevent (
    `id` STRING,         
    `value` INT,
    `event_time` AS TIMESTAMP(3)
    `category` STRING
) WITH (
    'connector' = 'kafka',                       
    'topic' = 'myevent',                 
    'properties.bootstrap.servers' = 'kafka.confluent.svc.cluster.local:9071',  
    'properties.group.id' = 'flink-sql-app-consumer-group',    
    'scan.startup.mode' = 'earliest-offset',            
    'format' = 'avro-confluent'                 
);

CREATE TABLE myaggregated (
    `window_start` TIMESTAMP(3),  
    `category` STRING,    
    `total_value` INT,         
    `event_count` BIGINT       
) WITH (
    'connector' = 'kafka',
    'topic' = 'outmyaggregatedput2',                                      
    'properties.bootstrap.servers' = 'kafka.confluent.svc.cluster.local:9071',  
    'format' = 'avro-confluent'                   
);

INSERT INTO `myaggregated` 
/*+ OPTIONS(\'properties.transaction.timeout.ms\'=\'300000\') */
SELECT
  CAST(null as bytes) ,
  window_start,
  category,
  SUM(`value`) AS total_value,
  COUNT(`id`) AS event_count
FROM
  TABLE(
    TUMBLE(
      TABLE \`myevent\` ,
      DESCRIPTOR(event_time), 
      INTERVAL \'10\' SECOND
    )
  )
GROUP BY
  window_start,
  window_end,
  category;
