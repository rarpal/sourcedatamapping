# Start the Thrift server with the recommended configurations, using quotes for local[*]
$SPARK_HOME/bin/spark-submit \
  --class org.apache.spark.sql.hive.thriftserver.HiveThriftServer2 \
  --master local \
  --name "Local dbt Thrift Server" \
  --conf "spark.sql.warehouse.dir=/home/rpali/PalProjects/sourcedatamapping/data/spark-warehouse" \
  --conf "spark.driver.extraJavaOptions=-Dderby.system.home=/home/rpali/PalProjects/sourcedatamapping/data/spark-warehouse" \
  --conf "spark.sql.hive.thriftServer.singleSession=true" \
  --conf "spark.eventLog.enabled=false" \
  spark-internal
