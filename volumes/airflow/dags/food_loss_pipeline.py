"""
food_loss_pipeline: the whole project pipeline in one DAG (FR-17), written with the @dag decorator.

  check_cluster -> reset_topics -> publish_to_kafka -> bronze_load
                -> silver_food_loss -> silver_commodity_map -> silver_food_balance
                -> gold_model -> check_pipeline

Each task runs a command INSIDE the cluster containers (worker4 for Spark, kafka for the topics)
through the Docker socket mounted into the airflow container (the 'docker' Python package is
installed by _PIP_ADDITIONAL_REQUIREMENTS in docker-compose.yml). The task log shows the output.
Every step overwrites its output, so running the DAG twice gives the same result (NFR-05).

Trigger it by hand in the Airflow UI (schedule=None).
"""
from __future__ import annotations

import pendulum
from airflow.sdk import dag, task

# Row counts of the source files (Bronze must reconcile with them)
EXPECT_LOSS = 17280
EXPECT_BALANCE = 374117

SPARK_ENV = {
    "JAVA_HOME": "/usr/lib/jvm/java-17-openjdk-amd64",
    "SPARK_HOME": "/opt/spark",
    "HADOOP_CONF_DIR": "/opt/hadoop/etc/hadoop",
    "YARN_CONF_DIR": "/opt/hadoop/etc/hadoop",
    "PATH": "/opt/spark/bin:/opt/hadoop/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
}
YARN = "spark-submit --master yarn --conf spark.hadoop.dfs.replication=2"


def run_in(container: str, command: str, env: dict | None = None, user: str | None = None) -> None:
    """Run a shell command in a container, stream its output into the task log, fail on a non-zero exit code."""
    import docker

    client = docker.from_env()
    box = client.containers.get(container)
    ex = client.api.exec_create(box.id, ["bash", "-c", command], environment=env, user=user)
    for chunk in client.api.exec_start(ex["Id"], stream=True):
        print(chunk.decode(errors="replace"), end="")
    code = client.api.exec_inspect(ex["Id"])["ExitCode"]
    if code != 0:
        raise RuntimeError(f"{container}: exit code {code} for: {command}")


@dag(
    dag_id="food_loss_pipeline",
    description="FAO food loss + food balance: Kafka -> Bronze -> Silver -> Gold",
    schedule=None,
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=pendulum.duration(hours=4),
    default_args={"retries": 1, "retry_delay": pendulum.duration(minutes=2)},
    tags=["food-loss", "spark", "kafka"],
)
def food_loss_pipeline():

    @task
    def check_cluster():
        """HDFS answers (through whichever NameNode is active) and the layer folders exist."""
        run_in("worker4",
               "hdfs dfs -mkdir -p /food_loss/bronze /food_loss/silver /food_loss/gold && hdfs dfs -ls /food_loss",
               env=SPARK_ENV, user="user")

    @task
    def reset_topics():
        """Delete and recreate both topics, so a rerun never leaves duplicate messages (NFR-15, NFR-16)."""
        run_in("kafka", r"""
        set -e
        T=/opt/kafka/bin/kafka-topics.sh; B=kafka:9092
        for t in food_loss_raw food_balance_raw; do $T --bootstrap-server $B --delete --topic $t || true; done
        for i in $(seq 1 30); do $T --bootstrap-server $B --list | grep -q 'food_' || break; sleep 2; done
        for t in food_loss_raw food_balance_raw; do $T --bootstrap-server $B --create --topic $t --partitions 3 --replication-factor 1; done
        $T --bootstrap-server $B --list
        """)

    @task
    def publish_to_kafka():
        run_in("worker4", "spark-submit --master local[*] /data/jobs/kafka_producer_spark.py", env=SPARK_ENV, user="user")

    @task
    def bronze_load():
        run_in("worker4",
               f"{YARN} /data/jobs/bronze_load.py --expect-loss {EXPECT_LOSS} --expect-balance {EXPECT_BALANCE}",
               env=SPARK_ENV, user="user")

    @task
    def silver_food_loss():
        run_in("worker4", f"{YARN} /data/jobs/silver_food_loss.py", env=SPARK_ENV, user="user")

    @task
    def silver_commodity_map():
        run_in("worker4", f"{YARN} /data/jobs/silver_commodity_map.py", env=SPARK_ENV, user="user")

    @task
    def silver_food_balance():
        run_in("worker4", f"{YARN} /data/jobs/silver_food_balance.py", env=SPARK_ENV, user="user")

    @task
    def gold_model():
        run_in("worker4", f"{YARN} /data/jobs/gold_model.py", env=SPARK_ENV, user="user")

    @task
    def check_pipeline():
        """Final validation: every Silver and Gold row rule holds (FR-16)."""
        run_in("worker4", "spark-submit --master local[*] /data/jobs/check_pipeline.py", env=SPARK_ENV, user="user")

    (check_cluster() >> reset_topics() >> publish_to_kafka() >> bronze_load()
     >> silver_food_loss() >> silver_commodity_map() >> silver_food_balance()
     >> gold_model() >> check_pipeline())


food_loss_pipeline()