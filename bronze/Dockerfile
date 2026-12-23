FROM apache/spark:3.5.5-python3
USER root
WORKDIR /opt/spark/jars
RUN set -eu; fetch() { curl --retry 5 -fsSL "https://repo.maven.apache.org/maven2/$1/$2/$3/$2-$3.jar" -o "$2-$3.jar"; }; \
    fetch org/apache/spark spark-sql-kafka-0-10_2.12 3.5.5 && \
    fetch org/apache/spark spark-token-provider-kafka-0-10_2.12 3.5.5 && \
    fetch org/apache/kafka kafka-clients 3.4.1 && \
    fetch org/apache/commons commons-pool2 2.11.1 && \
    fetch io/delta delta-spark_2.12 3.3.2 && \
    fetch io/delta delta-storage 3.3.2 && \
    fetch org/apache/hadoop hadoop-aws 3.3.4
RUN curl --retry 5 -fsSL https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar -o aws-java-sdk-bundle-1.12.262.jar
WORKDIR /opt/bronze
RUN mkdir /lake && chown 185:0 /lake /opt/bronze
USER 185
ENV HOME=/opt/bronze
ENTRYPOINT ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1g", "/opt/bronze/main.py"]
COPY main.py .
