# Stage 1: Build the Flink jobs JAR
FROM docker.io/library/maven:3.9-eclipse-temurin-17 AS builder

WORKDIR /build
COPY identity-resolution/pom.xml .
RUN mvn dependency:go-offline -B
COPY identity-resolution/src src
RUN mvn package -B -DskipTests

# Stage 2: Flink image with Kafka connector + jobs JAR
FROM docker.io/library/flink:1.20.1-java17

RUN cd /opt/flink/lib && \
    curl -LO https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar && \
    curl -LO https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka/3.3.0-1.20/flink-connector-kafka-3.3.0-1.20.jar && \
    curl -LO https://repo1.maven.org/maven2/org/apache/flink/flink-connector-base/1.20.1/flink-connector-base-1.20.1.jar && \
    curl -LO https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.8.1/kafka-clients-3.8.1.jar

COPY --from=builder /build/target/identity-resolution-1.0.0.jar /opt/flink/jobs/identity-resolution.jar
