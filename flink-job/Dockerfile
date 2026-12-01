# ---- 1. сборка fat-jar джобы (тесты парсера выполняются при сборке) ----
FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B package

# ---- 2. образ Flink (jobmanager / taskmanager / клиент для отправки джобы) ----
FROM flink:1.20.1-java17
COPY --from=build /build/target/flink-star-schema-job.jar /opt/flink/jobs/flink-star-schema-job.jar
COPY submit-job.sh /opt/flink/jobs/submit-job.sh
RUN chmod +x /opt/flink/jobs/submit-job.sh
