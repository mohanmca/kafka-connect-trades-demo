FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /workspace

COPY pom.xml ./
COPY src ./src
COPY db ./db

RUN mvn -q -DskipTests package

FROM confluentinc/cp-kafka-connect:7.7.1

ENV CONNECT_PLUGIN_PATH=/usr/share/java,/usr/share/confluent-hub-components,/opt/connect-plugins

COPY --from=build /workspace/target/connect-plugin /opt/connect-plugins/kafka-connect-trades-demo
