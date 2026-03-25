FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /workspace
COPY pom.xml ./
RUN mvn -q dependency:copy -Dartifact=com.h2database:h2:2.2.224 -DoutputDirectory=/tmp/h2

FROM eclipse-temurin:21-jre
WORKDIR /opt/h2

COPY --from=build /tmp/h2/h2-2.2.224.jar /opt/h2/h2.jar
COPY db/init.sql /opt/h2/init.sql
COPY docker/h2/entrypoint.sh /entrypoint.sh

RUN chmod +x /entrypoint.sh

EXPOSE 1521 8082

ENTRYPOINT ["/entrypoint.sh"]
