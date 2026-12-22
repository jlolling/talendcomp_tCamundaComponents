# Camunda 7.24 engine (Community Edition) with REST API, Cockpit/Tasklist/Admin
# and the test process, built from the Maven Central artifacts.
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src src
RUN mvn -B -q package

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /build/target/camunda-test-engine.jar app.jar
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=5s --start-period=60s --retries=10 \
  CMD curl -fs -u demo:demo http://localhost:8080/engine-rest/version || exit 1
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
