FROM maven:3.9.9-eclipse-temurin-21 AS build
ARG MODULE
WORKDIR /src
COPY . .
RUN mvn -B -pl "$MODULE" -am -DskipTests package \
    && mkdir -p /service \
    && cp "$MODULE"/target/*.jar /service/service.jar \
    && cp -r "$MODULE"/target/lib /service/lib

FROM eclipse-temurin:21-jre
RUN groupadd --system flowforge && useradd --system --gid flowforge flowforge
WORKDIR /app
COPY --from=build /service/ /app/
USER flowforge
ENTRYPOINT ["java", "-jar", "/app/service.jar"]
