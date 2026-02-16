FROM eclipse-temurin:21-jdk-alpine AS build

WORKDIR /build
COPY pom.xml .
COPY src ./src

RUN apk add --no-cache maven && \
    mvn clean package -DskipTests -q

FROM eclipse-temurin:21-jre-alpine

WORKDIR /app

COPY --from=build /build/target/data-fanout-engine-1.0.0-SNAPSHOT.jar app.jar
COPY sample-config.yaml .
COPY sample-input.csv .

RUN mkdir -p dlq logs

ENTRYPOINT ["java", "-Xmx512m", "-XX:+UseZGC", "--enable-preview", "-jar", "app.jar"]
CMD ["sample-config.yaml", "sample-input.csv"]
