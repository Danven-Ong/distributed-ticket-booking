FROM eclipse-temurin:25-jdk-noble AS build
WORKDIR /workspace
COPY .mvn/ .mvn/
COPY mvnw ./
COPY services/payment-simulator/pom.xml pom.xml
RUN chmod +x mvnw && ./mvnw -B -ntp dependency:go-offline
COPY services/payment-simulator/src/ src/
RUN ./mvnw -B -ntp -DskipTests package
FROM eclipse-temurin:25-jre-noble
RUN apt-get update --error-on=any && apt-get install -y --no-install-recommends curl apt libapt-pkg6.0t64 libc6 libc-bin locales login passwd \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 app && useradd --uid 10001 --gid app --no-create-home app
WORKDIR /app
COPY --from=build --chown=app:app /workspace/target/payment-simulator-0.0.1-SNAPSHOT.jar app.jar
USER app
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/app.jar"]
