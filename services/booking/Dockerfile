FROM eclipse-temurin:25-jdk-noble AS build
WORKDIR /workspace
COPY .mvn/ .mvn/
COPY mvnw ./
# Shared messaging library first: installed into the build stage's local repository only.
COPY libs/kafka-messaging/pom.xml libs/kafka-messaging/pom.xml
COPY libs/kafka-messaging/src/ libs/kafka-messaging/src/
RUN chmod +x mvnw && ./mvnw -B -ntp -f libs/kafka-messaging/pom.xml -DskipTests install
COPY services/booking/pom.xml pom.xml
RUN chmod +x mvnw
RUN ./mvnw -B -ntp dependency:go-offline
COPY services/booking/src/ src/
RUN ./mvnw -B -ntp -DskipTests package

FROM eclipse-temurin:25-jre-noble
# Fail at the network/index error instead of continuing with missing package lists.
RUN apt-get update --error-on=any && apt-get install -y --no-install-recommends curl apt libapt-pkg6.0t64 libc6 libc-bin locales login passwd \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 app \
    && useradd --uid 10001 --gid app --no-create-home app
WORKDIR /app
COPY --from=build --chown=app:app /workspace/target/booking-service-0.0.1-SNAPSHOT.jar app.jar
USER app
EXPOSE 8080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/app.jar"]
