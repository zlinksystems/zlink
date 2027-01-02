ARG JDK_IMAGE=eclipse-temurin:25.0.2_10-jdk-noble
ARG JRE_IMAGE=eclipse-temurin:25.0.2_10-jre-noble
FROM ${JDK_IMAGE} AS build
WORKDIR /src
COPY . .
RUN chmod +x gradlew && ./gradlew --no-daemon --max-workers=4 test installDist \
    && mkdir /out \
    && cp -r server/app/build/install/app /out/app \
    && cp -r e2e/build/install/e2e /out/e2e

FROM ${JRE_IMAGE} AS node
WORKDIR /app
COPY --from=build /out /app
ENTRYPOINT ["java", "--enable-native-access=ALL-UNNAMED", "-cp", "/app/app/lib/*", "MyGame.server.ProgramKt"]
