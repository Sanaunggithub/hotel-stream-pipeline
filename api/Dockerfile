FROM eclipse-temurin:17-jre
LABEL org.opencontainers.image.source=https://github.com/Sanaunggithub/hotel-stream-pipeline
COPY api/target/scala-2.13/api.jar /app/api.jar
ENTRYPOINT ["java", "-jar", "/app/api.jar"]
