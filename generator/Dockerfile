FROM eclipse-temurin:17-jre
LABEL org.opencontainers.image.source=https://github.com/Sanaunggithub/hotel-stream-pipeline
COPY generator/target/scala-2.13/generator.jar /app/generator.jar
ENTRYPOINT ["java", "-jar", "/app/generator.jar"]
