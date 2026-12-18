FROM eclipse-temurin:17-jre
WORKDIR /app
COPY kairos-server/target/kairos-server-0.1.0-SNAPSHOT.jar /app/kairos-server.jar
EXPOSE 8090
ENTRYPOINT ["java","-XX:+ExitOnOutOfMemoryError","-jar","/app/kairos-server.jar"]
