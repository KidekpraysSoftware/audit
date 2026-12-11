FROM eclipse-temurin:21-jre-noble
WORKDIR /app
COPY audit-demo/target/audit-demo-0.11.0-SNAPSHOT.jar audit-demo.jar
ENTRYPOINT ["java", "-XX:ActiveProcessorCount=2", "-jar", "/app/audit-demo.jar"]
